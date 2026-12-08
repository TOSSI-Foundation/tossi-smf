// SPDX-FileCopyrightText: 2022-present Intel Corporation
// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
//
// SPDX-License-Identifier: Apache-2.0

package service

import (
	"context"
	"fmt"
	"net/http"
	_ "net/http/pprof" // Using package only for invoking initialization.
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	nasLogger "github.com/TOSSI-Foundation/Tossi-libs/nas/logger"
	ngapLogger "github.com/TOSSI-Foundation/Tossi-libs/ngap/logger"
	openapiLogger "github.com/TOSSI-Foundation/Tossi-libs/openapi/logger"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/nfConfigApi"
	nrfCache "github.com/TOSSI-Foundation/Tossi-libs/openapi/nrfcache"
	"github.com/TOSSI-Foundation/Tossi-libs/util/http2_util"
	utilLogger "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"github.com/TOSSI-Foundation/tossi-smf/callback"
	"github.com/TOSSI-Foundation/tossi-smf/consumer"
	smfContext "github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/eventexposure"
	"github.com/TOSSI-Foundation/tossi-smf/factory"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
	"github.com/TOSSI-Foundation/tossi-smf/metrics"
	"github.com/TOSSI-Foundation/tossi-smf/nfregistration"
	"github.com/TOSSI-Foundation/tossi-smf/oam"
	"github.com/TOSSI-Foundation/tossi-smf/pdusession"
	"github.com/TOSSI-Foundation/tossi-smf/pfcp"
	"github.com/TOSSI-Foundation/tossi-smf/pfcp/message"
	"github.com/TOSSI-Foundation/tossi-smf/pfcp/udp"
	"github.com/TOSSI-Foundation/tossi-smf/pfcp/upf"
	"github.com/TOSSI-Foundation/tossi-smf/polling"
	"github.com/TOSSI-Foundation/tossi-smf/producer"
	"github.com/urfave/cli/v3"
)

type SMF struct{}

type (
	// Config information.
	Config struct {
		cfg       string
		uerouting string
	}
)

var config Config

var smfCLi = []cli.Flag{
	&cli.StringFlag{
		Name:     "cfg",
		Usage:    "smf config file",
		Required: true,
	},
	&cli.StringFlag{
		Name:     "uerouting",
		Usage:    "uerouting config file",
		Required: true,
	},
}

func (*SMF) GetCliCmd() (flags []cli.Flag) {
	return smfCLi
}

func (smf *SMF) Initialize(c *cli.Command) error {
	config = Config{
		cfg:       c.String("cfg"),
		uerouting: c.String("uerouting"),
	}

	absPath, err := filepath.Abs(config.cfg)
	if err != nil {
		logger.CfgLog.Errorw("Initialize failed", "error", err)
		return err
	}

	if err = factory.InitConfigFactory(absPath); err != nil {
		return err
	}

	factory.SmfConfig.CfgLocation = absPath

	ueRoutingPath, err := filepath.Abs(config.uerouting)
	if err != nil {
		logger.CfgLog.Errorw("Initialize failed", "error", err)
		return err
	}

	if err := factory.InitRoutingConfigFactory(ueRoutingPath); err != nil {
		return err
	}

	smf.setLogLevel()
	go metrics.InitMetrics()

	if err := factory.CheckConfigVersion(); err != nil {
		return err
	}

	// Initiating a server for profiling
	if factory.SmfConfig.Configuration.DebugProfilePort != 0 {
		addr := fmt.Sprintf(":%d", factory.SmfConfig.Configuration.DebugProfilePort)
		go func() {
			err := http.ListenAndServe(addr, nil)
			if err != nil {
				logger.InitLog.Warnw("Start profiling server failed", "error", err)
			}
		}()
	}
	return nil
}

func (smf *SMF) setLogLevel() {
	cfgLogger := factory.SmfConfig.Logger
	if cfgLogger == nil {
		logger.InitLog.Warnw("SMF config without log level setting, defaulting to `info`")
		return
	}

	utilLogger.ApplyLogSetting("SMF", cfgLogger.SMF, logger.InitLog, logger.SetLogLevel)
	utilLogger.ApplyLogSetting("NAS", cfgLogger.NAS, nasLogger.NasLog, nasLogger.SetLogLevel)
	utilLogger.ApplyLogSetting("NGAP", cfgLogger.NGAP, ngapLogger.NgapLog, ngapLogger.SetLogLevel)
	utilLogger.ApplyLogSetting("OpenApi", cfgLogger.OpenApi, openapiLogger.OpenapiLog, openapiLogger.SetLogLevel)
	utilLogger.ApplyLogSetting("Util", cfgLogger.Util, utilLogger.UtilLog, utilLogger.SetLogLevel)
}

func (smf *SMF) Start() {
	logger.InitLog.Infow("SMF app initialising")

	// Init SMF Context
	smfCtxt := smfContext.InitSmfContext(&factory.SmfConfig)

	if smfCtxt == nil {
		logger.InitLog.Errorw("SMF context init failed")
		return
	}

	// Init UE Specific Config
	smfContext.InitSMFUERouting(&factory.UERoutingConfig)

	// Init Kafka stream before spawning goroutines that may publish metric events.
	if err := metrics.InitialiseKafkaStream(factory.SmfConfig.Configuration); err != nil {
		logger.InitLog.Errorw("Initialise kafka stream failed", "error", err)
	}

	if smfCtxt.EnableNrfCaching {
		logger.InitLog.Infow("Enable NRF caching feature for seconds", "nrf_cache_eviction_interval", smfCtxt.NrfCacheEvictionInterval)
		nrfCache.InitNrfCaching(smfCtxt.NrfCacheEvictionInterval*time.Second, consumer.SendNrfForNfInstance)
	}

	registrationChan := make(chan []nfConfigApi.SessionManagement, 100)
	contextUpdateChan := make(chan []nfConfigApi.SessionManagement, 100)
	ctx, cancelServices := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	signalChannel := make(chan os.Signal, 1)
	signal.Notify(signalChannel, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-signalChannel
		smf.Terminate(cancelServices, &wg)
		os.Exit(0)
	}()
	wg.Add(3)

	go func() {
		defer wg.Done()
		polling.StartPollingService(
			ctx,
			factory.SmfConfig.Configuration.WebuiUri,
			registrationChan,
			contextUpdateChan,
		)
	}()

	if factory.SmfConfig.Configuration.EnableNfLoadReport {
		cpus := nfregistration.EnableLoadReport(factory.SmfConfig.Configuration.NfLoadCpus)
		logger.InitLog.Infow("NF load is reported in the NRF heartbeat, as a percentage of the CPUs", "cpus", cpus)
	}
	go func() {
		defer wg.Done()
		nfregistration.StartNfRegistrationService(ctx, registrationChan)
	}()

	smfSelf := smfContext.SMF_Self()
	// Update SMF context using polled config
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				logger.InitLog.Infow("Received cancellation signal. Shutting down context update routine")
				return
			case cfg := <-contextUpdateChan:
				factory.SmfConfigSyncLock.Lock()
				err := smfContext.UpdateSmfContext(smfSelf, cfg)
				factory.SmfConfigSyncLock.Unlock()
				if err != nil {
					logger.PollConfigLog.Errorw("SMF context update failed", "error", err)
					continue
				}
				logger.PollConfigLog.Debugw("SMF context updated from the NMS configuration")
				smfContext.AllocateUPFID()
				logger.AppLog.Debugw("UserPlaneInformation", "user_plane_information", utilLogger.Lazy(smfSelf.UserPlaneInformation))
				if smfSelf.UserPlaneInformation != nil && smfSelf.UserPlaneInformation.UPFs != nil {
					for _, upfNode := range smfSelf.UserPlaneInformation.UPFs {
						logger.AppLog.Debugw("UPF", "upf", utilLogger.Lazy(upfNode))
						if upfNode == nil {
							continue
						}

						upfNode.UPF.UpfLock.RLock()
						alreadyAssociated := upfNode.UPF.UPFStatus == smfContext.AssociatedSetUpSuccess || upfNode.UPF.UPFStatus == smfContext.AssociatedSettingUp
						upfNode.UPF.UpfLock.RUnlock()
						if !alreadyAssociated {
							nodeID := upfNode.NodeID.ResolveNodeIdToIp()
							if nodeID == nil {
								logger.AppLog.Warnw("Failed to resolve NodeId", "upf", utilLogger.Text(upfNode))
								continue
							}

							err = message.SendPfcpAssociationSetupRequest(upfNode.NodeID, upfNode.Port)
							if err != nil {
								logger.AppLog.Warnw("Failed to send PFCP Association Setup Request", "upf", utilLogger.Text(upfNode), "error", err)
								continue
							}
							logger.AppLog.Infow("PFCP Association Setup Request sent", "upf", utilLogger.Text(upfNode))

							// The request has only been sent, not yet acknowledged. Marking the UPF as
							// AssociatedSettingUp (instead of AssociatedSetUpSuccess) avoids callers like
							// ensureDataPathUpfAssociated treating the UPF as ready and sending PFCP Session
							// Establishment Requests that race the in-flight association, which the UPF can
							// reject with "no association found for NodeID". AssociatedSetUpSuccess is set
							// only by HandlePfcpAssociationSetupResponse once the UPF actually accepts.
							// pfcp/upf.ProbeInactiveUpfs retries the request if that response never comes.
							upfNode.UPF.UpfLock.Lock()
							// The response may already have arrived and flipped this to
							// AssociatedSetUpSuccess; don't downgrade it back to pending.
							if upfNode.UPF.UPFStatus != smfContext.AssociatedSetUpSuccess {
								upfNode.UPF.UPFStatus = smfContext.AssociatedSettingUp
								upfNode.UPF.AssociationSetupSentAt = time.Now()
							}
							status := upfNode.UPF.UPFStatus
							upfNode.UPF.UpfLock.Unlock()

							logger.AppLog.Infow("UPF status updated", "upf", utilLogger.Text(upfNode), "status", utilLogger.Text(status))
						} else {
							logger.AppLog.Debugw("UPF already associated, skipping PFCP request", "upf", utilLogger.Lazy(upfNode))
						}
					}
				} else {
					logger.AppLog.Warnw("UserPlaneInformation is nil, skipping PFCP association")
				}
			}
		}
	}()
	go func() {
		logger.InitLog.Infow("InitPfcpAssociationRequest")
		go upf.InitPfcpHeartbeatRequest()
		go upf.ProbeInactiveUpfs()
	}()
	router := logger.NewGinWithZap(logger.GinLog)
	oam.AddService(router)
	callback.AddService(router)
	for _, serviceName := range factory.SmfConfig.Configuration.ServiceNameList {
		switch models.ServiceName(serviceName) {
		case models.SERVICENAME_NSMF_PDUSESSION:
			pdusession.AddService(router)
		case models.SERVICENAME_NSMF_EVENT_EXPOSURE:
			eventexposure.AddService(router)
			producer.EnableEventExposure()
		}
	}

	if factory.SmfConfig.Configuration.EnableDbStore {
		logger.InitLog.Infow("SetupSmfCollection")
		smfContext.SetupSmfCollection()
		// Count the sessions the database holds as active before serving PFCP or SBI requests
		// (smf_pdu_sessions_active is rebuilt from the persisted contexts, not from zero).
		if n, err := smfContext.RehydrateActiveSessionMetrics(); err != nil {
			logger.InitLog.Errorw("Active PDU session metrics not restored", "error", err)
		} else {
			logger.InitLog.Infow("Active PDU session metrics restored", "sessions", n)
		}
		// Init DRSM for unique FSEID/FTEID
		if err := smfCtxt.InitDrsm(); err != nil {
			logger.InitLog.Errorw("Initialise drsm failed", "error", err)
		}
	} else {
		logger.InitLog.Infow("DB is disabled, not initialising drsm")
	}

	udp.Run(pfcp.Dispatch)
	time.Sleep(1000 * time.Millisecond)

	HTTPAddr := fmt.Sprintf("%s:%d", smfSelf.BindingIPv4, smfSelf.SBIPort)
	sslLog := filepath.Dir(factory.SmfConfig.CfgLocation) + "/sslkey.log"
	server, err := http2_util.NewServer(HTTPAddr, sslLog, router)
	if server == nil || err != nil {
		logger.InitLog.Errorw("Initialize HTTP server failed", "error", err)
		return
	}

	serverScheme := factory.SmfConfig.Configuration.Sbi.Scheme
	switch serverScheme {
	case "http":
		err = server.ListenAndServe()
	case "https":
		err = server.ListenAndServeTLS(smfSelf.PEM, smfSelf.Key)
	default:
		logger.InitLog.Fatalw("HTTP server setup failed: invalid server scheme", "server_scheme", utilLogger.Text(serverScheme))
		return
	}

	if err != nil {
		logger.InitLog.Fatalw("HTTP server setup failed", "error", err)
	}
}

func (smf *SMF) Terminate(cancelServices context.CancelFunc, wg *sync.WaitGroup) {
	logger.InitLog.Infow("TossiCore SMF stopping")
	cancelServices()
	nfregistration.DeregisterNF()
	wg.Wait()
	logger.InitLog.Infow("TossiCore SMF stopped")
}
