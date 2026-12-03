// SPDX-FileCopyrightText: 2022-present Intel Corporation
// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package context

import (
	"fmt"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/Nnrf_NFDiscovery"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/Nnrf_NFManagement"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/Nudm_SDM"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/nfConfigApi"
	"github.com/TOSSI-Foundation/Tossi-libs/util/drsm"
	"github.com/google/uuid"
	"github.com/TOSSI-Foundation/tossi-smf/factory"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
)

func init() {
	smfContext.NfInstanceID = uuid.New().String()
}

const (
	IPV4 = "IPv4"
)

var DefaultPfcpPort uint16 = factory.DEFAULT_PFCP_PORT

var smfContext SMFContext

type DrsmCtxts struct {
	SeidPool drsm.DrsmInterface
}

type SMFContext struct {
	Name         string
	NfInstanceID string

	URIScheme    models.UriScheme
	BindingIPv4  string
	RegisterIPv4 string

	UPNodeIDs []NodeID
	Key       string
	PEM       string
	KeyLog    string

	SnssaiInfos []SnssaiSmfInfo

	NrfUri                         string
	NFManagementClient             *Nnrf_NFManagement.APIClient
	NFDiscoveryClient              *Nnrf_NFDiscovery.APIClient
	SubscriberDataManagementClient *Nudm_SDM.APIClient

	UserPlaneInformation *UserPlaneInformation

	// Now only "IPv4" supported
	// TODO: support "IPv6", "IPv4v6", "Ethernet"
	SupportedPDUSessionType string
	UeRoutingManager        *UERoutingManager
	DrsmCtxts               DrsmCtxts
	EnterpriseList          *map[string]string // map to contain slice-name:enterprise-name

	NfStatusSubscriptions sync.Map // map[NfInstanceID]models.NrfSubscriptionData.SubscriptionId
	PodIp                 string

	StaticIpInfo             []factory.StaticIpInfo
	CPNodeID                 NodeID
	PFCPPort                 int
	UDMProfile               models.NFProfileDiscovery
	NrfCacheEvictionInterval time.Duration
	SBIPort                  int
	LocalSEIDCount           uint64
	EnableNrfCaching         bool

	// For ULCL
	ULCLSupport bool
	mu          sync.RWMutex

	// PCSCF Info
	PCSCFInfo PCSCFInfo
}

func (s *SMFContext) Lock()    { s.mu.Lock() }
func (s *SMFContext) Unlock()  { s.mu.Unlock() }
func (s *SMFContext) RLock()   { s.mu.RLock() }
func (s *SMFContext) RUnlock() { s.mu.RUnlock() }

// RetrieveDnnInformation gets the corresponding dnn info from S-NSSAI and DNN
func RetrieveDnnInformation(snssai models.Snssai, dnn string) *SnssaiSmfDnnInfo {
	smfContext.RLock()
	defer smfContext.RUnlock()
	lookup := SNssai{Sst: snssai.GetSst(), Sd: snssai.GetSd()}
	var fallback *SnssaiSmfDnnInfo
	for _, snssaiInfo := range SMF_Self().SnssaiInfos {
		if snssaiInfo.Snssai.Equal(&lookup) {
			if info, ok := snssaiInfo.DnnInfos[dnn]; ok {
				return info
			}
		}
		if lookup.Sd == "" && lookup.Sst == snssaiInfo.Snssai.Sst {
			if info, ok := snssaiInfo.DnnInfos[dnn]; ok {
				fallback = info
			}
		}
	}
	if fallback != nil {
		logger.CtxLog.Warnw("Falling back to Sst-only DNN match for Snssai and DNN", "lookup", tossilog.Text(lookup), "dnn", dnn)
		return fallback
	}
	logger.CtxLog.Warnw("No match found for Snssai and DNN", "lookup", tossilog.Text(lookup), "dnn", dnn)
	return nil
}

func AllocateLocalSEID() (uint64, error) {
	if factory.SmfConfig.Configuration.EnableDbStore {
		if smfContext.DrsmCtxts.SeidPool == nil {
			return 0, fmt.Errorf("SEID pool is not initialized")
		}
		seid32, err := smfContext.DrsmCtxts.SeidPool.AllocateInt32ID()
		if err != nil {
			logger.CtxLog.Errorw("Allocate SEID failed", "error", err)
			return 0, err
		}

		return uint64(seid32), nil
	} else {
		smfContext.Lock()
		defer smfContext.Unlock()
		atomic.AddUint64(&smfContext.LocalSEIDCount, 1)
		return smfContext.LocalSEIDCount, nil
	}
}

func InitSmfContext(config *factory.Config) *SMFContext {
	if config == nil {
		logger.CtxLog.Errorw("Config is nil")
		return nil
	}
	// Acquire master SMF config lock, no one should update it in parallel
	// until SMF is done updating SMF context
	factory.SmfConfigSyncLock.Lock()
	defer factory.SmfConfigSyncLock.Unlock()
	smfContext.Lock()
	defer smfContext.Unlock()

	logger.CtxLog.Infow("Configuration loaded", "version", config.Info.Version, "description", config.Info.Description)
	configuration := config.Configuration
	if configuration.SmfName != "" {
		smfContext.Name = configuration.SmfName
	}

	if env := os.Getenv("PFCP_PORT_UPF"); env != "" {
		if v, err := strconv.Atoi(env); err == nil && v >= 0 && v <= 65535 {
			DefaultPfcpPort = uint16(v)
			logger.CtxLog.Infow("Using PFCP_PORT_UPF from environment variables", "default_pfcp_port", DefaultPfcpPort)
		} else {
			logger.CtxLog.Warnw("Invalid PFCP_PORT_UPF value. Using default value", "env", env, "error", err, "default_pfcp_port", DefaultPfcpPort)
		}
	}

	smfContext.StaticIpInfo = configuration.StaticIpInfo

	sbi := configuration.Sbi
	localIp := GetLocalIP()
	logger.CtxLog.Infow("Sbi lb - localIp", "local_ip", tossilog.Text(localIp))
	if sbi == nil {
		logger.CtxLog.Errorw("Configuration needs 'sbi' value")
		return nil
	} else {
		smfContext.URIScheme = models.UriScheme(sbi.Scheme)
		smfContext.RegisterIPv4 = factory.SMF_DEFAULT_IPV4 // default localhost
		smfContext.SBIPort = factory.SMF_DEFAULT_PORT_INT  // default port

		if sbi.RegisterIPv4 != "" {
			smfContext.RegisterIPv4 = sbi.RegisterIPv4
			if sbi.RegisterIPv4 == "POD_IP" {
				podIP := os.Getenv("POD_IP")
				if podIP != "" {
					smfContext.RegisterIPv4 = podIP
				} else if localIp != "" {
					smfContext.RegisterIPv4 = localIp
					logger.CtxLog.Warnw("POD_IP is not set; falling back to local IP for RegisterIPv4", "local_ip", tossilog.Text(localIp))
				} else {
					smfContext.RegisterIPv4 = factory.SMF_DEFAULT_IPV4
					logger.CtxLog.Warnw("POD_IP is not set and local IP is unavailable; falling back to default RegisterIPv4", "smf_default_ipv4", tossilog.Text(factory.SMF_DEFAULT_IPV4))
				}
			}
			logger.CtxLog.Infow("Sbi lb - smf smfContext.RegisterIPv4", "register_i_pv4", tossilog.Text(smfContext.RegisterIPv4))
		}
		if sbi.Port != 0 {
			smfContext.SBIPort = sbi.Port
		}

		if tls := sbi.TLS; tls != nil {
			if tls.Key != "" {
				smfContext.Key = tls.Key
			}
			if tls.PEM != "" {
				smfContext.PEM = tls.PEM
			}
		}

		smfContext.BindingIPv4 = os.Getenv(sbi.BindingIPv4)
		if smfContext.BindingIPv4 != "" {
			logger.CtxLog.Infow("Reading the server IPv4 address from the environment")
		} else {
			smfContext.BindingIPv4 = sbi.BindingIPv4
			if smfContext.BindingIPv4 == "" {
				logger.CtxLog.Warnw("Server IPv4 address unreadable: using 0.0.0.0")
				smfContext.BindingIPv4 = "0.0.0.0"
			}
		}
	}

	if configuration.NrfUri != "" {
		smfContext.NrfUri = configuration.NrfUri
	} else {
		logger.CtxLog.Warnw("No NRF address configured: using localhost")
		smfContext.NrfUri = fmt.Sprintf("%s://%s:%d", smfContext.URIScheme, "127.0.0.1", 29510)
	}

	if pfcp := configuration.PFCP; pfcp != nil {
		if pfcp.Port == 0 {
			pfcp.Port = DefaultPfcpPort
		}
		pfcpAddrEnv := os.Getenv(pfcp.Addr)
		if pfcpAddrEnv != "" {
			logger.CtxLog.Infow("Parsing PFCP IPv4 address from ENV variable found")
			pfcp.Addr = pfcpAddrEnv
		}
		if pfcp.Addr == "" {
			logger.CtxLog.Warnw("Error parsing PFCP IPv4 address as string. Using the 0.0.0.0 address as default")
			pfcp.Addr = "0.0.0.0"
		}
		addr, err := net.ResolveUDPAddr("udp", fmt.Sprintf("%s:%d", pfcp.Addr, pfcp.Port))
		if err != nil {
			logger.CtxLog.Errorw("PFCP Parse Addr Fail", "error", err)
			return nil
		}

		smfContext.PFCPPort = int(pfcp.Port)

		smfContext.CPNodeID.NodeIdType = 0
		smfContext.CPNodeID.NodeIdValue = addr.IP.To4()
	}

	// Set client and set url
	ManagementConfig := Nnrf_NFManagement.NewConfiguration()
	serverConfig := &ManagementConfig.Servers[0]
	if apiRootVar, exists := serverConfig.Variables["apiRoot"]; exists {
		apiRootVar.DefaultValue = SMF_Self().NrfUri
		serverConfig.Variables["apiRoot"] = apiRootVar
	}
	smfContext.NFManagementClient = Nnrf_NFManagement.NewAPIClient(ManagementConfig)

	NFDiscovryConfig := Nnrf_NFDiscovery.NewConfiguration()
	serverConfig1 := &NFDiscovryConfig.Servers[0]
	if apiRootVar, exists := serverConfig1.Variables["apiRoot"]; exists {
		apiRootVar.DefaultValue = SMF_Self().NrfUri
		serverConfig1.Variables["apiRoot"] = apiRootVar
	}
	smfContext.NFDiscoveryClient = Nnrf_NFDiscovery.NewAPIClient(NFDiscovryConfig)

	smfContext.ULCLSupport = configuration.ULCL

	smfContext.SupportedPDUSessionType = IPV4

	smfContext.EnableNrfCaching = configuration.EnableNrfCaching

	if configuration.EnableNrfCaching {
		if configuration.NrfCacheEvictionInterval == 0 {
			smfContext.NrfCacheEvictionInterval = time.Duration(900) // 15 mins
		} else {
			smfContext.NrfCacheEvictionInterval = time.Duration(configuration.NrfCacheEvictionInterval)
		}
	}

	smfContext.PCSCFInfo = PCSCFInfo(configuration.PCSCFInfo)

	logger.CtxLog.Infow("SMF Context PCSCF Info", "pcscf_info", tossilog.Text(smfContext.PCSCFInfo))

	smfContext.PodIp = os.Getenv("POD_IP")

	return &smfContext
}

func InitSMFUERouting(routingConfig *factory.RoutingConfig) {
	if !smfContext.ULCLSupport {
		logger.CtxLog.Warnw("ULCL is not enabled, skip initializing UERoutingManager")
		return
	}

	if routingConfig == nil {
		logger.CtxLog.Errorw("Configuration needs the routing config")
		return
	}

	logger.CtxLog.Infow("Ue routing config Info Description", "version", routingConfig.Info.Version, "description", routingConfig.Info.Description)

	routingManager := NewUERoutingManager()

	for _, routingInfo := range routingConfig.UERoutingInfo {
		supi := routingInfo.SUPI
		uePreConfigPaths, err := NewUEPreConfigPaths(supi, routingInfo.PathList)
		if err != nil {
			logger.CtxLog.Warnw("Failed to initialize pre-config paths", "supi", supi, "error", err)
			continue
		}
		routingManager.AddPath(supi, uePreConfigPaths)
	}

	smfContext.UeRoutingManager = routingManager
}

func SMF_Self() *SMFContext {
	return &smfContext
}

func GetUserPlaneInformation() *UserPlaneInformation {
	smfContext.RLock()
	defer smfContext.RUnlock()
	return smfContext.UserPlaneInformation
}

func (smfCtxt *SMFContext) Clear() {
	smfContext.Lock()
	defer smfContext.Unlock()
	smfCtxt.SnssaiInfos = nil
	if smfCtxt.UserPlaneInformation == nil {
		smfCtxt.UserPlaneInformation = &UserPlaneInformation{}
	}
	smfCtxt.UserPlaneInformation.Reset()
}

func buildSnssaiSmfInfo(sm *nfConfigApi.SessionManagement, staticIpInfo []factory.StaticIpInfo) SnssaiSmfInfo {
	apiPlmnId := sm.GetPlmnId()
	apiSnssai := sm.GetSnssai()
	info := SnssaiSmfInfo{
		PlmnId:   models.PlmnId{Mcc: apiPlmnId.GetMcc(), Mnc: apiPlmnId.GetMnc()},
		Snssai:   SNssai{Sst: apiSnssai.GetSst(), Sd: apiSnssai.GetSd()},
		DnnInfos: map[string]*SnssaiSmfDnnInfo{},
	}

	for _, ipdomain := range sm.GetIpDomain() {
		dnn := ipdomain.DnnName
		if _, exists := info.DnnInfos[dnn]; exists {
			logger.CtxLog.Warnw("Duplicate DNN in IP domain config; overriding", "dnn", dnn)
		}
		dnnInfo := &SnssaiSmfDnnInfo{MTU: uint16(ipdomain.GetMtu())}
		if ip := net.ParseIP(ipdomain.GetDnsIpv4()); ip != nil {
			dnnInfo.DNS.IPv4Addr = ip
		}
		if subnet := ipdomain.GetUeSubnet(); subnet != "" {
			allocator, err := NewIPAllocator(subnet)
			if err != nil {
				logger.CtxLog.Warnw("Invalid subnet", "subnet", subnet, "dnn", dnn, "error", err)
			} else {
				dnnInfo.UeIPAllocator = allocator
				reserveStaticIpsIfNeeded(allocator, staticIpInfo, dnn)
			}
		}
		info.DnnInfos[dnn] = dnnInfo
	}
	if len(info.DnnInfos) == 0 {
		logger.CtxLog.Warnw("No DNN info available", "slice", tossilog.Text(info.Snssai))
	}

	return info
}

func reserveStaticIpsIfNeeded(allocator *IPAllocator, static []factory.StaticIpInfo, dnn string) {
	if static == nil {
		return
	}
	for _, s := range static {
		if s.Dnn == dnn {
			allocator.ReserveStaticIps(&s.ImsiIpInfo)
		}
	}
}

func UpdateSmfContext(smContext *SMFContext, newConfig []nfConfigApi.SessionManagement) error {
	smContext.Lock()
	defer smContext.Unlock()
	logger.CtxLog.Infow("Processing config update from polling service")
	if len(newConfig) == 0 {
		logger.CtxLog.Warnw("Received empty session management config, skipping update")
		smContext.Clear()
		return nil
	}
	updatedUserPlaneInfo := BuildUserPlaneInformationFromSessionManagement(smContext.UserPlaneInformation, newConfig)
	if updatedUserPlaneInfo == nil {
		return fmt.Errorf("failed to build updated UserPlaneInformation from session management config")
	}
	smContext.UserPlaneInformation = updatedUserPlaneInfo

	var snssaiInfos []SnssaiSmfInfo
	for _, sm := range newConfig {
		snssaiInfo := buildSnssaiSmfInfo(&sm, smContext.StaticIpInfo)
		if len(snssaiInfo.DnnInfos) == 0 {
			logger.CtxLog.Warnw("DnnInfos is empty for SnssaiSmfInfo config", "sm", tossilog.Text(sm))
			continue
		}
		snssaiInfos = append(snssaiInfos, snssaiInfo)
	}
	smContext.SnssaiInfos = snssaiInfos
	logger.CtxLog.Debugw("SMF context updated from dynamic session management config successfully")
	return nil
}

func (smfCtxt *SMFContext) InitDrsm() error {
	podname := os.Getenv("HOSTNAME")
	podip := os.Getenv("POD_IP")
	podId := drsm.PodId{PodName: podname, PodInstance: smfCtxt.NfInstanceID, PodIp: podip}
	dbName := "tossi_smf"
	dbUrl := "mongodb://mongodb-arbiter-headless"

	if factory.SmfConfig.Configuration.Mongodb.Url != "" {
		dbUrl = factory.SmfConfig.Configuration.Mongodb.Url
	}

	if factory.SmfConfig.Configuration.SmfDbName != "" {
		dbName = factory.SmfConfig.Configuration.SmfDbName
	}

	logger.CfgLog.Infow("Initialising drsm name", "db_name", tossilog.Text(dbName))

	opt := &drsm.Options{ResIdSize: 24, Mode: drsm.ResourceClient}
	db := drsm.DbInfo{Url: dbUrl, Name: dbName}

	// for local FSEID
	if drsmCtxt, err := drsm.InitDRSM("fseid", podId, db, opt); err == nil {
		smfCtxt.DrsmCtxts.SeidPool = drsmCtxt
	} else {
		return err
	}

	return nil
}
