// SPDX-FileCopyrightText: 2025 Canonical Ltd
// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
//

package nfregistration

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/nfConfigApi"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"github.com/TOSSI-Foundation/tossi-smf/consumer"
	smf_context "github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
)

var (
	keepAliveTimer      *time.Timer
	keepAliveTimerMutex sync.Mutex
	registerCtxMutex    sync.Mutex
	afterFunc           = time.AfterFunc
)

const (
	defaultHeartbeatTimer int32 = 60
	retryTime                   = 10 * time.Second
)

// StartNfRegistrationService starts the registration service.
// If the new config is empty, the NF deregisters from the NRF. Else, it registers to the NRF.
// It cancels registerCancel to ensure that only one registration process runs at the time.
func StartNfRegistrationService(ctx context.Context, sessionManagementConfigChan <-chan []nfConfigApi.SessionManagement) {
	var registerCancel context.CancelFunc
	var registerCtx context.Context
	lastRegisteredConfig := []nfConfigApi.SessionManagement{}
	nfInstanceID := smf_context.SMF_Self().NfInstanceID
	logger.NrfRegistrationLog.Infow("SMF: register to NRF service started", "smf", nfInstanceID)
	for {
		select {
		case <-ctx.Done():
			if registerCancel != nil {
				registerCancel()
			}
			logger.NrfRegistrationLog.Infow("SMF: NF registration service shutting down", "smf", nfInstanceID)
			return

		case newConfig := <-sessionManagementConfigChan:
			if len(newConfig) == 0 {
				logger.NrfRegistrationLog.Debugw("SMF: session management config is empty. SMF will deregister", "smf", nfInstanceID)
				DeregisterNF()
				lastRegisteredConfig = nil
				continue
			}
			if IsRegistrationRequired(newConfig, lastRegisteredConfig) {
				logger.NrfRegistrationLog.Debugw("SMF: detected changes in NF profile relevant config. Registering", "smf", nfInstanceID)
				if registerCancel != nil {
					registerCancel()
				}
				registerCtx, registerCancel = context.WithCancel(context.Background())
				go registerNF(registerCtx, newConfig)
				copyConfig, err := deepCopySessionManagement(newConfig)
				if err != nil {
					logger.NrfRegistrationLog.Errorw("Deep copy failed", "error", err)
					continue
				}
				lastRegisteredConfig = copyConfig
			} else {
				logger.NrfRegistrationLog.Debugw("SMF: no changes in NF profile relevant config. Skipping re-registration", "smf", nfInstanceID)
			}
		}
	}
}

func deepCopySessionManagement(input []nfConfigApi.SessionManagement) ([]nfConfigApi.SessionManagement, error) {
	b, err := json.Marshal(input)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal session management config: %w", err)
	}

	cloned := []nfConfigApi.SessionManagement{}
	if err := json.Unmarshal(b, &cloned); err != nil {
		return nil, fmt.Errorf("failed to unmarshal session management config: %w", err)
	}

	return cloned, nil
}

func IsRegistrationRequired(newConfigs, oldConfigs []nfConfigApi.SessionManagement) bool {
	if len(newConfigs) != len(oldConfigs) {
		return true
	}

	for i := range newConfigs {
		newCfg := newConfigs[i]
		oldCfg := oldConfigs[i]
		if newCfg.PlmnId.GetMcc() != oldCfg.PlmnId.GetMcc() || newCfg.PlmnId.GetMnc() != oldCfg.PlmnId.GetMnc() {
			return true
		}
		if newCfg.Snssai.GetSst() != oldCfg.Snssai.GetSst() || newCfg.Snssai.GetSd() != oldCfg.Snssai.GetSd() {
			return true
		}
		newDnnSet := make(map[string]struct{})
		for _, d := range newCfg.IpDomain {
			newDnnSet[d.GetDnnName()] = struct{}{}
		}
		for _, d := range oldCfg.IpDomain {
			if _, exists := newDnnSet[d.GetDnnName()]; !exists {
				return true
			}
		}
		if len(newDnnSet) != len(oldCfg.IpDomain) {
			return true
		}
	}
	return false
}

// registerNF sends a RegisterNFInstance.
// If it fails, it keeps retrying until the context is cancelled by StartNfRegistrationService
var registerNF = func(registerCtx context.Context, newSessionManagementConfig []nfConfigApi.SessionManagement) {
	registerCtxMutex.Lock()
	defer registerCtxMutex.Unlock()
	interval := 0 * time.Millisecond
	nfInstanceID := smf_context.SMF_Self().NfInstanceID
	for {
		select {
		case <-registerCtx.Done():
			logger.NrfRegistrationLog.Infow("NRF registration no longer needed: it was cancelled")
			return
		case <-time.After(interval):
			if registerCtx.Err() != nil {
				logger.NrfRegistrationLog.Infow("SMF: registration aborted just before sending RegisterNFInstance", "smf", nfInstanceID)
				return
			}
			nfProfile, _, err := consumer.SendRegisterNFInstance(newSessionManagementConfig)
			if err != nil {
				logger.NrfRegistrationLog.Errorw("Registration with the NRF failed, retrying", "error", err.Error())
				interval = retryTime
				continue
			}
			logger.NrfRegistrationLog.Infow("Registered with the NRF", "heartbeat_s", nfProfile.GetHeartBeatTimer())
			tossilog.LogReady(logger.AppLog, "SMF", "heartbeat_s", nfProfile.GetHeartBeatTimer())
			startKeepAliveTimer(nfProfile.GetHeartBeatTimer(), newSessionManagementConfig)
			return
		}
	}
}

// heartbeatNF is the callback function, this is called when keepalivetimer elapsed.
// It sends an Update NF instance to the NRF. If it fails, it tries to register again.
// keepAliveTimer is restarted at the end.
func heartbeatNF(sessionConfig []nfConfigApi.SessionManagement) {
	keepAliveTimerMutex.Lock()
	if keepAliveTimer == nil {
		keepAliveTimerMutex.Unlock()
		logger.NrfRegistrationLog.Infow("NRF heartbeat stopped")
		return
	}
	keepAliveTimerMutex.Unlock()

	patchItem := []models.PatchItem{
		{
			Op:    models.PATCHOPERATION_REPLACE,
			Path:  "/nfStatus",
			Value: models.NFSTATUS_REGISTERED,
		},
	}
	patchItem = append(patchItem, loadPatch()...)
	nfProfile, problemDetails, err := consumer.SendUpdateNFInstance(patchItem)

	if shouldRegister(problemDetails, err) {
		logger.NrfRegistrationLog.Debugw("NF heartbeat failed. Trying to register again")
		nfProfile, _, err = consumer.SendRegisterNFInstance(sessionConfig)
		if err != nil {
			logger.NrfRegistrationLog.Errorw("Registration with the NRF failed", "error", err.Error())
		} else {
			logger.NrfRegistrationLog.Infow("Registered with the NRF", "heartbeat_s", nfProfile.GetHeartBeatTimer())
		}
	} else {
		logger.NrfRegistrationLog.Debugw("SMF update NF instance (heartbeat) succeeded")
	}
	startKeepAliveTimer(nfProfile.GetHeartBeatTimer(), sessionConfig)
}

func shouldRegister(problemDetails *models.ProblemDetails, err error) bool {
	if problemDetails != nil {
		logger.NrfRegistrationLog.Warnw("The NRF refused a heartbeat", "problem", fmt.Sprintf("%+v", problemDetails))
		return true
	}
	if err != nil {
		logger.NrfRegistrationLog.Warnw("Heartbeat to the NRF failed", "error", err.Error())
		return true
	}
	return false
}

var DeregisterNF = func() {
	keepAliveTimerMutex.Lock()
	stopKeepAliveTimer()
	keepAliveTimerMutex.Unlock()
	err := consumer.SendDeregisterNFInstance()
	if err != nil {
		logger.NrfRegistrationLog.Warnw("Deregistration from the NRF failed", "error", err.Error())
		return
	}
	logger.NrfRegistrationLog.Infow("Deregistered from the NRF")
}

func startKeepAliveTimer(profileHeartbeatTimer int32, sessionConfig []nfConfigApi.SessionManagement) {
	keepAliveTimerMutex.Lock()
	stopKeepAliveTimer()
	defer keepAliveTimerMutex.Unlock()
	heartbeatTimer := defaultHeartbeatTimer
	if profileHeartbeatTimer > 0 {
		heartbeatTimer = profileHeartbeatTimer
	}
	heartbeatFunction := func() { heartbeatNF(sessionConfig) }
	// AfterFunc starts a timer and waits for keepAliveTimer to elapse and then calls heartbeatNF function
	keepAliveTimer = afterFunc(time.Duration(heartbeatTimer)*time.Second, heartbeatFunction)
	logger.NrfRegistrationLog.Debugw("Started heartbeat timer sec", "heartbeat_timer", heartbeatTimer)
}

func stopKeepAliveTimer() {
	if keepAliveTimer != nil {
		keepAliveTimer.Stop()
		keepAliveTimer = nil
		logger.NrfRegistrationLog.Debugw("Stopped heartbeat timer")
	}
}
