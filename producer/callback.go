// Copyright 2019 free5GC.org
// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package producer

import (
	"context"
	"fmt"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"net/http"
	"strings"

	"github.com/TOSSI-Foundation/Tossi-libs/nas/nasType"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	nrfCache "github.com/TOSSI-Foundation/Tossi-libs/openapi/nrfcache"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/utils"
	"github.com/TOSSI-Foundation/Tossi-libs/util/httpwrapper"
	"github.com/TOSSI-Foundation/tossi-smf/consumer"
	smfContext "github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
	"github.com/TOSSI-Foundation/tossi-smf/qos"
	"github.com/TOSSI-Foundation/tossi-smf/transaction"
	"github.com/TOSSI-Foundation/tossi-smf/util"
)

var (
	NRFCacheRemoveNfProfileFromNrfCache = nrfCache.RemoveNfProfileFromNrfCache
	SendRemoveSubscription              = consumer.SendRemoveSubscription
)

func HandleSMPolicyUpdateNotify(eventData interface{}) error {
	txn := eventData.(*transaction.Transaction)
	request := txn.Req.(models.SmPolicyNotification)
	smContext := txn.Ctxt.(*smfContext.SMContext)

	logger.PduSessLog.Infow("In HandleSMPolicyUpdateNotify")

	smContext.SMLock.Lock()

	if smContext.SMContextState != smfContext.SmStateActive {
		logger.PduSessLog.Warnw("SM context should be active, but is not", "supi", smContext.Supi, "pdu_session_id", smContext.PDUSessionID, "sm_context_state", smContext.SMContextState.String())
	}

	logger.PduSessLog.Infow("Building SM Policy Update, PDU Session ID", "ue", smContext.Supi, "pdu_session_id", smContext.PDUSessionID)

	policyUpdates := qos.BuildSmPolicyUpdate(&smContext.SmPolicyData, request.SmPolicyDecision)

	smContext.SmPolicyUpdates = append(smContext.SmPolicyUpdates[:0], policyUpdates)

	// Build PFCP params while locked (if it reads shared state)
	pfcpParam := BuildPfcpParam(smContext)

	// Change state before sending PFCP
	smContext.ChangeState(smfContext.SmStatePfcpModify)

	smContext.SMLock.Unlock()

	if err := SendPfcpSessionModifyReq(smContext, pfcpParam); err != nil {
		smContext.SMLock.Lock()

		smContext.SubCtxLog.Errorw("PFCP session modify failed", "error", err)

		logger.PduSessLog.Infow("SM context state after the PFCP error", "supi", smContext.Supi, "pdu_session_id", smContext.PDUSessionID, "sm_context_state", smContext.SMContextState.String())

		smContext.SMLock.Unlock()

		httpResponse := makePduCtxtModifyErrRsp(smContext, err.Error())
		txn.Err = err
		txn.Rsp = httpResponse
		return err
	}

	logger.PduSessLog.Infow("PFCP modify successful, PDU Session ID", "ue", smContext.Supi, "pdu_session_id", smContext.PDUSessionID)

	if err := BuildAndSendQosN1N2TransferMsg(smContext); err != nil {
		logger.PduSessLog.Errorw("Failed to build/send N1/N2 QoS transfer message", "error", err)
		txn.Err = err
		return err
	}

	smContext.SMLock.Lock()

	smContext.ChangeState(smfContext.SmStateActive)
	smContext.SubCtxLog.Infow("PFCP Modify success and N1N2 Msg sent, new state", "sm_context_state", smContext.SMContextState.String())

	smContext.SMLock.Unlock()

	txn.Rsp = &httpwrapper.Response{
		Status: http.StatusOK,
		Body:   nil,
	}

	return nil
}

// BuildPfcpParam constructs the PFCP parameters (PDRs, FARs, QERs,) for a given SMContext.
// It analyzes the SM Policy updates and the current data paths in the SM context to:
//  1. Create or modify PDRs (Packet Detection Rules), FARs (Forwarding Action Rules), and QERs (QoS Enforcement Rules).
//  2. Identify PDRs, FARs, and QERs to be removed if the policy indicates a release-only scenario.
//  3. Activate UL/DL tunnels on the UPFs if needed.
//
// This function returns a pfcpParam structure containing lists of rules to add or remove for PFCP session management.
func BuildPfcpParam(smContext *smfContext.SMContext) *pfcpParam {
	// Initialize PFCP parameter container
	pfcpParam := &pfcpParam{
		pdrList:   []*smfContext.PDR{},
		farList:   []*smfContext.FAR{},
		qerList:   []*smfContext.QER{},
		removePDR: []*smfContext.PDR{},
		removeFAR: []*smfContext.FAR{},
		removeQER: []*smfContext.QER{},
	}

	// Initialize map to track UPFs pending PFCP configuration
	smContext.PendingUPF = make(smfContext.PendingUPF)

	// Determine if we only need to release existing rules (no new policy).
	// A valid rule is one where both the map key and PccRuleId are non-empty.
	// Release-only when PccRules is present but contains no valid rules.
	shouldSendReleaseOnly := false
	ruleid := "default"

	if len(smContext.SmPolicyUpdates) > 0 && smContext.SmPolicyUpdates[0].SmPolicyDecision.HasPccRules() {
		validRuleID := ""
		for ruleId, rule := range smContext.SmPolicyUpdates[0].SmPolicyDecision.GetPccRules() {
			logger.PduSessLog.Infow("[BuildPfcpParam] Checking PCC RuleId", "rule_id", ruleId, "rule", tossilog.Text(rule))
			if ruleId != "" && rule.GetPccRuleId() != "" {
				validRuleID = ruleId
				break
			}
			logger.PduSessLog.Warnw("[BuildPfcpParam] Skipping invalid PCC rule: key", "rule_id", ruleId, "pcc_rule", rule.GetPccRuleId())
		}
		if validRuleID != "" {
			ruleid = validRuleID
		} else {
			shouldSendReleaseOnly = true
		}
	}
	logger.PduSessLog.Infow("[BuildPfcpParam] Using PCC RuleId", "rule_id", ruleid, "release_only", tossilog.Text(shouldSendReleaseOnly))

	// Iterate over all active data paths in the SM context
	for dpIndex, dataPath := range smContext.Tunnel.DataPathPool {
		logger.PduSessLog.Infow("Building the PFCP rules of a data path", "path_index", dpIndex, "active", dataPath.Activated)
		if !dataPath.Activated {
			logger.PduSessLog.Infow("Inactive data path skipped", "path", dataPath)
			continue
		}

		ANUPF := dataPath.FirstDPNode
		var dedQERs []*smfContext.QER
		var err error
		logger.PduSessLog.Infow("Data path through the UPF", "upf", ANUPF.GetNodeIP())

		// Only create/activate QERs and tunnels if not release-only
		if !shouldSendReleaseOnly {
			dedQERs, err = ANUPF.CreateDedicatedQosQer(smContext)
			if err != nil {
				logger.PduSessLog.Warnw("[BuildPfcpParam] CreateSessRuleQer failed", "error", err)
			} else {
				logger.PduSessLog.Infow("[BuildPfcpParam] Created dedicated QER(s)", "ded_qers_count", len(dedQERs))
			}

			if err := dataPath.ActivateUlDlTunnel(smContext); err != nil {
				logger.PduSessLog.Errorw("Activate UL/DL tunnel failed", "error", err)
			}
		}

		// ----------------------
		// Handle Downlink PDRs
		// ----------------------
		if dlPDR, ok := ANUPF.DownLinkTunnel.PDR[ruleid]; ok {
			logger.PduSessLog.Infow("[BuildPfcpParam] Checking DL PDR: Name, ID", "ruleid", ruleid, "pdr_id", dlPDR.PDRID)

			// Release-only scenario: mark PDR, FAR, QER for removal
			if shouldSendReleaseOnly {
				logger.PduSessLog.Infow("[BuildPfcpParam] Marking DL PDR for removal", "pdr", ruleid)
				pfcpParam.removePDR = append(pfcpParam.removePDR, dlPDR)
				if dlPDR.FAR != nil {
					pfcpParam.removeFAR = append(pfcpParam.removeFAR, dlPDR.FAR)
				}
				if dlPDR.QER != nil {
					pfcpParam.removeQER = append(pfcpParam.removeQER, dlPDR.QER...)
				}

				// Mark UL PDR, FAR, QER for removal
				if ulPDR, ok := ANUPF.UpLinkTunnel.PDR[ruleid]; ok {
					logger.PduSessLog.Infow("[BuildPfcpParam] Marking UL PDR for removal", "pdr", ruleid)
					pfcpParam.removePDR = append(pfcpParam.removePDR, ulPDR)
					if ulPDR.FAR != nil {
						pfcpParam.removeFAR = append(pfcpParam.removeFAR, ulPDR.FAR)
					}
					if ulPDR.QER != nil {
						pfcpParam.removeQER = append(pfcpParam.removeQER, ulPDR.QER...)
					}
				}
				continue
			}

			// Attach dedicated QERs to DL PDR
			if len(dedQERs) > 0 {
				dlPDR.QER = dedQERs
			}
			if dlPDR.Precedence == 0 {
				dlPDR.Precedence = 1
			}

			// Set PDI fields for core interface
			dlPDR.PDI.SourceInterface = smfContext.SourceInterface{InterfaceValue: smfContext.SourceInterfaceCore}
			dlPDR.PDI.NetworkInstance = nasType.Dnn(smContext.Dnn)

			// Configure FAR for downlink traffic
			if dlPDR.FAR == nil {
				logger.PduSessLog.Errorw("DlPDR.FAR is nil")
			}
			dlFAR := dlPDR.FAR
			if dlFAR != nil {
				dlFAR.ApplyAction = smfContext.ApplyAction{
					Buff: true, Drop: false, Dupl: false, Forw: false, Nocp: true,
				}
			}

			// Append to PFCP param lists
			pfcpParam.pdrList = append(pfcpParam.pdrList, dlPDR)
			if dlFAR != nil {
				pfcpParam.farList = append(pfcpParam.farList, dlFAR)
			} else {
				logger.PduSessLog.Errorw("DlPDR.FAR is nil")
			}
			if len(dedQERs) > 0 {
				pfcpParam.qerList = append(pfcpParam.qerList, dedQERs...)
			} else {
				logger.PduSessLog.Errorw("Dedicated QER is nil")
			}

			smContext.PendingUPF[ANUPF.GetNodeIP()] = true
		}

		// ----------------------
		// Handle Uplink PDRs
		// ----------------------
		if ulPDR, ok := ANUPF.UpLinkTunnel.PDR[ruleid]; ok {
			if shouldSendReleaseOnly {
				// Mark UL PDR, FAR, QER for removal
				pfcpParam.removePDR = append(pfcpParam.removePDR, ulPDR)
				if ulPDR.FAR != nil {
					pfcpParam.removeFAR = append(pfcpParam.removeFAR, ulPDR.FAR)
				}
				if ulPDR.QER != nil {
					pfcpParam.removeQER = append(pfcpParam.removeQER, ulPDR.QER...)
				}
				continue
			}

			// Attach dedicated QERs to UL PDR
			if len(dedQERs) > 0 {
				ulPDR.QER = dedQERs
			}
			if ulPDR.Precedence == 0 {
				ulPDR.Precedence = 1
			}

			// Set PDI and outer header removal for access interface
			ulPDR.PDI.SourceInterface = smfContext.SourceInterface{InterfaceValue: smfContext.SourceInterfaceAccess}
			ulPDR.PDI.LocalFTeid = &smfContext.FTEID{Ch: true}
			ulPDR.PDI.NetworkInstance = nasType.Dnn(smContext.Dnn)
			ulPDR.OuterHeaderRemoval = &smfContext.OuterHeaderRemoval{
				OuterHeaderRemovalDescription: smfContext.OuterHeaderRemovalGtpUUdpIpv4,
			}

			// Configure FAR for UL traffic
			if ulPDR.FAR == nil {
				logger.PduSessLog.Errorw("UlPDR.FAR is nil")
			}
			ulFAR := ulPDR.FAR
			if ulFAR != nil {
				ulFAR.ApplyAction = smfContext.ApplyAction{Forw: true}
				ulFAR.ForwardingParameters = &smfContext.ForwardingParameters{
					DestinationInterface: smfContext.DestinationInterface{
						InterfaceValue: smfContext.DestinationInterfaceCore,
					},
					NetworkInstance: []byte(smContext.Dnn),
				}
			}

			// Append to PFCP param lists
			pfcpParam.pdrList = append(pfcpParam.pdrList, ulPDR)
			if ulFAR != nil {
				pfcpParam.farList = append(pfcpParam.farList, ulFAR)
			} else {
				logger.PduSessLog.Errorw("UlFAR is nil")
			}

			smContext.PendingUPF[ANUPF.GetNodeIP()] = true
			logger.CtxLog.Debugw("Activate UpLink PDR", "pdr", tossilog.Text(ruleid), "ul_pdr", tossilog.Text(ulPDR))
		}
	}

	return pfcpParam
}

// 3GPP Reference: TS 23.502 §4.3.3.4 – "PDU Session Modification" procedure
func BuildAndSendQosN1N2TransferMsg(smContext *smfContext.SMContext) error {
	// -------------------------------
	// Initialize N1N2 Message Transfer Request
	// -------------------------------
	n1n2Request := models.NewN1N2MessageTransferRequest()
	defer util.CleanupMultipartTempFiles(n1n2Request)

	// -------------------------------
	// Prepare N2 container info (NGAP message)
	// -------------------------------
	// N2 Container Info
	n2InfoContent := models.NewN2InfoContent(models.RefToBinaryData{ContentId: n2SmInformationContentID})
	n2InfoContent.SetNgapIeType(models.NGAPIETYPE_PDU_RES_MOD_REQ)
	smInfo := models.NewN2SmInformation(smContext.PDUSessionID)
	smInfo.SetN2InfoContent(*n2InfoContent)
	if smContext.Snssai != nil {
		smInfo.SetSNssai(*smContext.Snssai)
	}
	n2InfoContainer := models.NewN2InfoContainer(models.N2INFORMATIONCLASS_SM)
	n2InfoContainer.SetSmInfo(*smInfo)

	// -------------------------------
	// Prepare N1 container info (NAS message)
	// -------------------------------

	n1MessageClass, err := models.NewN1MessageClassFromValue("SM")
	if err != nil {
		smContext.SubPduSessLog.Errorw("Failed to create N1 message class", "error", err)
		return err
	}
	n1MessageContent := models.NewRefToBinaryData("GSM_NAS")
	n1MsgContainer := models.NewN1MessageContainer(*n1MessageClass, *n1MessageContent)

	// -------------------------------
	// Fill JsonData for N1N2 transfer
	// -------------------------------
	n1n2Request.SetJsonData(*models.NewN1N2MessageTransferReqData())
	jsonData := n1n2Request.GetJsonData()
	jsonData.SetPduSessionId(smContext.PDUSessionID)
	n1n2Request.SetJsonData(jsonData)

	// -------------------------------
	// Build N1 (NAS) PDU Session Modification Command
	// -------------------------------
	if smNasBuf, err1 := smfContext.BuildGSMPDUSessionModificationCommand(smContext); err1 != nil {
		logger.PduSessLog.Errorw("Build GSM BuildGSMPDUSessionModificationCommand failed", "error", err1)
		return err1
	} else {
		tmpFile, err2 := util.CreatePayloadTempFile(smNasBuf)
		if err2 != nil {
			smContext.SubPduSessLog.Errorw("Failed to create temp file", "error", err2)
			return err2
		} else {
			n1n2Request.SetBinaryDataN1Message(tmpFile)
			jsonData := n1n2Request.GetJsonData()
			jsonData.SetN1MessageContainer(*n1MsgContainer)
			n1n2Request.SetJsonData(jsonData)
		}
	}

	// -------------------------------
	// Build N2 (NGAP) PDUSessionResourceModifyRequestTransfer
	// -------------------------------
	n2Pdu, err := smfContext.BuildPDUSessionResourceModifyRequestTransfer(smContext)
	if err != nil {
		smContext.SubPduSessLog.Errorw("Build PDUSessionResourceModifyRequestTransfer failed", "error", err)
		return err
	} else {
		tmpFile, err1 := util.CreatePayloadTempFile(n2Pdu)
		if err1 != nil {
			smContext.SubPduSessLog.Errorw("Error creating temp file", "error", err1)
			return err1
		} else {
			n1n2Request.SetBinaryDataN2Information(tmpFile)
			jsonData := n1n2Request.GetJsonData()
			jsonData.SetN2InfoContainer(*n2InfoContainer)
			n1n2Request.SetJsonData(jsonData)
		}
	}

	smContext.SubPduSessLog.Infow("QoS N1N2 transfer initiated")
	// Hold SMLock across the transfer so AMF re-discovery's mutation of
	// AMFProfile/ServingNfId/CommunicationClient doesn't race with other SMContext users.
	smContext.SMLock.Lock()
	rspData, err := consumer.SendN1N2TransferWithRediscovery(context.Background(), smContext, n1n2Request)
	smContext.SMLock.Unlock()
	if err != nil {
		smContext.SubPfcpLog.Warnw("N1N2 transfer to the AMF failed", "error", err.Error())
		return err
	}
	// -------------------------------
	// Check response cause
	// -------------------------------
	if rspData.GetCause() == models.N1N2MESSAGETRANSFERCAUSE_N1_MSG_NOT_TRANSFERRED {
		smContext.SubPfcpLog.Errorw("N1N2MessageTransfer failure", "cause", tossilog.Text(rspData.GetCause()))
		return fmt.Errorf("N1N2MessageTransfer failure: %v", rspData.GetCause())
	}

	smContext.SubPduSessLog.Infow("QoS N1N2 Transfer completed")
	return nil
}

func HandleNfSubscriptionStatusNotify(request *httpwrapper.Request) *httpwrapper.Response {
	logger.PduSessLog.Debugw("Handle NF Status Notify")

	notificationData := request.Body.(models.NotificationData)

	problemDetails := NfSubscriptionStatusNotifyProcedure(notificationData)
	if problemDetails != nil {
		return httpwrapper.NewResponse(int(problemDetails.GetStatus()), nil, problemDetails)
	} else {
		return httpwrapper.NewResponse(http.StatusNoContent, nil, nil)
	}
}

// NfSubscriptionStatusNotifyProcedure is handler method of notification procedure.
// According to event type retrieved in the notification data, it performs some actions.
// For example, if event type is deregistered, it deletes cached NF profile and performs an NF discovery.
func NfSubscriptionStatusNotifyProcedure(notificationData models.NotificationData) *models.ProblemDetails {
	logger.ProducerLog.Debugw("NfSubscriptionStatusNotify", "nf_subscription_status_notify", tossilog.Lazy(notificationData))

	if notificationData.GetEvent() == "" || notificationData.GetNfInstanceUri() == "" {
		problemDetails := utils.ProblemDetailsMandatoryIeMissing("Missing IE [Event]/[NfInstanceUri] in NotificationData")
		return problemDetails
	}
	nfInstanceUri := notificationData.GetNfInstanceUri()
	nfInstanceId := nfInstanceUri[strings.LastIndex(nfInstanceUri, "/")+1:]

	logger.ProducerLog.Infow("NF status notification from the NRF", "event", notificationData.GetEvent())
	// If nrf caching is enabled, go ahead and delete the entry from the cache.
	// This will force the PCF to do nf discovery and get the updated nf profile from the NRF.
	if notificationData.GetEvent() == models.NOTIFICATIONEVENTTYPE_NF_DEREGISTERED {
		if smfContext.SMF_Self().EnableNrfCaching {
			ok := NRFCacheRemoveNfProfileFromNrfCache(nfInstanceId)
			logger.ProducerLog.Debugw("Nfinstance deleted from cache", "nf_instance", tossilog.Lazy(nfInstanceId), "ok", tossilog.Lazy(ok))
		}
		if subscriptionId, ok := smfContext.SMF_Self().NfStatusSubscriptions.Load(nfInstanceId); ok {
			logger.ConsumerLog.Debugw("SubscriptionId is", "nf_instance", tossilog.Lazy(nfInstanceId), "string", tossilog.Lazy(subscriptionId.(string)))
			problemDetails, err := SendRemoveSubscription(subscriptionId.(string))
			if problemDetails != nil {
				logger.ConsumerLog.Errorw("Remove NF Subscription Failed Problem", "problem_details", tossilog.Text(problemDetails))
			} else if err != nil {
				logger.ConsumerLog.Errorw("Remove NF Subscription failed", "error", err)
			} else {
				logger.ConsumerLog.Infow("Remove NF Subscription successful")
				smfContext.SMF_Self().NfStatusSubscriptions.Delete(nfInstanceId)
			}
		} else {
			logger.ProducerLog.Infow("NF instance not known here", "nf_instance", nfInstanceId)
		}
	}

	return nil
}
