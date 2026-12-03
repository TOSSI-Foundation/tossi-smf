// SPDX-FileCopyrightText: 2022-present Intel Corporation
// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package consumer

import (
	"context"
	"fmt"
	"net"
	"net/http"

	"github.com/TOSSI-Foundation/Tossi-libs/nas/nasConvert"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	smf_context "github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
)

// SendSMPolicyAssociationCreate create the session management association to the PCF
func SendSMPolicyAssociationCreate(smContext *smf_context.SMContext) (*models.SmPolicyDecision, int, error) {
	httpRspStatusCode := http.StatusInternalServerError
	if smContext.SMPolicyClient == nil {
		return nil, httpRspStatusCode, fmt.Errorf("smContext not selected PCF")
	}

	pduSessionType := nasConvert.PDUSessionTypeToModels(smContext.SelectedPDUSessionType)
	if !pduSessionType.IsValid() {
		return nil, http.StatusBadRequest, fmt.Errorf("invalid selected PDU session type %d for PCF policy association", smContext.SelectedPDUSessionType)
	}

	if smContext.Snssai == nil {
		return nil, http.StatusBadRequest, fmt.Errorf("missing S-NSSAI for PCF policy association")
	}

	smPolicyData := models.SmPolicyContextData{
		Supi:         smContext.Supi,
		PduSessionId: smContext.PDUSessionID,
		NotificationUri: fmt.Sprintf("%s://%s:%d/nsmf-callback/sm-policies/%s",
			smf_context.SMF_Self().URIScheme,
			smf_context.SMF_Self().RegisterIPv4,
			smf_context.SMF_Self().SBIPort,
			smContext.Ref,
		),
		Dnn:            smContext.Dnn,
		PduSessionType: pduSessionType,
		AccessType:     smContext.AnType.Ptr(),
		RatType:        smContext.RatType.Ptr(),
		Ipv4Address:    openapi.PtrString(smContext.PDUAddress.Ip.To4().String()),
		SubsSessAmbr:   smContext.DnnConfiguration.SessionAmbr,
		SubsDefQos:     smContext.DnnConfiguration.Var5gQosProfile,
		SliceInfo:      *smContext.Snssai,
		ServingNetwork: models.NewPlmnIdNid(smContext.ServingNetwork.Mcc, smContext.ServingNetwork.Mnc),
		SuppFeat:       openapi.PtrString("F"),
	}
	// The PCF binds an application session to its subscriber by GPSI when the AF names one, so the
	// policy association carries it.
	if smContext.Gpsi != "" {
		smPolicyData.Gpsi = openapi.PtrString(smContext.Gpsi)
	}

	var smPolicyDecision *models.SmPolicyDecision
	apiCreateSMPolicyRequest := smContext.SMPolicyClient.SMPoliciesCollectionAPI.CreateSMPolicy(context.Background())
	apiCreateSMPolicyRequest = apiCreateSMPolicyRequest.SmPolicyContextData(smPolicyData)
	if smPolicyDecisionFromPCF, httpRsp, err := smContext.SMPolicyClient.SMPoliciesCollectionAPI.CreateSMPolicyExecute(apiCreateSMPolicyRequest); err != nil {
		if httpRsp != nil {
			httpRspStatusCode = httpRsp.StatusCode
			if rspCloseErr := httpRsp.Body.Close(); rspCloseErr != nil {
				logger.ConsumerLog.Errorw("CreateSMPolicy response body cannot close", "error", rspCloseErr)
			}
		}
		return nil, httpRspStatusCode, fmt.Errorf("setup sm policy association failed: %s", err.Error())
	} else {
		httpRspStatusCode = http.StatusCreated
		smPolicyDecision = smPolicyDecisionFromPCF
		if httpRsp != nil {
			if rspCloseErr := httpRsp.Body.Close(); rspCloseErr != nil {
				logger.ConsumerLog.Errorw("CreateSMPolicy response body cannot close", "error", rspCloseErr)
			}
		}
	}

	if err := validateSmPolicyDecision(smPolicyDecision); err != nil {
		return nil, httpRspStatusCode, fmt.Errorf("setup sm policy association failed: %s", err.Error())
	}

	return smPolicyDecision, httpRspStatusCode, nil
}

func SendSMPolicyAssociationDelete(smContext *smf_context.SMContext, smDelReq *models.ReleaseSmContextRequest) (int, error) {
	// A session released before ever getting a PCF policy client (e.g. caught mid-establishment)
	// has nothing to tear down. This is a successful no-op, not an error: callers such as
	// releaseUnrestorableSession must not report the session as failed to release just because
	// it never had a PCF association to delete.
	if smContext.SMPolicyClient == nil {
		return http.StatusNoContent, nil
	}

	smPolicyDelData := models.SmPolicyDeleteData{
		ServingNetwork: models.NewPlmnIdNid(smContext.ServingNetwork.Mcc, smContext.ServingNetwork.Mnc),
	}

	// User location info
	jd := smDelReq.GetJsonData()
	if jd.HasUeLocation() {
		smPolicyDelData.SetUserLocationInfo(jd.GetUeLocation())
	} else if jd.HasAddUeLocation() {
		smPolicyDelData.SetUserLocationInfo(jd.GetAddUeLocation())
	}

	// UE Time Zone
	if jd.GetUeTimeZone() != "" {
		smPolicyDelData.SetUeTimeZone(jd.GetUeTimeZone())
	}

	// RAN/NAS Release Cause
	ranNasRelCause := models.NewRanNasRelCause()
	ranNasRelCause.SetVar5gMmCause(jd.GetVar5gMmCauseValue())
	if jd.HasNgApCause() {
		ranNasRelCause.SetNgApCause(jd.GetNgApCause())
	}
	smPolicyDelData.SetRanNasRelCauses([]models.RanNasRelCause{*ranNasRelCause})

	// Policy Id (supi-pduSessId)
	smPolicyID := fmt.Sprintf("%s-%d", smContext.Supi, smContext.PDUSessionID)

	// Send to  PCF
	apiDeleteSMPolicyRequest := smContext.SMPolicyClient.IndividualSMPolicyDocumentAPI.DeleteSMPolicy(context.Background(), smPolicyID)
	apiDeleteSMPolicyRequest = apiDeleteSMPolicyRequest.SmPolicyDeleteData(smPolicyDelData)
	if httpRsp, err := smContext.SMPolicyClient.IndividualSMPolicyDocumentAPI.DeleteSMPolicyExecute(apiDeleteSMPolicyRequest); err != nil {
		logger.ConsumerLog.Warnw("Smf policy delete failed", "error", err)
		if httpRsp != nil {
			if rspCloseErr := httpRsp.Body.Close(); rspCloseErr != nil {
				logger.ConsumerLog.Errorw("DeleteSMPolicy response body cannot close", "error", rspCloseErr)
			}
		}
		return 0, err
	} else {
		defer func() {
			if rspCloseErr := httpRsp.Body.Close(); rspCloseErr != nil {
				logger.ConsumerLog.Errorw("DeleteSMPolicy response body cannot close", "error", rspCloseErr)
			}
		}()
		return httpRsp.StatusCode, nil
	}
}

// SendSMPolicyUeIpChange tells the PCF that the UE address changed after the
// policy association was created (trigger UE_IP_CH, TS 29.512). This happens
// when the UPF assigns the UE address: the association still carries the
// address the SMF picked, so AF requests addressed by UE IP find nothing.
var SendSMPolicyUeIpChange = func(smContext *smf_context.SMContext, oldIp, newIp net.IP) error {
	if smContext.SMPolicyClient == nil || newIp.To4() == nil {
		return nil
	}
	upd := models.SmPolicyUpdateContextData{
		RepPolicyCtrlReqTriggers: []models.PolicyControlRequestTrigger{models.POLICYCONTROLREQUESTTRIGGER_UE_IP_CH},
	}
	upd.SetIpv4Address(newIp.To4().String())
	if v4 := oldIp.To4(); v4 != nil && !v4.IsUnspecified() {
		upd.SetRelIpv4Address(v4.String())
	}

	smPolicyID := fmt.Sprintf("%s-%d", smContext.Supi, smContext.PDUSessionID)
	api := smContext.SMPolicyClient.IndividualSMPolicyDocumentAPI
	_, httpRsp, err := api.UpdateSMPolicyExecute(api.UpdateSMPolicy(context.Background(), smPolicyID).SmPolicyUpdateContextData(upd))
	if httpRsp != nil && httpRsp.Body != nil {
		if rspCloseErr := httpRsp.Body.Close(); rspCloseErr != nil {
			logger.ConsumerLog.Errorw("UpdateSMPolicy response body cannot close", "error", rspCloseErr)
		}
	}
	if err != nil {
		return fmt.Errorf("sm policy update (UE_IP_CH) failed: %w", err)
	}
	return nil
}

func validateSmPolicyDecision(smPolicy *models.SmPolicyDecision) error {
	// Validate just presence of important IEs as of now
	// Sess Rules
	for name, rule := range smPolicy.GetSessRules() {
		if rule.AuthSessAmbr == nil {
			logger.ConsumerLog.Errorw("SM policy decision rule validation failure, authorised session ambr missing", "name", name)
			return fmt.Errorf("authorised session ambr missing")
		}

		if rule.AuthDefQos == nil {
			logger.ConsumerLog.Errorw("SM policy decision rule validation failure, authorised default qos missing", "name", name)
			return fmt.Errorf("authorised default qos missing")
		}
	}
	return nil
}
