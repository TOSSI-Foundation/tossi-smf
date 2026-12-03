// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package producer

import (
	"github.com/TOSSI-Foundation/Tossi-libs/nas/nasMessage"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/qos"
	"github.com/TOSSI-Foundation/tossi-smf/util"
)

// answerUERequestedModification answers a PDU Session Modification Request from the UE.
//
// A UE that finds an error in a QoS rule it holds asks for the rule to be deleted, with 5GSM cause
// #83 or #84 (TS 24.501 clause 6.4.1.3). That request is accepted: a PDU Session Modification
// Command with the UE's PTI deletes the rules. Anything else the UE asks for needs a policy
// decision the SMF cannot make alone, so it is rejected, with cause #37 when QoS was requested and
// #31 otherwise. Left unanswered, the UE repeats the request every time T3581 (16 s) expires.
func answerUERequestedModification(
	smContext *context.SMContext,
	request *nasMessage.PDUSessionModificationRequest,
	response *models.UpdateSmContext200Response,
) {
	pti := request.GetPTI()
	var cause uint8
	if request.Cause5GSM != nil {
		cause = request.Cause5GSM.GetCauseValue()
	}
	var requestedRules []byte
	if request.RequestedQosRules != nil {
		requestedRules = request.RequestedQosRules.GetQoSRules()
	}

	var (
		n1Msg     []byte
		err       error
		contentID string
	)
	ruleIDs, onlyDeletions := qos.RequestedRuleDeletions(requestedRules)
	if onlyDeletions && request.RequestedQosFlowDescriptions == nil {
		smContext.SubPduSessLog.Infow("PDU session update: UE asks to delete QoS rules (5GSM cause), accepted", "rule_ids", tossilog.Text(ruleIDs), "cause", cause)
		n1Msg, err = context.BuildGSMPDUSessionModificationCommandDeletingQosRules(smContext, pti, ruleIDs)
		contentID = "PDUSessionModificationCommand"
	} else {
		rejectCause := nasMessage.Cause5GSMRequestRejectedUnspecified
		if request.RequestedQosRules != nil || request.RequestedQosFlowDescriptions != nil {
			rejectCause = nasMessage.Cause5GSM5GSQoSNotAccepted
		}
		smContext.SubPduSessLog.Warnw("PDU session update: UE-requested modification (5GSM cause) rejected with 5GSM cause", "cause", cause, "reject_cause", rejectCause)
		n1Msg, err = context.BuildGSMPDUSessionModificationReject(smContext, pti, rejectCause)
		contentID = "PDUSessionModificationReject"
	}
	if err != nil {
		smContext.SubPduSessLog.Errorw("PDU session update: build failed", "content_id", contentID, "error", err)
		return
	}

	tmpFile, err := util.CreatePayloadTempFile(n1Msg)
	if err != nil {
		smContext.SubPduSessLog.Errorw("Answer UE requested modification failed", "error", err)
		return
	}
	response.SetBinaryDataN1SmMessage(tmpFile)
	jsonData := response.GetJsonData()
	jsonData.SetN1SmMsg(models.RefToBinaryData{ContentId: contentID})
	response.SetJsonData(jsonData)
}
