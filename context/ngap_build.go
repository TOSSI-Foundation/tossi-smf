// Copyright 2019 free5GC.org
// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package context

import (
	"encoding/binary"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/TOSSI-Foundation/Tossi-libs/ngap/aper"
	"github.com/TOSSI-Foundation/Tossi-libs/ngap/ngapConvert"
	"github.com/TOSSI-Foundation/Tossi-libs/ngap/ngapType"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
	"github.com/TOSSI-Foundation/tossi-smf/qos"
)

const DefaultNonGBR5QI = 9

// isGBR5QI reports whether a standardized 5QI is a GBR or delay-critical GBR one (TS 23.501 table
// 5.7.4-1).
func isGBR5QI(fiveQI int32) bool {
	switch {
	case fiveQI >= 1 && fiveQI <= 4, fiveQI >= 65 && fiveQI <= 67, fiveQI >= 71 && fiveQI <= 76,
		fiveQI >= 82 && fiveQI <= 86:
		return true
	}
	return false
}

// buildGBRQosInformation returns the guaranteed and maximum flow bit rates of a GBR QoS flow, or
// nil for a non-GBR flow. TS 38.413 requires the IE for a GBR flow; without it the gNB sets up the
// DRB with no guaranteed bit rate and a voice call cannot meet its QoS precondition. A missing
// guaranteed rate takes the maximum rate and the reverse, as a voice decision often carries one.
func buildGBRQosInformation(qosFlow *models.QosData) *ngapType.GBRQosInformation {
	if qosFlow == nil || !isGBR5QI(qosFlow.GetVar5qi()) {
		return nil
	}
	rate := func(v string) int64 {
		if v == "" {
			return 0
		}
		bps, err := StringToBitRate(v)
		if err != nil {
			logger.CtxLog.Warnw("QoS flow: unreadable bit rate", "qos_id", qosFlow.GetQosId(), "v", v, "error", err)
			return 0
		}
		return int64(bps)
	}
	mbrDl, mbrUl := rate(qosFlow.GetMaxbrDl()), rate(qosFlow.GetMaxbrUl())
	gbrDl, gbrUl := rate(qosFlow.GetGbrDl()), rate(qosFlow.GetGbrUl())
	if gbrDl == 0 {
		gbrDl = mbrDl
	}
	if gbrUl == 0 {
		gbrUl = mbrUl
	}
	if mbrDl == 0 {
		mbrDl = gbrDl
	}
	if mbrUl == 0 {
		mbrUl = gbrUl
	}
	if mbrDl == 0 && mbrUl == 0 {
		logger.CtxLog.Warnw("QoS flow has GBR 5QI but no bit rates", "qos_id", qosFlow.GetQosId(), "qi", qosFlow.GetVar5qi())
		return nil
	}
	return &ngapType.GBRQosInformation{
		MaximumFlowBitRateDL:    ngapType.BitRate{Value: mbrDl},
		MaximumFlowBitRateUL:    ngapType.BitRate{Value: mbrUl},
		GuaranteedFlowBitRateDL: ngapType.BitRate{Value: gbrDl},
		GuaranteedFlowBitRateUL: ngapType.BitRate{Value: gbrUl},
	}
}

func buildAllocationAndRetentionPriority(qosFlow *models.QosData, sessRule *models.SessionRule) ngapType.AllocationAndRetentionPriority {
	priorityLevel := int64(8)
	preemptCap := ngapType.PreEmptionCapabilityPresentMayTriggerPreEmption
	preemptVul := ngapType.PreEmptionVulnerabilityPresentNotPreEmptable

	if sessRule != nil && sessRule.AuthDefQos != nil {
		if value := sessRule.AuthDefQos.GetPriorityLevel(); value > 0 {
			priorityLevel = int64(value)
		}
		if sessRule.AuthDefQos.Arp != nil {
			if value := sessRule.AuthDefQos.Arp.GetPriorityLevel(); value > 0 {
				priorityLevel = int64(value)
			}
			if sessRule.AuthDefQos.Arp.PreemptCap == models.PREEMPTIONCAPABILITY_NOT_PREEMPT {
				preemptCap = ngapType.PreEmptionCapabilityPresentShallNotTriggerPreEmption
			}
			if sessRule.AuthDefQos.Arp.PreemptVuln == models.PREEMPTIONVULNERABILITY_PREEMPTABLE {
				preemptVul = ngapType.PreEmptionVulnerabilityPresentPreEmptable
			}
		}
	}

	if qosFlow != nil {
		if value := qosFlow.GetPriorityLevel(); value > 0 {
			priorityLevel = int64(value)
		}
		if qosFlow.Arp != nil {
			if value := qosFlow.Arp.GetPriorityLevel(); value > 0 {
				priorityLevel = int64(value)
			}
			if qosFlow.Arp.PreemptCap == models.PREEMPTIONCAPABILITY_NOT_PREEMPT {
				preemptCap = ngapType.PreEmptionCapabilityPresentShallNotTriggerPreEmption
			}
			if qosFlow.Arp.PreemptVuln == models.PREEMPTIONVULNERABILITY_PREEMPTABLE {
				preemptVul = ngapType.PreEmptionVulnerabilityPresentPreEmptable
			}
		}
	}

	return ngapType.AllocationAndRetentionPriority{
		PriorityLevelARP:        ngapType.PriorityLevelARP{Value: priorityLevel},
		PreEmptionCapability:    ngapType.PreEmptionCapability{Value: preemptCap},
		PreEmptionVulnerability: ngapType.PreEmptionVulnerability{Value: preemptVul},
	}
}

// sessionAmbrToBps converts a session AMBR for the gNB. ngapConvert.UEAmbrToInt64 reads the unit
// from the second token without looking, so a rate with no unit -- "10", which a policy can carry
// -- indexed past the end and took the SMF down while the transfer was being built: the same
// defect the user plane's converter had, on the other path the same string travels. Anything else
// goes through unchanged, so the gNB is told exactly what it was told before.
func sessionAmbrToBps(ambr string) int64 {
	if len(strings.Split(ambr, " ")) < 2 {
		return 0
	}

	return ngapConvert.UEAmbrToInt64(ambr)
}

func BuildPDUSessionResourceSetupRequestTransfer(ctx *SMContext) ([]byte, error) {
	ANUPF := ctx.Tunnel.DataPathPool.GetDefaultPath().FirstDPNode
	UpNode := ANUPF.UPF
	teidOct := make([]byte, 4)
	binary.BigEndian.PutUint32(teidOct, ANUPF.UpLinkTunnel.TEID)

	resourceSetupRequestTransfer := ngapType.PDUSessionResourceSetupRequestTransfer{}

	// PDU Session Aggregate Maximum Bit Rate
	// This IE is Conditional and shall be present when at least one NonGBR QoS flow is being setup.
	// TODO: should check if there is at least one NonGBR QoS flow
	ie := ngapType.PDUSessionResourceSetupRequestTransferIEs{}
	ie.Id.Value = ngapType.ProtocolIEIDPDUSessionAggregateMaximumBitRate
	ie.Criticality.Value = ngapType.CriticalityPresentReject
	sessRule := ctx.SelectedSessionRule()
	if sessRule == nil || sessRule.AuthSessAmbr == nil {
		return nil, fmt.Errorf("no PDU Session AMBR")
	}
	ie.Value = ngapType.PDUSessionResourceSetupRequestTransferIEsValue{
		Present: ngapType.PDUSessionResourceSetupRequestTransferIEsPresentPDUSessionAggregateMaximumBitRate,
		PDUSessionAggregateMaximumBitRate: &ngapType.PDUSessionAggregateMaximumBitRate{
			PDUSessionAggregateMaximumBitRateDL: ngapType.BitRate{
				Value: sessionAmbrToBps(sessRule.AuthSessAmbr.Downlink),
			},
			PDUSessionAggregateMaximumBitRateUL: ngapType.BitRate{
				Value: sessionAmbrToBps(sessRule.AuthSessAmbr.Uplink),
			},
		},
	}
	resourceSetupRequestTransfer.ProtocolIEs.List = append(resourceSetupRequestTransfer.ProtocolIEs.List, ie)

	// UL NG-U UP TNL Information
	ie = ngapType.PDUSessionResourceSetupRequestTransferIEs{}
	ie.Id.Value = ngapType.ProtocolIEIDULNGUUPTNLInformation
	ie.Criticality.Value = ngapType.CriticalityPresentReject
	UpNode.UpfLock.RLock()
	if len(UpNode.N3Interfaces) == 0 {
		UpNode.UpfLock.RUnlock()
		return nil, fmt.Errorf("no N3Interfaces available in UPF node")
	}
	n3IP, err := UpNode.N3Interfaces[0].IP(ctx.SelectedPDUSessionType)
	UpNode.UpfLock.RUnlock()
	if err != nil {
		return nil, err
	}
	ie.Value = ngapType.PDUSessionResourceSetupRequestTransferIEsValue{
		Present: ngapType.PDUSessionResourceSetupRequestTransferIEsPresentULNGUUPTNLInformation,
		ULNGUUPTNLInformation: &ngapType.UPTransportLayerInformation{
			Present: ngapType.UPTransportLayerInformationPresentGTPTunnel,
			GTPTunnel: &ngapType.GTPTunnel{
				TransportLayerAddress: ngapType.TransportLayerAddress{
					Value: aper.BitString{
						Bytes:     n3IP,
						BitLength: uint64(len(n3IP) * 8),
					},
				},
				GTPTEID: ngapType.GTPTEID{Value: teidOct},
			},
		},
	}

	resourceSetupRequestTransfer.ProtocolIEs.List = append(resourceSetupRequestTransfer.ProtocolIEs.List, ie)

	// PDU Session Type
	ie = ngapType.PDUSessionResourceSetupRequestTransferIEs{}
	ie.Id.Value = ngapType.ProtocolIEIDPDUSessionType
	ie.Criticality.Value = ngapType.CriticalityPresentReject
	ie.Value = ngapType.PDUSessionResourceSetupRequestTransferIEsValue{
		Present: ngapType.PDUSessionResourceSetupRequestTransferIEsPresentPDUSessionType,
		PDUSessionType: &ngapType.PDUSessionType{
			Value: ngapType.PDUSessionTypePresentIpv4,
		},
	}
	resourceSetupRequestTransfer.ProtocolIEs.List = append(resourceSetupRequestTransfer.ProtocolIEs.List, ie)

	// Get Qos Flows
	var qosAddFlows map[string]*models.QosData

	// Initialise QosFlows with existing Ctxt QosFlows, if any
	if len(ctx.SmPolicyData.SmCtxtQosData.QosData) > 0 {
		qosAddFlows = ctx.SmPolicyData.SmCtxtQosData.QosData
	}

	// PCF has provided some update. The added flows join the existing ones: a setup that carried
	// only the added flows would drop the default flow, and the gNB would then map the new flow
	// onto the default DRB.
	if len(ctx.SmPolicyUpdates) > 0 {
		smPolicyUpdates := ctx.SmPolicyUpdates[0]
		if smPolicyUpdates.QosFlowUpdate != nil && smPolicyUpdates.QosFlowUpdate.GetAddQosFlowUpdate() != nil {
			merged := make(map[string]*models.QosData, len(qosAddFlows))
			for name, flow := range qosAddFlows {
				merged[name] = flow
			}
			for name, flow := range smPolicyUpdates.QosFlowUpdate.GetAddQosFlowUpdate() {
				merged[name] = flow
			}
			qosAddFlows = merged
		}
	}

	// QoS Flow Setup Request List
	if len(qosAddFlows) > 0 {
		ie = ngapType.PDUSessionResourceSetupRequestTransferIEs{}
		ie.Id.Value = ngapType.ProtocolIEIDQosFlowSetupRequestList
		ie.Criticality.Value = ngapType.CriticalityPresentReject

		var qosFlowsList []ngapType.QosFlowSetupRequestItem
		for _, qosFlow := range qosAddFlows {
			allocationAndRetentionPriority := buildAllocationAndRetentionPriority(qosFlow, sessRule)

			qosFlowItem := ngapType.QosFlowSetupRequestItem{
				QosFlowIdentifier: ngapType.QosFlowIdentifier{Value: int64(qos.GetQosFlowIdFromQosId(qosFlow.GetQosId()))},
				QosFlowLevelQosParameters: ngapType.QosFlowLevelQosParameters{
					QosCharacteristics: ngapType.QosCharacteristics{
						Present: ngapType.QosCharacteristicsPresentNonDynamic5QI,
						NonDynamic5QI: &ngapType.NonDynamic5QIDescriptor{
							FiveQI: ngapType.FiveQI{
								Value: int64(qosFlow.GetVar5qi()),
							},
						},
					},
					AllocationAndRetentionPriority: allocationAndRetentionPriority,
					GBRQosInformation:              buildGBRQosInformation(qosFlow),
				},
			}
			qosFlowsList = append(qosFlowsList, qosFlowItem)
		}

		ie.Value = ngapType.PDUSessionResourceSetupRequestTransferIEsValue{
			Present: ngapType.PDUSessionResourceSetupRequestTransferIEsPresentQosFlowSetupRequestList,
			QosFlowSetupRequestList: &ngapType.QosFlowSetupRequestList{
				List: qosFlowsList,
			},
		}

		resourceSetupRequestTransfer.ProtocolIEs.List = append(resourceSetupRequestTransfer.ProtocolIEs.List, ie)
	}
	/*else {
		//Do not Delete- Might have to enable default Session rule based flow later

		// QoS Flow Setup Request List
		// Get QFI from PCF
		ie = ngapType.PDUSessionResourceSetupRequestTransferIEs{}
		ie.Id.Value = ngapType.ProtocolIEIDQosFlowSetupRequestList
		ie.Criticality.Value = ngapType.CriticalityPresentReject

		arpPreemptCap := ngapType.PreEmptionCapabilityPresentMayTriggerPreEmption
		if sessRule.AuthDefQos.Arp.PreemptCap == models.PREEMPTIONCAPABILITY_NOT_PREEMPT {
			arpPreemptCap = ngapType.PreEmptionCapabilityPresentShallNotTriggerPreEmption
		}

		arpPreemptVul := ngapType.PreEmptionVulnerabilityPresentNotPreEmptable
		if sessRule.AuthDefQos.Arp.PreemptVuln == models.PREEMPTIONVULNERABILITY_PREEMPTABLE {
			arpPreemptVul = ngapType.PreEmptionVulnerabilityPresentPreEmptable
		}
		//Default Session Rule
		ie.Value = ngapType.PDUSessionResourceSetupRequestTransferIEsValue{
			Present: ngapType.PDUSessionResourceSetupRequestTransferIEsPresentQosFlowSetupRequestList,
			QosFlowSetupRequestList: &ngapType.QosFlowSetupRequestList{

				List: []ngapType.QosFlowSetupRequestItem{
					{
						QosFlowIdentifier: ngapType.QosFlowIdentifier{
							Value: int64(sessRule.AuthDefQos.Var5qi), //DefaultNonGBR5QI,
						},
						QosFlowLevelQosParameters: ngapType.QosFlowLevelQosParameters{
							QosCharacteristics: ngapType.QosCharacteristics{
								Present: ngapType.QosCharacteristicsPresentNonDynamic5QI,
								NonDynamic5QI: &ngapType.NonDynamic5QIDescriptor{
									FiveQI: ngapType.FiveQI{
										Value: int64(sessRule.AuthDefQos.Var5qi), //DefaultNonGBR5QI,
									},
								},
							},
							AllocationAndRetentionPriority: ngapType.AllocationAndRetentionPriority{
								PriorityLevelARP: ngapType.PriorityLevelARP{
									Value: int64(sessRule.AuthDefQos.Arp.PriorityLevel), //15,
								},
								PreEmptionCapability: ngapType.PreEmptionCapability{
									Value: arpPreemptCap, //ngapType.PreEmptionCapabilityPresentShallNotTriggerPreEmption,
								},
								PreEmptionVulnerability: ngapType.PreEmptionVulnerability{
									Value: arpPreemptVul, //ngapType.PreEmptionVulnerabilityPresentNotPreEmptable,
								},
							},
						},
					},
				},
			},
		}
		resourceSetupRequestTransfer.ProtocolIEs.List = append(resourceSetupRequestTransfer.ProtocolIEs.List, ie)
	}*/

	if buf, err := aper.MarshalWithParams(resourceSetupRequestTransfer, "valueExt"); err != nil {
		return nil, fmt.Errorf("encode resourceSetupRequestTransfer failed: %s", err)
	} else {
		return buf, nil
	}
}

// BuildPDUSessionResourceModifyRequestTransfer builds and encodes
// the NGAP PDUSessionResourceModifyRequestTransfer message.
// This is used to update the RAN with QoS flow changes (add/modify/delete).
// 3GPP TS 38.413 8.2.3v16.2.0 (NGAP: PDU Session Resource Modify Request)
func BuildPDUSessionResourceModifyRequestTransfer(ctx *SMContext) ([]byte, error) {
	// Start logging with SUPI and Session ID
	ctx.SubPduSessLog.Infow("Building PDUSessionResourceModifyRequestTransfer, PDU Session ID", "supi", ctx.Supi, "pdu_session_id", ctx.PDUSessionID)

	resourceModifyRequestTransfer := ngapType.PDUSessionResourceModifyRequestTransfer{}

	// ----------------------------------------------------
	// Step 1: Check if only QosFlowToReleaseList should be sent
	// ----------------------------------------------------
	shouldSendReleaseOnly := false
	if len(ctx.SmPolicyUpdates) > 0 && ctx.SmPolicyUpdates[0].SmPolicyDecision.HasPccRules() {
		// If PccRules map is empty → release only
		if len(ctx.SmPolicyUpdates[0].SmPolicyDecision.GetPccRules()) == 0 {
			shouldSendReleaseOnly = true
			logger.PduSessLog.Warnw("PccRules map is empty, setting shouldSendReleaseOnly = true")
		} else {
			// If any PCC rule is unusable (no name) → release only.
			//
			// A rule with no identifier is not unusable: it is a deletion. The PCF sends a removed
			// rule as null (TS 29.512) and it arrives here as an empty rule, which is how
			// qos.GetPccRulesUpdate reads it too. The normal path below releases its flow.
			for ruleId, rule := range ctx.SmPolicyUpdates[0].SmPolicyDecision.GetPccRules() {
				if rule.GetPccRuleId() == "" {
					continue
				}

				if ruleId == "" {
					shouldSendReleaseOnly = true
					logger.PduSessLog.Warnw("Invalid PCC Rule found (ruleId=''), setting shouldSendReleaseOnly = true", "rule_id", ruleId)
					break
				}
			}
		}
	}

	// ----------------------------------------------------
	// Step 2: Handle Release-Only Case
	// ----------------------------------------------------
	if shouldSendReleaseOnly {
		ctx.SubPduSessLog.Infow("PCC rule ID is nil, sending only QosFlowToReleaseList")

		// Find the session's default flow (QosId carries the QFI), only to keep it out of the list.
		//
		// Parsed at full width: GetQosFlowIdFromQosId narrows to uint8 before anything can
		// range-check the result, so a default flow whose id is 257 would be read as flow 1.
		var qfi int32
		for _, qd := range ctx.SmPolicyData.SmCtxtQosData.QosData {
			if qd != nil && qd.GetDefQosFlowIndication() {
				defaultID, err := qos.ParseQosFlowId(qd.GetQosId())
				if err != nil {
					ctx.SubPduSessLog.Errorw("Default QoS data carries no usable flow identifier", "qos_id", qd.GetQosId(), "error", err)

					break
				}

				qfi = int32(defaultID)

				break
			}
		}
		if qfi == 0 {
			ctx.SubPduSessLog.Errorw("Could not determine default QFI to release from SM context")
			return nil, fmt.Errorf("default QFI not found")
		}

		// Build QoS Flow Release List: the dedicated flows the decision withdraws, never the
		// default flow.
		//
		// The default flow lives as long as the PDU session (TS 23.501), so a modify request may
		// not release it. This list used to start with it: a voice bearer withdrawn mid-call
		// asked the radio to drop both flows of the session, the CU refused ("Modification request
		// tries to remove 2 from 2 existing QoS flows") and released the UE, and the call never
		// got its bearer on that side.
		qosFlowToReleaseList := ngapType.QosFlowListWithCause{}
		for _, released := range releasedQosFlowItems(ctx) {
			if released.QosFlowIdentifier.Value == int64(qfi) {
				continue
			}

			qosFlowToReleaseList.List = append(qosFlowToReleaseList.List, released)
		}

		// An empty list does not encode (the IE needs at least one item), and there is nothing to
		// ask the radio anyway: the session keeps its flows as they are.
		if len(qosFlowToReleaseList.List) == 0 {
			ctx.SubPduSessLog.Warnw("Decision withdraws no dedicated QoS flow; nothing to release at the radio")
			return nil, fmt.Errorf("no dedicated QoS flow to release")
		}

		// Add IE to NGAP transfer message
		ie := ngapType.PDUSessionResourceModifyRequestTransferIEs{
			Id:          ngapType.ProtocolIEID{Value: ngapType.ProtocolIEIDQosFlowToReleaseList},
			Criticality: ngapType.Criticality{Value: ngapType.CriticalityPresentReject},
			Value: ngapType.PDUSessionResourceModifyRequestTransferIEsValue{
				Present:              ngapType.PDUSessionResourceModifyRequestTransferIEsPresentQosFlowToReleaseList,
				QosFlowToReleaseList: &qosFlowToReleaseList,
			},
		}
		resourceModifyRequestTransfer.ProtocolIEs.List = append(resourceModifyRequestTransfer.ProtocolIEs.List, ie)
		ctx.SubPduSessLog.Infow("Appended QosFlowToReleaseList with entries", "list_count", len(qosFlowToReleaseList.List))

		// Encode the NGAP message and return
		ctx.SubPduSessLog.Infow("Encoding PDUSessionResourceModifyRequestTransfer structure (QosFlowToReleaseList only)")
		if buf, err := aper.MarshalWithParams(resourceModifyRequestTransfer, "valueExt"); err != nil {
			ctx.SubPduSessLog.Errorw("Failed to encode PDUSessionResourceModifyRequestTransfer", "pdu_session_resource_modify_request_transfer", err)
			return nil, fmt.Errorf("encode resourceModifyRequestTransfer failed: %w", err)
		} else {
			ctx.SubPduSessLog.Infow("Successfully built and encoded PDUSessionResourceModifyRequestTransfer (QosFlowToReleaseList only)")
			return buf, nil
		}
	}

	// ----------------------------------------------------
	// Step 3: Normal QoS Add/Modify Case
	// ----------------------------------------------------

	// Get selected session rule
	sessRule := ctx.SelectedSessionRule()
	if sessRule == nil {
		ctx.SubPduSessLog.Errorw("SelectedSessionRule is nil")
		return nil, fmt.Errorf("sessRule is nil")
	}

	// Session AMBR must be present
	if sessRule.AuthSessAmbr == nil {
		ctx.SubPduSessLog.Errorw("AuthSessAmbr is nil")
		return nil, fmt.Errorf("no PDU Session AMBR")
	}

	// Extract AMBR values
	gbdownlink := sessionAmbrToBps(sessRule.AuthSessAmbr.Downlink)
	gbuplink := sessionAmbrToBps(sessRule.AuthSessAmbr.Uplink)

	// Default QoS params
	var qfi int32
	var qi int32
	priority := int32(8)

	// Prefer deriving QFI from existing SM context QoS data (QosId carries the QFI)
	for _, qd := range ctx.SmPolicyData.SmCtxtQosData.QosData {
		if qd != nil && qd.GetDefQosFlowIndication() {
			defaultID, parseErr := qos.ParseQosFlowId(qd.GetQosId())
			if parseErr != nil {
				// Same reason as everywhere else in this builder: narrowing first makes 257 into
				// flow 1, and the fallback below would ask the radio about it.
				ctx.SubPduSessLog.Errorw("Default QoS data carries no usable flow identifier", "qos_id", qd.GetQosId(), "error", parseErr)

				break
			}

			qfi = int32(defaultID)
			break
		}
	}
	if qfi == 0 {
		ctx.SubPduSessLog.Errorw("Could not determine default QFI from SM context")
		return nil, fmt.Errorf("default QFI not found")
	}

	if sessRule.AuthDefQos != nil {
		qi = sessRule.AuthDefQos.GetVar5qi()
		if sessRule.AuthDefQos.Arp != nil {
			if v := sessRule.AuthDefQos.Arp.GetPriorityLevel(); v > 0 {
				priority = v
			}
		}
	}

	// ----------------------------------------------------
	// Step 4: Check QoS Policy Decision overrides
	// ----------------------------------------------------
	if len(ctx.SmPolicyUpdates) > 0 {
		policyDecision := ctx.SmPolicyUpdates[0].SmPolicyDecision
		if policyDecision != nil {
			for _, qos := range policyDecision.GetQosDecs() {
				// Use the default QoS flow to derive session-level parameters to avoid
				// nondeterminism when multiple QoS decisions exist.
				if !qos.GetDefQosFlowIndication() {
					continue
				}

				ctx.SubPduSessLog.Infow("QoSId, GBR, MBR", "qos_id", qos.GetQosId(), "var5_qi", qos.GetVar5qi(), "ul", qos.GetGbrUl(), "dl", qos.GetGbrDl(), "ul_2", qos.GetMaxbrUl(), "dl_2", qos.GetMaxbrDl())
				// Override AMBR with GBR if available
				if qos.GetGbrDl() != "" {
					if val, err := StringToBitRate(qos.GetGbrDl()); err == nil {
						gbdownlink = int64(val)
					}
				}
				if qos.GetGbrUl() != "" {
					if val, err := StringToBitRate(qos.GetGbrUl()); err == nil {
						gbuplink = int64(val)
					}
				}
				qi = qos.GetVar5qi()
				break
			}
		}
	}
	ctx.SubPduSessLog.Infow("Using QoS bps bps, arp", "dl", gbdownlink, "ul", gbuplink, "qfi", qfi, "priority", priority)

	// Add AMBR IE to NGAP message
	ie := ngapType.PDUSessionResourceModifyRequestTransferIEs{
		Id:          ngapType.ProtocolIEID{Value: ngapType.ProtocolIEIDPDUSessionAggregateMaximumBitRate},
		Criticality: ngapType.Criticality{Value: ngapType.CriticalityPresentReject},
		Value: ngapType.PDUSessionResourceModifyRequestTransferIEsValue{
			Present: ngapType.PDUSessionResourceModifyRequestTransferIEsPresentPDUSessionAggregateMaximumBitRate,
			PDUSessionAggregateMaximumBitRate: &ngapType.PDUSessionAggregateMaximumBitRate{
				PDUSessionAggregateMaximumBitRateDL: ngapType.BitRate{Value: gbdownlink},
				PDUSessionAggregateMaximumBitRateUL: ngapType.BitRate{Value: gbuplink},
			},
		},
	}
	resourceModifyRequestTransfer.ProtocolIEs.List = append(resourceModifyRequestTransfer.ProtocolIEs.List, ie)

	// Default ARP values
	arpPreemptCap := ngapType.PreEmptionCapabilityPresentMayTriggerPreEmption
	arpPreemptVul := ngapType.PreEmptionVulnerabilityPresentNotPreEmptable

	// ----------------------------------------------------
	// Step 5: Handle policy updates (QoS flow add/modify)
	// ----------------------------------------------------
	if len(ctx.SmPolicyUpdates) > 0 {
		policyUpdate := ctx.SmPolicyUpdates[0]
		if policyUpdate != nil && policyUpdate.QosFlowUpdate != nil {
			ctx.SubPduSessLog.Infow("Found QoS flow updates in policy updates")

			// Handle modified flows first
			if len(policyUpdate.QosFlowUpdate.GetModified()) > 0 {
				for qosId, qosData := range policyUpdate.QosFlowUpdate.GetModified() {
					if qosData != nil {
						ctx.SubPduSessLog.Infow("Modified QoS data", "qos_id", qosId, "var5_qi", qosData.GetVar5qi())
						// Convert QosId string to int
						if qfiVal, err := strconv.Atoi(qosData.GetQosId()); err == nil {
							qfi = int32(qfiVal)
						} else {
							ctx.SubPduSessLog.Errorw("Invalid QosId string", "qos_id", qosData.GetQosId())
						}
						// Apply priority and ARP if present
						if qosData.GetPriorityLevel() > 0 {
							if pl := qosData.PriorityLevel.Get(); pl != nil {
								priority = *pl
							}
						}
						if qosData.Arp != nil {
							if pl := qosData.Arp.PriorityLevel.Get(); pl != nil {
								priority = *pl
							}
							if qosData.Arp.PreemptCap == models.PREEMPTIONCAPABILITY_NOT_PREEMPT {
								arpPreemptCap = ngapType.PreEmptionCapabilityPresentShallNotTriggerPreEmption
							}
							if qosData.Arp.PreemptVuln == models.PREEMPTIONVULNERABILITY_PREEMPTABLE {
								arpPreemptVul = ngapType.PreEmptionVulnerabilityPresentPreEmptable
							}
						}
						break
					}
				}
			}

			// Handle added flows if no modified ones
			if len(policyUpdate.QosFlowUpdate.GetAdded()) > 0 {
				for qosId, qosData := range policyUpdate.QosFlowUpdate.GetAdded() {
					if qosData != nil {
						ctx.SubPduSessLog.Infow("Added QoS data", "qos_id", qosId, "var5_qi", qosData.GetVar5qi())
						if qfiVal, err := strconv.Atoi(qosData.GetQosId()); err == nil {
							qfi = int32(qfiVal)
						} else {
							ctx.SubPduSessLog.Errorw("Invalid QosId string", "qos_id", qosData.GetQosId())
						}
						if qosData.GetPriorityLevel() > 0 {
							if pl := qosData.PriorityLevel.Get(); pl != nil {
								priority = *pl
							}
						}
						if qosData.Arp != nil {
							if pl := qosData.Arp.PriorityLevel.Get(); pl != nil {
								priority = *pl
							}
							if qosData.Arp.PreemptCap == models.PREEMPTIONCAPABILITY_NOT_PREEMPT {
								arpPreemptCap = ngapType.PreEmptionCapabilityPresentShallNotTriggerPreEmption
							}
							if qosData.Arp.PreemptVuln == models.PREEMPTIONVULNERABILITY_PREEMPTABLE {
								arpPreemptVul = ngapType.PreEmptionVulnerabilityPresentPreEmptable
							}
						}
						break
					}
				}
			}
		}
	}

	// Apply ARP defaults from session rule if not overridden
	if sessRule.AuthDefQos != nil && sessRule.AuthDefQos.Arp != nil {
		if sessRule.AuthDefQos.Arp.PreemptCap == models.PREEMPTIONCAPABILITY_NOT_PREEMPT {
			arpPreemptCap = ngapType.PreEmptionCapabilityPresentShallNotTriggerPreEmption
		}
		if sessRule.AuthDefQos.Arp.PreemptVuln == models.PREEMPTIONVULNERABILITY_PREEMPTABLE {
			arpPreemptVul = ngapType.PreEmptionVulnerabilityPresentPreEmptable
		}
	}

	ctx.SubPduSessLog.Infow("Final QoS Flow", "qfi", qfi, "priority", priority, "preempt_cap", arpPreemptCap, "preempt_vul", arpPreemptVul)

	// Build the QoS AddOrModify list from the flows this modification actually concerns.
	//
	// It used to carry exactly one item, whose QFI came from scanning for the session's *default*
	// flow indication. So a modification that added or changed dedicated flows asked the radio
	// about none of them: the UE was told about every flow over NAS while the radio was told about
	// one, which is the divergence the realignment procedure exists to repair after the fact —
	// manufactured here, in the request. Observed on a cluster: NAS rules built for QFI 2 and
	// QFI 3, gNB asked about QFI 2 alone.
	//
	// The establishment path in this file has always built its list by iterating the policy delta.
	// This does the same, over both the added and the modified flows, since a modification may do
	// either. The single default flow remains the fallback for an update that names no flows at
	// all — a session-level change — which is the only case the old behaviour was right for.
	//
	// A flow whose identifier does not parse is dropped rather than narrowed:
	// GetQosFlowIdFromQosId returns 0 for an identifier it cannot read, and TS 23.501 table
	// 5.7.1.1 gives the assignable range as 1 to 63. Sending 0 would put a malformed item in the request. Dropping every named flow is not a
	// quiet fallback to the default flow, though - that would re-create the very divergence this
	// block exists to prevent - so it fails the build instead.
	var modifyFlows []ngapType.QosFlowAddOrModifyRequestItem
	namedFlows := 0
	if len(ctx.SmPolicyUpdates) > 0 && ctx.SmPolicyUpdates[0].QosFlowUpdate != nil {
		flowUpdate := ctx.SmPolicyUpdates[0].QosFlowUpdate
		for _, group := range []map[string]*models.QosData{flowUpdate.GetAdded(), flowUpdate.GetModified()} {
			for _, qosFlow := range group {
				if qosFlow == nil {
					continue
				}
				namedFlows++

				flowID, err := qos.ParseQosFlowId(qosFlow.GetQosId())
				if err != nil {
					// Parsed at full width rather than range-checked after narrowing: an
					// identifier of 257 narrows to 1, which passes any check made afterwards and
					// would modify whatever flow 1 is on this session.
					ctx.SubPduSessLog.Errorw("Skipping QoS flow", "qos_id", qosFlow.GetQosId(), "error", err)

					continue
				}
				modifyFlows = append(modifyFlows, ngapType.QosFlowAddOrModifyRequestItem{
					QosFlowIdentifier: ngapType.QosFlowIdentifier{
						Value: int64(flowID),
					},
					QosFlowLevelQosParameters: &ngapType.QosFlowLevelQosParameters{
						QosCharacteristics: ngapType.QosCharacteristics{
							Present: ngapType.QosCharacteristicsPresentNonDynamic5QI,
							NonDynamic5QI: &ngapType.NonDynamic5QIDescriptor{
								FiveQI: ngapType.FiveQI{Value: int64(qosFlow.GetVar5qi())},
							},
						},
						AllocationAndRetentionPriority: buildAllocationAndRetentionPriority(qosFlow, sessRule),
						GBRQosInformation:              buildGBRQosInformation(qosFlow),
					},
				})
			}
		}
	}

	// A modification that names only deletions is a different case from one that names nothing.
	//
	// After a partial rejection the SMF withdraws the flows the radio refused. Those were never
	// built at the radio, so there is nothing there to change: the UE needs the NAS withdrawal and
	// the user plane needs its rules removed, but the radio does not. Falling through to the
	// default flow below would spend a radio reconfiguration per partial rejection re-asserting a
	// flow nobody asked about — on a constrained air interface, the same cost the pacing elsewhere
	// in this work exists to avoid.
	//
	// The transfer is still built and sent: its other IEs carry the session-level changes, and
	// every IE in it is optional, so omitting this one is well formed. A release list would be the
	// fuller answer and the builder cannot express one yet; that is recorded as a limitation, and
	// it does not bite here because the refused flows were never established.
	if namedFlows > 0 && len(modifyFlows) == 0 {
		ctx.SubPduSessLog.Errorw("Modification names QoS flow(s), none with a usable identifier", "named_flows", namedFlows)
		return nil, fmt.Errorf("no usable QoS flow identifier among %d named flow(s)", namedFlows)
	}

	deleteOnly := len(modifyFlows) == 0 && policyUpdateDeletesFlows(ctx)

	if len(modifyFlows) == 0 && !deleteOnly {
		ctx.SubPduSessLog.Infow("Modification names no QoS flows; asking the radio about the default flow", "qfi", qfi)
		modifyFlows = []ngapType.QosFlowAddOrModifyRequestItem{{
			QosFlowIdentifier: ngapType.QosFlowIdentifier{Value: int64(qfi)},
			QosFlowLevelQosParameters: &ngapType.QosFlowLevelQosParameters{
				QosCharacteristics: ngapType.QosCharacteristics{
					Present: ngapType.QosCharacteristicsPresentNonDynamic5QI,
					NonDynamic5QI: &ngapType.NonDynamic5QIDescriptor{
						FiveQI: ngapType.FiveQI{Value: int64(qi)},
					},
				},
				AllocationAndRetentionPriority: ngapType.AllocationAndRetentionPriority{
					PriorityLevelARP:        ngapType.PriorityLevelARP{Value: int64(priority)},
					PreEmptionCapability:    ngapType.PreEmptionCapability{Value: arpPreemptCap},
					PreEmptionVulnerability: ngapType.PreEmptionVulnerability{Value: arpPreemptVul},
				},
			},
		}}
	}

	if deleteOnly {
		ctx.SubPduSessLog.Infow("Modification carries only deletions; the radio is asked to add or modify nothing")
	} else {
		ctx.SubPduSessLog.Infow("Asking the radio to add or modify QoS flow(s)", "modify_flows_count", len(modifyFlows))
		ie = buildQosFlowAddOrModifyIE(modifyFlows)
		resourceModifyRequestTransfer.ProtocolIEs.List = append(resourceModifyRequestTransfer.ProtocolIEs.List, ie)
	}

	// Whatever else the transfer carries, the flows an ordinary deletion withdraws are named for
	// release. Without it the radio keeps a bearer for a flow the SMF and the UE have both
	// dropped, and nothing says so: the uplink still has somewhere to arrive.
	//
	// Every deletion this SMF can produce today is an ordinary one, so every deletion is released.
	// There is one shape that must not be -- a modification correcting a partial rejection, whose
	// deletions are the flows the radio itself refused and therefore never established -- but
	// nothing here builds one yet, and the exclusion belongs with the change that does rather than
	// as an unreachable branch written in advance of it.
	//
	// The default-flow case is untouched. It is handled by the release-only path above, which this
	// does not reach.
	if released := releasedQosFlowItems(ctx); len(released) > 0 {
		ctx.SubPduSessLog.Infow("Asking the radio to release QoS flow(s)", "released_count", len(released))
		resourceModifyRequestTransfer.ProtocolIEs.List = append(resourceModifyRequestTransfer.ProtocolIEs.List,
			buildQosFlowToReleaseIE(released))
	}

	// ----------------------------------------------------
	// Step 6: Encode NGAP message
	// ----------------------------------------------------
	ctx.SubPduSessLog.Infow("Encoding PDUSessionResourceModifyRequestTransfer structure")
	if buf, err := aper.MarshalWithParams(resourceModifyRequestTransfer, "valueExt"); err != nil {
		ctx.SubPduSessLog.Errorw("Failed to encode PDUSessionResourceModifyRequestTransfer", "pdu_session_resource_modify_request_transfer", err)
		return nil, fmt.Errorf("encode resourceModifyRequestTransfer failed: %w", err)
	} else {
		ctx.SubPduSessLog.Infow("Successfully built and encoded PDUSessionResourceModifyRequestTransfer")
		return buf, nil
	}
}

// This function is needed because QoS parameters in 3GPP specifications (e.g., GBR, MBR)
// are often provisioned or configured as strings with units (kbps/mbps),
// but internally the SMF/UPF and PFCP signaling require numeric values in bps.
//
// Supported units:
//   - "bps"  → bits per second (multiplied by 1)
//   - "kbps" → kilobits per second (multiplied by 1,000)
//   - "mbps" → megabits per second (multiplied by 1,000,000)
//   - "gbps" → gigabits per second (multiplied by 1,000,000,000)
//   - "tbps" → terabits per second (multiplied by 1,000,000,000,000)
func StringToBitRate(s string) (uint64, error) {
	s = strings.ToLower(strings.TrimSpace(s))

	mult := float64(0)
	switch {
	case strings.HasSuffix(s, "tbps"):
		mult = 1e12
		s = strings.TrimSuffix(s, "tbps")
	case strings.HasSuffix(s, "gbps"):
		mult = 1e9
		s = strings.TrimSuffix(s, "gbps")
	case strings.HasSuffix(s, "mbps"):
		mult = 1e6
		s = strings.TrimSuffix(s, "mbps")
	case strings.HasSuffix(s, "kbps"):
		mult = 1e3
		s = strings.TrimSuffix(s, "kbps")
	case strings.HasSuffix(s, "bps"):
		mult = 1
		s = strings.TrimSuffix(s, "bps")
	default:
		return 0, fmt.Errorf("unsupported bitrate format: %q", s)
	}

	val, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil {
		return 0, err
	}
	if val < 0 {
		return 0, fmt.Errorf("negative bitrate: %q", strings.TrimSpace(s))
	}
	return uint64(val*mult + 0.5), nil
}

func BuildPDUSessionResourceReleaseCommandTransfer(ctx *SMContext) (buf []byte, err error) {
	resourceReleaseCommandTransfer := ngapType.PDUSessionResourceReleaseCommandTransfer{
		Cause: ngapType.Cause{
			Present: ngapType.CausePresentNas,
			Nas: &ngapType.CauseNas{
				Value: ngapType.CauseNasPresentNormalRelease,
			},
		},
	}
	buf, err = aper.MarshalWithParams(resourceReleaseCommandTransfer, "valueExt")
	if err != nil {
		return nil, err
	}
	return
}

// TS 38.413 9.3.4.9
func BuildPathSwitchRequestAcknowledgeTransfer(ctx *SMContext) ([]byte, error) {
	ANUPF := ctx.Tunnel.DataPathPool.GetDefaultPath().FirstDPNode
	UpNode := ANUPF.UPF
	teidOct := make([]byte, 4)
	binary.BigEndian.PutUint32(teidOct, ANUPF.UpLinkTunnel.TEID)

	pathSwitchRequestAcknowledgeTransfer := ngapType.PathSwitchRequestAcknowledgeTransfer{}

	// UL NG-U UP TNL Information(optional) TS 38.413 9.3.2.2
	pathSwitchRequestAcknowledgeTransfer.
		ULNGUUPTNLInformation = new(ngapType.UPTransportLayerInformation)

	ULNGUUPTNLInformation := pathSwitchRequestAcknowledgeTransfer.ULNGUUPTNLInformation
	ULNGUUPTNLInformation.Present = ngapType.UPTransportLayerInformationPresentGTPTunnel
	ULNGUUPTNLInformation.GTPTunnel = new(ngapType.GTPTunnel)

	UpNode.UpfLock.RLock()
	if len(UpNode.N3Interfaces) == 0 {
		UpNode.UpfLock.RUnlock()
		return nil, fmt.Errorf("no N3Interfaces available in UPF node")
	}
	n3IP, err := UpNode.N3Interfaces[0].IP(ctx.SelectedPDUSessionType)
	UpNode.UpfLock.RUnlock()
	if err != nil {
		return nil, err
	}
	gtpTunnel := ULNGUUPTNLInformation.GTPTunnel
	gtpTunnel.GTPTEID.Value = teidOct
	gtpTunnel.TransportLayerAddress.Value = aper.BitString{
		Bytes:     n3IP,
		BitLength: uint64(len(n3IP) * 8),
	}

	// Security Indication(optional) TS 38.413 9.3.1.27
	pathSwitchRequestAcknowledgeTransfer.SecurityIndication = new(ngapType.SecurityIndication)
	securityIndication := pathSwitchRequestAcknowledgeTransfer.SecurityIndication
	// TODO: use real value
	securityIndication.IntegrityProtectionIndication.Value = ngapType.IntegrityProtectionIndicationPresentNotNeeded
	// TODO: use real value
	securityIndication.ConfidentialityProtectionIndication.Value = ngapType.ConfidentialityProtectionIndicationPresentNotNeeded

	integrityProtectionInd := securityIndication.IntegrityProtectionIndication.Value
	if integrityProtectionInd == ngapType.IntegrityProtectionIndicationPresentRequired ||
		integrityProtectionInd == ngapType.IntegrityProtectionIndicationPresentPreferred {
		securityIndication.MaximumIntegrityProtectedDataRateUL = new(ngapType.MaximumIntegrityProtectedDataRate)
		// TODO: use real value
		securityIndication.MaximumIntegrityProtectedDataRateUL.Value = ngapType.MaximumIntegrityProtectedDataRatePresentBitrate64kbs
	}

	if buf, err := aper.MarshalWithParams(pathSwitchRequestAcknowledgeTransfer, "valueExt"); err != nil {
		return nil, err
	} else {
		return buf, nil
	}
}

func BuildHandoverCommandTransfer(ctx *SMContext) ([]byte, error) {
	ANUPF := ctx.Tunnel.DataPathPool.GetDefaultPath().FirstDPNode
	UpNode := ANUPF.UPF
	teidOct := make([]byte, 4)
	binary.BigEndian.PutUint32(teidOct, ANUPF.UpLinkTunnel.TEID)
	handoverCommandTransfer := ngapType.HandoverCommandTransfer{}

	handoverCommandTransfer.DLForwardingUPTNLInformation = new(ngapType.UPTransportLayerInformation)
	handoverCommandTransfer.DLForwardingUPTNLInformation.Present = ngapType.UPTransportLayerInformationPresentGTPTunnel
	handoverCommandTransfer.DLForwardingUPTNLInformation.GTPTunnel = new(ngapType.GTPTunnel)

	UpNode.UpfLock.RLock()
	if len(UpNode.N3Interfaces) == 0 {
		UpNode.UpfLock.RUnlock()
		return nil, fmt.Errorf("no N3Interfaces available in UPF node")
	}
	n3IP, err := UpNode.N3Interfaces[0].IP(ctx.SelectedPDUSessionType)
	UpNode.UpfLock.RUnlock()
	if err != nil {
		return nil, err
	}
	gtpTunnel := handoverCommandTransfer.DLForwardingUPTNLInformation.GTPTunnel
	gtpTunnel.GTPTEID.Value = teidOct
	gtpTunnel.TransportLayerAddress.Value = aper.BitString{
		Bytes:     n3IP,
		BitLength: uint64(len(n3IP) * 8),
	}

	buf, err1 := aper.MarshalWithParams(handoverCommandTransfer, "valueExt")
	if err1 != nil {
		return nil, err1
	}
	return buf, nil
}

// buildQosFlowAddOrModifyIE wraps the flows the radio is being asked to add or modify.
func buildQosFlowAddOrModifyIE(flows []ngapType.QosFlowAddOrModifyRequestItem) ngapType.PDUSessionResourceModifyRequestTransferIEs {
	return ngapType.PDUSessionResourceModifyRequestTransferIEs{
		Id:          ngapType.ProtocolIEID{Value: ngapType.ProtocolIEIDQosFlowAddOrModifyRequestList},
		Criticality: ngapType.Criticality{Value: ngapType.CriticalityPresentReject},
		Value: ngapType.PDUSessionResourceModifyRequestTransferIEsValue{
			Present: ngapType.PDUSessionResourceModifyRequestTransferIEsPresentQosFlowAddOrModifyRequestList,
			QosFlowAddOrModifyRequestList: &ngapType.QosFlowAddOrModifyRequestList{
				List: flows,
			},
		},
	}
}

// releasedQosFlowItems names the QoS flows the pending update withdraws, for the radio to release.
//
// The cause is a NAS normal release, matching the release-only path above: the flow is going away
// because the policy no longer has it, not because anything failed.
func releasedQosFlowItems(ctx *SMContext) []ngapType.QosFlowWithCauseItem {
	if len(ctx.SmPolicyUpdates) == 0 {
		return nil
	}
	update := ctx.SmPolicyUpdates[0]
	if update == nil {
		return nil
	}

	var items []ngapType.QosFlowWithCauseItem

	release := func(name, identifier string) {
		qfi, err := qos.ParseQosFlowId(identifier)
		if err != nil {
			ctx.SubPduSessLog.Warnw("Deleted QoS data carries no usable flow identifier; the radio is not asked to release it", "name", name, "error", err)

			return
		}

		items = append(items, ngapType.QosFlowWithCauseItem{
			QosFlowIdentifier: ngapType.QosFlowIdentifier{Value: int64(qfi)},
			Cause: ngapType.Cause{
				Present: ngapType.CausePresentNas,
				Nas:     &ngapType.CauseNas{Value: ngapType.CauseNasPresentNormalRelease},
			},
		})
	}

	if update.QosFlowUpdate == nil {
		// The NAS descriptions fall back to the PCC rule deletions when a decision carries no
		// QoS-flow update at all, taking each rule id for the flow it names. This side falls back
		// with them: told to drop the flow and not told to release the bearer, the UE and the
		// radio disagree exactly as they did before this list existed. Whether a PCC rule id is a
		// flow identifier in the first place is a question that predates both halves; what
		// matters here is that they answer it the same way.
		for pccRuleID := range update.PccRuleUpdate.GetDelPccRuleUpdate() {
			release(pccRuleID, pccRuleID)
		}

		sort.Slice(items, func(i, j int) bool {
			return items[i].QosFlowIdentifier.Value < items[j].QosFlowIdentifier.Value
		})

		return items
	}

	for qosID := range update.QosFlowUpdate.GetDeleted() {
		// The committed entry, not the map key. A deletion arrives as an empty QosData, so the
		// entry itself no longer carries its identifier -- but the session's committed state still
		// does, under the same name, and that is where the flow being withdrawn is described.
		//
		// The key is not that identifier. TS 29.512 keys qosDecs by the QoS data id, and a
		// conformant decision agrees with itself, but this core's own policy names them things
		// like "QosData2" for a flow whose QosId is "2" -- so reading the key skipped every
		// ordinary deletion and left the bearer up at the radio. The key is the fallback, for a
		// decision that deletes something this session never committed.
		//
		// What the fallback risks, said plainly: a key that parses but names nothing this session
		// holds asks the radio to release whatever flow that number is on, which for a decision
		// mixing the two conventions would be a live bearer the policy never withdrew. It is kept
		// because the conformant case is exactly the one it serves, and because names of this
		// core's own shape do not parse at all -- they reach the warning below, not a wrong flow.
		//
		// Parsed at full width either way: GetQosFlowIdFromQosId narrows to uint8 before anything
		// can range-check it, so a QoS id of 257 arrives as 1 and the radio is asked to release
		// whatever flow 1 is on this session.
		identifier := qosID
		if committed, held := ctx.SmPolicyData.SmCtxtQosData.QosData[qosID]; held && committed.GetQosId() != "" {
			identifier = committed.GetQosId()
		}

		release(qosID, identifier)
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].QosFlowIdentifier.Value < items[j].QosFlowIdentifier.Value
	})
	return items
}

// buildQosFlowToReleaseIE wraps the released flows in the IE that carries them.
func buildQosFlowToReleaseIE(items []ngapType.QosFlowWithCauseItem) ngapType.PDUSessionResourceModifyRequestTransferIEs {
	return ngapType.PDUSessionResourceModifyRequestTransferIEs{
		Id:          ngapType.ProtocolIEID{Value: ngapType.ProtocolIEIDQosFlowToReleaseList},
		Criticality: ngapType.Criticality{Value: ngapType.CriticalityPresentReject},
		Value: ngapType.PDUSessionResourceModifyRequestTransferIEsValue{
			Present:              ngapType.PDUSessionResourceModifyRequestTransferIEsPresentQosFlowToReleaseList,
			QosFlowToReleaseList: &ngapType.QosFlowListWithCause{List: items},
		},
	}
}

// policyUpdateDeletesFlows reports whether the pending update withdraws QoS flows. It is what
// separates a corrective modification, which names only deletions, from one that names nothing at
// all — the two need opposite things from the radio.
func policyUpdateDeletesFlows(ctx *SMContext) bool {
	if len(ctx.SmPolicyUpdates) == 0 {
		return false
	}
	update := ctx.SmPolicyUpdates[0]
	if update == nil {
		return false
	}

	if update.QosFlowUpdate == nil {
		return len(update.PccRuleUpdate.GetDelPccRuleUpdate()) > 0
	}

	return len(update.QosFlowUpdate.GetDeleted()) > 0
}
