// SPDX-FileCopyrightText: 2022-present Intel Corporation
// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package handler

import (
	"context"
	"fmt"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"net"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	mi "github.com/TOSSI-Foundation/Tossi-libs/util/metricinfo"
	"github.com/TOSSI-Foundation/tossi-smf/consumer"
	smf_context "github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/factory"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
	"github.com/TOSSI-Foundation/tossi-smf/metrics"
	"github.com/TOSSI-Foundation/tossi-smf/pfcp/ies"
	pfcp_message "github.com/TOSSI-Foundation/tossi-smf/pfcp/message"
	"github.com/TOSSI-Foundation/tossi-smf/pfcp/udp"
	"github.com/TOSSI-Foundation/tossi-smf/producer"
	"github.com/TOSSI-Foundation/tossi-smf/util"
	"github.com/wmnsk/go-pfcp/ie"
	"github.com/wmnsk/go-pfcp/message"
)

func FindUEIPAddress(createdPDRIEs []*ie.IE) net.IP {
	for _, createdPDRIE := range createdPDRIEs {
		ueIPAddress, err := createdPDRIE.UEIPAddress()
		if err == nil {
			return ueIPAddress.IPv4Address
		}
	}
	return nil
}

func FindFTEID(createdPDRIEs []*ie.IE) (*ie.FTEIDFields, error) {
	for _, createdPDRIE := range createdPDRIEs {
		teid, err := createdPDRIE.FTEID()
		if err == nil {
			return teid, nil
		}
	}
	return nil, fmt.Errorf("FTEID not found in CreatedPDR")
}

func HandlePfcpHeartbeatRequest(msg *udp.Message) {
	_, ok := msg.PfcpMessage.(*message.HeartbeatRequest)
	if !ok {
		logger.PfcpLog.Errorw("Invalid message type for heartbeat request")
		return
	}
	logger.PfcpLog.Infow("PFCP heartbeat request from the UPF")
	err := pfcp_message.SendHeartbeatResponse(msg.RemoteAddr, msg.PfcpMessage.Sequence())
	if err != nil {
		logger.PfcpLog.Errorw("Failed to send PFCP Heartbeat Response", "error", err)
	}
}

func HandlePfcpHeartbeatResponse(msg *udp.Message) {
	rsp, ok := msg.PfcpMessage.(*message.HeartbeatResponse)
	if !ok {
		logger.PfcpLog.Errorw("Invalid message type for heartbeat response")
		return
	}
	logger.PfcpLog.Infow("PFCP heartbeat answered by the UPF")

	// Get NodeId from Seq:NodeId Map
	seq := rsp.Sequence()
	nodeID := pfcp_message.FetchPfcpTxn(seq)

	if nodeID == nil {
		logger.PfcpLog.Errorw("No pending pfcp heartbeat response for sequence no", "seq", tossilog.Text(seq))
		metrics.IncrementN4MsgStats(smf_context.SMF_Self().NfInstanceID, rsp.MessageTypeName(), "In", "Failure", "invalid_seqno")
		return
	}

	logger.PfcpLog.Debugw("Handle pfcp heartbeat response seq]", "seq", seq, "node_id", tossilog.Lazy(nodeID), "node_id_2", nodeID.ResolveNodeIdToIp().String())

	upf := smf_context.RetrieveUPFNodeByNodeID(*nodeID)
	if upf == nil {
		logger.PfcpLog.Errorw("Can not find UPF", "upf", nodeID.ResolveNodeIdToIp().String())
		metrics.IncrementN4MsgStats(smf_context.SMF_Self().NfInstanceID, rsp.MessageTypeName(), "In", "Failure", "unknown_upf")
		return
	}
	upf.UpfLock.Lock()
	defer upf.UpfLock.Unlock()

	rspRecoveryTimeStamp, err := rsp.RecoveryTimeStamp.RecoveryTimeStamp()
	if err != nil {
		logger.PfcpLog.Errorw("Failed to parse RecoveryTimeStamp", "recovery_time_stamp", err)
		return
	}

	if upf.RecoveryTimeStamp.RecoveryTimeStamp.IsZero() {
		upf.RecoveryTimeStamp = smf_context.RecoveryTimeStamp{
			RecoveryTimeStamp: rspRecoveryTimeStamp,
		}
	} else if upf.HasRestarted(rspRecoveryTimeStamp) {
		// change UPF state to not associated so that
		// PFCP Association can be initiated again
		upf.UPFStatus = smf_context.NotAssociated
		logger.PfcpLog.Warnw("UPF restarted: its PFCP recovery timestamp changed (heartbeat)", "upf", upf.NodeID, "previous", upf.RecoveryTimeStamp, "new", *rsp.RecoveryTimeStamp)

		if smf_context.OnRestart != nil {
			smf_context.OnRestart(upf.NodeID, rspRecoveryTimeStamp)
		}

		metrics.IncrementN4MsgStats(smf_context.SMF_Self().NfInstanceID, rsp.MessageTypeName(), "In", "Failure", "RecoveryTimeStamp_mismatch")
	}

	if *factory.SmfConfig.Configuration.KafkaInfo.EnableKafka {
		// Send Metric event
		upfStatus := mi.MetricEvent{
			EventType: mi.CNfStatusEvt,
			NfStatusData: mi.CNfStatus{
				NfType:   mi.NfTypeUPF,
				NfStatus: mi.NfStatusConnected, NfName: string(upf.NodeID.NodeIdValue),
			},
		}
		err := metrics.StatWriter.PublishNfStatusEvent(upfStatus)
		if err != nil {
			logger.PfcpLog.Errorw("Failed to publish NfStatusEvent", "nf_status_event", err)
		}
	}

	upf.NHeartBeat = 0 // reset Heartbeat attempt to 0
}

func SetUpfInactive(nodeID smf_context.NodeID, msgTypeName string) {
	upf := smf_context.RetrieveUPFNodeByNodeID(nodeID)
	if upf == nil {
		logger.PfcpLog.Errorw("Can not find UPF", "upf", nodeID.ResolveNodeIdToIp().String())
		metrics.IncrementN4MsgStats(smf_context.SMF_Self().NfInstanceID, msgTypeName, "In", "Failure", "unknown_upf")
		return
	}

	upf.UpfLock.Lock()
	defer upf.UpfLock.Unlock()
	upf.UPFStatus = smf_context.NotAssociated
	upf.NHeartBeat = 0 // reset Heartbeat attempt to 0
}

func HandlePfcpPfdManagementRequest(msg *udp.Message) {
	logger.PfcpLog.Warnw("PFCP PFD Management Request handling is not implemented")
}

func HandlePfcpPfdManagementResponse(msg *udp.Message) {
	logger.PfcpLog.Warnw("PFCP PFD Management Response handling is not implemented")
}

func HandlePfcpAssociationSetupRequest(msg *udp.Message) {
	req, ok := msg.PfcpMessage.(*message.AssociationSetupRequest)
	if !ok {
		logger.PfcpLog.Errorw("Invalid message type for association setup request")
		return
	}
	logger.PfcpLog.Infow("PFCP association setup request from the UPF")

	nodeIDIE := req.NodeID
	if nodeIDIE == nil {
		logger.PfcpLog.Errorw("Pfcp association needs NodeID")
		return
	}

	nodeIDStr, err := req.NodeID.NodeID()
	if err != nil {
		logger.PfcpLog.Errorw("Failed to parse NodeID IE", "ie", err)
		return
	}

	logger.PfcpLog.Infow("PFCP association setup request from the UPF", "upf", nodeIDStr)

	nodeID := smf_context.NewNodeID(nodeIDStr)

	recoveryTimestamp, err := req.RecoveryTimeStamp.RecoveryTimeStamp()
	if err != nil {
		logger.PfcpLog.Errorw("Failed to parse RecoveryTimeStamp", "recovery_time_stamp", err)
		return
	}

	upf := smf_context.RetrieveUPFNodeByNodeID(*nodeID)
	if upf == nil {
		logger.PfcpLog.Errorw("Can not find UPF", "upf", nodeIDStr)
		return
	}

	upf.UpfLock.Lock()
	defer upf.UpfLock.Unlock()

	// A UPF that restarted announces itself with this message, carrying a recovery timestamp
	// it did not have before. That is the path a crash takes, because the node is back before
	// its absence has been noticed. Compare before the overwrite below: afterwards the
	// evidence of the restart is gone, and what replaces it is the state that hides it — a
	// current timestamp, a healthy-looking association, and sessions reported as active that
	// the UPF knows nothing about.
	if upf.HasRestarted(recoveryTimestamp) {
		logger.PfcpLog.Warnw("UPF restarted: its PFCP recovery timestamp changed (association setup request)", "upf", upf.NodeID, "previous", upf.RecoveryTimeStamp.RecoveryTimeStamp, "new", recoveryTimestamp)
		if smf_context.OnRestart != nil {
			smf_context.OnRestart(upf.NodeID, recoveryTimestamp)
		}
	}

	upf.RecoveryTimeStamp = smf_context.RecoveryTimeStamp{
		RecoveryTimeStamp: recoveryTimestamp,
	}
	upf.NHeartBeat = 0 // reset Heartbeat attempt to 0

	// Response with PFCP Association Setup Response
	err = pfcp_message.SendPfcpAssociationSetupResponse(*nodeID, ie.CauseRequestAccepted, upf.Port)
	if err != nil {
		logger.PfcpLog.Errorw("Failed to send PFCP Association Setup Response", "error", err)
	}
}

func HandlePfcpAssociationSetupResponse(msg *udp.Message) {
	rsp, ok := msg.PfcpMessage.(*message.AssociationSetupResponse)
	if !ok {
		logger.PfcpLog.Errorw("Invalid message type for association setup response")
		return
	}
	logger.PfcpLog.Infow("PFCP association setup answered by the UPF")

	nodeIDIE := rsp.NodeID
	logger.PfcpLog.Debugw("Handle PFCP Association Setup Response", "node_id", tossilog.Lazy(nodeIDIE))

	if nodeIDIE == nil {
		logger.PfcpLog.Errorw("Pfcp association setup response has no NodeID")
		return
	}

	nodeIDStr, err := rsp.NodeID.NodeID()
	if err != nil {
		logger.PfcpLog.Errorw("Failed to parse NodeID IE", "ie", err)
		return
	}

	causeValue, err := rsp.Cause.Cause()
	if err != nil {
		logger.PfcpLog.Errorw("Failed to parse Cause IE", "ie", err)
		return
	}
	logger.PfcpLog.Debugw("Handle PFCP Association Setup Response", "cause_value", tossilog.Lazy(causeValue))
	if causeValue == ie.CauseRequestAccepted {
		// Get NodeId from Seq:NodeId Map
		seq := rsp.Sequence()
		nodeID := pfcp_message.FetchPfcpTxn(seq)

		if nodeID == nil {
			logger.PfcpLog.Errorw("No pending pfcp Assoc req for sequence no", "seq", tossilog.Text(seq))
			metrics.IncrementN4MsgStats(smf_context.SMF_Self().NfInstanceID, rsp.MessageTypeName(), "In", "Failure", "invalid_seqno")
			return
		}

		upf := smf_context.RetrieveUPFNodeByNodeID(*nodeID)
		logger.PfcpLog.Debugw("Handle PFCP Association Setup Response", "upf", tossilog.Lazy(upf))
		if upf == nil {
			logger.PfcpLog.Errorw("Cannot find UPF", "upf", nodeID.ResolveNodeIdToIp().String())
			return
		}

		upf.UpfLock.Lock()
		defer upf.UpfLock.Unlock()

		upf.UPFStatus = smf_context.AssociatedSetUpSuccess
		logger.PfcpLog.Infow("UPF state changed", "state", upf.UPFStatus, "upf", nodeIDStr)

		recoveryTimestamp, err := rsp.RecoveryTimeStamp.RecoveryTimeStamp()
		if err != nil {
			logger.PfcpLog.Errorw("Failed to parse RecoveryTimeStamp", "recovery_time_stamp", err)
			return
		}
		// The other half of re-association: ProbeInactiveUpfs initiated this one for a UPF it
		// had marked NotAssociated, and the response is where a restart becomes visible on
		// that path. Compared before the overwrite, for the reason given in the request
		// handler above.
		if upf.HasRestarted(recoveryTimestamp) {
			logger.PfcpLog.Warnw("UPF restarted: its PFCP recovery timestamp changed (association setup response)", "upf", upf.NodeID, "previous", upf.RecoveryTimeStamp.RecoveryTimeStamp, "new", recoveryTimestamp)
			if smf_context.OnRestart != nil {
				smf_context.OnRestart(upf.NodeID, recoveryTimestamp)
			}
		}

		upf.RecoveryTimeStamp = smf_context.RecoveryTimeStamp{
			RecoveryTimeStamp: recoveryTimestamp,
		}
		upf.NHeartBeat = 0

		if *factory.SmfConfig.Configuration.KafkaInfo.EnableKafka {
			upfStatus := mi.MetricEvent{
				EventType: mi.CNfStatusEvt,
				NfStatusData: mi.CNfStatus{
					NfType:   mi.NfTypeUPF,
					NfStatus: mi.NfStatusConnected,
					NfName:   string(upf.NodeID.NodeIdValue),
				},
			}
			err := metrics.StatWriter.PublishNfStatusEvent(upfStatus)
			if err != nil {
				logger.PfcpLog.Errorw("Failed to publish NfStatusEvent", "nf_status_event", err)
			}
		}

		if rsp.UPFunctionFeatures != nil {
			UPFunctionFeatures, err := ies.UnmarshalUserPlaneFunctionFeatures(rsp.UPFunctionFeatures.Payload)
			if err != nil {
				logger.PfcpLog.Warnw("The UPF did not send its function features", "error", err)
				return
			}
			logger.PfcpLog.Debugw("Handle PFCP Association Setup success Response, received UPFunctionFeatures", "up_function_features", tossilog.Lazy(UPFunctionFeatures))
			upf.UPFunctionFeatures = UPFunctionFeatures
		}
	}
}

func HandlePfcpAssociationUpdateRequest(msg *udp.Message) {
	logger.PfcpLog.Warnw("PFCP Association Update Request handling is not implemented")
}

func HandlePfcpAssociationUpdateResponse(msg *udp.Message) {
	logger.PfcpLog.Warnw("PFCP Association Update Response handling is not implemented")
}

func HandlePfcpAssociationReleaseRequest(msg *udp.Message) {
	pfcpMsg, ok := msg.PfcpMessage.(*message.AssociationReleaseRequest)
	if !ok {
		logger.PfcpLog.Errorw("Invalid message type for association release request")
		return
	}
	logger.PfcpLog.Infow("PFCP association release requested by the UPF")

	nodeIDIE := pfcpMsg.NodeID
	if nodeIDIE == nil {
		logger.PfcpLog.Errorw("Pfcp association release needs NodeID")
		return
	}

	nodeIDStr, err := pfcpMsg.NodeID.NodeID()
	if err != nil {
		logger.PfcpLog.Errorw("Failed to parse NodeID IE", "ie", err)
		return
	}

	nodeID := smf_context.NewNodeID(nodeIDStr)

	upf := smf_context.RetrieveUPFNodeByNodeID(*nodeID)
	if upf == nil {
		logger.PfcpLog.Errorw("Can not find UPF", "upf", nodeIDStr)
		return
	}
	smf_context.RemoveUPFNodeByNodeID(*nodeID)
	err = pfcp_message.SendPfcpAssociationReleaseResponse(*nodeID, ie.CauseRequestAccepted, upf.Port)
	if err != nil {
		logger.PfcpLog.Errorw("Failed to send PFCP Association Release Response", "error", err)
	}
}

func HandlePfcpAssociationReleaseResponse(msg *udp.Message) {
	pfcpMsg, ok := msg.PfcpMessage.(*message.AssociationReleaseResponse)
	if !ok {
		logger.PfcpLog.Errorw("Invalid message type for association release response")
		return
	}
	logger.PfcpLog.Infow("PFCP association release answered by the UPF")
	if pfcpMsg.Cause == nil {
		logger.PfcpLog.Errorw("Pfcp association release response needs Cause")
		return
	}
	causeValue, err := pfcpMsg.Cause.Cause()
	if err != nil {
		logger.PfcpLog.Errorw("Failed to parse Cause IE", "ie", err)
		return
	}
	if causeValue == ie.CauseRequestAccepted {
		nodeIDIE := pfcpMsg.NodeID
		if nodeIDIE == nil {
			logger.PfcpLog.Errorw("Pfcp association release needs NodeID")
			return
		}
		nodeIDStr, err := pfcpMsg.NodeID.NodeID()
		if err != nil {
			logger.PfcpLog.Errorw("Failed to parse NodeID IE", "ie", err)
			return
		}
		nodeID := smf_context.NewNodeID(nodeIDStr)
		smf_context.RemoveUPFNodeByNodeID(*nodeID)
	}
}

func HandlePfcpVersionNotSupportedResponse(msg *udp.Message) {
	logger.PfcpLog.Warnw("PFCP Version Not Support Response handling is not implemented")
}

func HandlePfcpNodeReportRequest(msg *udp.Message) {
	logger.PfcpLog.Warnw("PFCP Node Report Request handling is not implemented")
}

func HandlePfcpNodeReportResponse(msg *udp.Message) {
	logger.PfcpLog.Warnw("PFCP Node Report Response handling is not implemented")
}

func HandlePfcpSessionSetDeletionRequest(msg *udp.Message) {
	logger.PfcpLog.Warnw("PFCP Session Set Deletion Request handling is not implemented")
}

func HandlePfcpSessionSetDeletionResponse(msg *udp.Message) {
	logger.PfcpLog.Warnw("PFCP Session Set Deletion Response handling is not implemented")
}

func HandlePfcpSessionEstablishmentResponse(msg *udp.Message) {
	rsp, ok := msg.PfcpMessage.(*message.SessionEstablishmentResponse)
	if !ok {
		logger.PfcpLog.Errorw("Invalid message type for session establishment response")
		return
	}
	logger.PfcpLog.Infow("PFCP session establishment answered by the UPF")
	SEID := rsp.SEID()
	if SEID == 0 {
		if eventData, ok := msg.EventData.(udp.PfcpEventData); !ok {
			logger.PfcpLog.Warnw("PFCP session establishment response discarded: invalid event data")
			return
		} else {
			SEID = eventData.LSEID
		}
	}
	smContext := smf_context.GetSMContextBySEID(SEID)
	if smContext == nil {
		logger.PfcpLog.Errorw("Failed to find SMContext", "seid", SEID)
		return
	}
	smContext.SMLock.Lock()
	defer smContext.SMLock.Unlock()

	// If Tunnel is nil (e.g. a stale Establishment Response arrives after
	// releaseTunnel nilled it), discard the response. Consume any pending
	// txn entry on this path too so it can't be leaked if reached without
	// having been deleted by the original response processing.
	if smContext.Tunnel == nil {
		pfcp_message.FetchPfcpTxn(rsp.Sequence())
		smContext.SubPfcpLog.Errorw("HandlePfcpSessionEstablishmentResponse: Tunnel is nil, ignoring response")
		return
	}

	// Get NodeId from Seq:NodeId Map
	seq := rsp.Sequence()
	nodeID := pfcp_message.FetchPfcpTxn(seq)
	if nodeID == nil {
		logger.PfcpLog.Errorw("No pending pfcp response for sequence no", "seq", tossilog.Text(seq))
		return
	}

	if rsp.UPFSEID != nil {
		// NodeIDtoIP := rsp.NodeID.ResolveNodeIdToIp().String()
		NodeIDtoIP := nodeID.ResolveNodeIdToIp().String()
		pfcpSessionCtx := smContext.PFCPContext[NodeIDtoIP]
		rspUPFseid, err := rsp.UPFSEID.FSEID()
		if err != nil {
			logger.PfcpLog.Errorw("Failed to parse FSEID IE", "ie", err)
			return
		}
		pfcpSessionCtx.RemoteSEID = rspUPFseid.SEID
		smContext.SubPfcpLog.Debugw("In HandlePfcpSessionEstablishmentResponse rsp.UPFSEID.Seid", "seid", tossilog.Text(rspUPFseid.SEID))
	}

	// Get N3 interface UPF
	defaultPath := smContext.Tunnel.DataPathPool.GetDefaultPath()
	if defaultPath == nil {
		logger.PfcpLog.Errorw("Failed to get default path")
		return
	}
	ANUPF := smContext.Tunnel.DataPathPool.GetDefaultPath().FirstDPNode

	if rsp.CreatedPDR != nil {
		ueIPAddress := FindUEIPAddress(rsp.CreatedPDR)
		if ueIPAddress != nil {
			smContext.SubPfcpLog.Infow("UE address provided by the UPF", "ue_ip", ueIPAddress)
			// Release previous locally allocated UE IP-Addr
			err := smContext.ReleaseUeIpAddr()
			if err != nil {
				logger.PfcpLog.Errorw("Failed to release UE IP-Addr", "ip_addr", err)
			}

			// Update with one received from UPF
			oldIp := smContext.PDUAddress.Ip
			smContext.PDUAddress.Ip = ueIPAddress
			smContext.PDUAddress.UpfProvided = true

			// The PCF association was created with the SMF's own address.
			if !oldIp.Equal(ueIPAddress) {
				go func(sm *smf_context.SMContext, oldIp, newIp net.IP) {
					if err := consumer.SendSMPolicyUeIpChange(sm, oldIp, newIp); err != nil {
						sm.SubPfcpLog.Warnw("PFCP session establishment response failed", "error", err)
					}
				}(smContext, oldIp, ueIPAddress)
			}
		}

		// Store F-TEID created by UPF
		fteid, err := FindFTEID(rsp.CreatedPDR)
		if err != nil {
			logger.PfcpLog.Errorw("Failed to parse TEID IE", "ie", err)
			return
		}
		logger.PfcpLog.Infow("Tunnel endpoint (F-TEID) created by the UPF", "fteid", fteid)
		ANUPF.UpLinkTunnel.TEID = fteid.TEID
		upf := smf_context.RetrieveUPFNodeByNodeID(*nodeID)
		if upf == nil {
			logger.PfcpLog.Errorw("Can't find UPF", "upf", nodeID.ResolveNodeIdToIp().String())
			return
		}
		n3Interface := smf_context.UPFInterfaceInfo{}
		n3Interface.IPv4EndPointAddresses = append(n3Interface.IPv4EndPointAddresses, fteid.IPv4Address)
		upf.UpfLock.Lock()
		upf.N3Interfaces = make([]smf_context.UPFInterfaceInfo, 0)
		upf.N3Interfaces = append(upf.N3Interfaces, n3Interface)
		upf.UpfLock.Unlock()
	}

	if rsp.NodeID == nil {
		logger.PfcpLog.Errorw("PFCP Session Establishment Response missing NodeID")
		return
	}
	rspNodeIDStr, err := rsp.NodeID.NodeID()
	if err != nil {
		logger.PfcpLog.Errorw("Failed to parse NodeID IE", "ie", err)
		return
	}
	rspNodeID := smf_context.NewNodeID(rspNodeIDStr)

	if ANUPF.UPF == nil {
		logger.PfcpLog.Errorw("Failed to get UPF from default path")
		return
	}

	if ANUPF.UPF.NodeID.ResolveNodeIdToIp().Equal(nodeID.ResolveNodeIdToIp()) {
		// UPF Accept
		if rsp.Cause == nil {
			logger.PfcpLog.Errorw("PFCP Session Establishment Response missing Cause")
			return
		}
		causeValue, err := rsp.Cause.Cause()
		if err != nil {
			logger.PfcpLog.Errorw("Failed to parse Cause IE", "ie", err)
			return
		}
		// Gated on the state, like the modification and release handlers below. Restoration issues
		// an establishment without waiting on this channel, so an unconditional send here would leave
		// a stale value for whichever unrelated modification or release next waits on it.
		awaited := smContext.SMContextState == smf_context.SmStatePfcpCreatePending
		if causeValue == ie.CauseRequestAccepted {
			if awaited {
				smContext.SBIPFCPCommunicationChan <- smf_context.SessionEstablishSuccess
			}
			smContext.SubPfcpLog.Infow("PFCP session established at the UPF")
		} else {
			if awaited {
				smContext.SBIPFCPCommunicationChan <- smf_context.SessionEstablishFailed
			}
			smContext.SubPfcpLog.Errorw("PFCP Session Establishment rejected", "cause_value", tossilog.Text(causeValue))
			if causeValue == ie.CauseNoEstablishedPFCPAssociation {
				SetUpfInactive(*rspNodeID, msg.PfcpMessage.MessageTypeName())
			}
		}
	}

	if smf_context.SMF_Self().ULCLSupport && smContext.BPManager != nil {
		if smContext.BPManager.BPStatus == smf_context.AddingPSA {
			smContext.SubPfcpLog.Debugw("Adding the next uplink-classifier branch")
			producer.AddPDUSessionAnchorAndULCL(smContext, *rspNodeID)
			smContext.BPManager.BPStatus = smf_context.AddingPSA
		}
	}
}

func HandlePfcpSessionModificationResponse(msg *udp.Message) {
	rsp, ok := msg.PfcpMessage.(*message.SessionModificationResponse)
	if !ok {
		logger.PfcpLog.Errorw("Invalid message type for session establishment response")
		return
	}

	logger.PfcpLog.Infow("PFCP session modification answered by the UPF")

	SEID := rsp.SEID()

	if SEID == 0 {
		if eventData, ok := msg.EventData.(udp.PfcpEventData); !ok {
			logger.PfcpLog.Warnw("PFCP session modification response discarded: invalid event data")
			return
		} else {
			SEID = eventData.LSEID
		}
	}
	smContext := smf_context.GetSMContextBySEID(SEID)
	if smContext == nil {
		logger.PfcpLog.Warnw("PFCP session modification response discarded: no SM context", "seid", SEID)
		return
	}

	logger.PfcpLog.Infow("PFCP session modification response received")

	if smf_context.SMF_Self().ULCLSupport && smContext.BPManager != nil {
		if smContext.BPManager.BPStatus == smf_context.AddingPSA {
			smContext.SubPfcpLog.Debugw("Adding the next uplink-classifier branch")

			upfNodeID := smContext.GetNodeIDByLocalSEID(SEID)
			producer.AddPDUSessionAnchorAndULCL(smContext, upfNodeID)
		}
	}

	if rsp.Cause == nil {
		logger.PfcpLog.Errorw("PFCP Session Modification Response missing Cause")
		return
	}

	causeValue, err := rsp.Cause.Cause()
	if err != nil {
		logger.PfcpLog.Errorw("Failed to parse Cause IE", "ie", err)
		return
	}

	if causeValue == ie.CauseRequestAccepted {
		smContext.SubPduSessLog.Infow("PFCP session modification accepted by the UPF")
		if smContext.SMContextState == smf_context.SmStatePfcpModify {
			upfNodeID := smContext.GetNodeIDByLocalSEID(SEID)
			upfIP := upfNodeID.ResolveNodeIdToIp().String()
			delete(smContext.PendingUPF, upfIP)
			smContext.SubPduSessLog.Debugw("Delete pending pfcp response: UPF IP", "ip", upfIP)

			if smContext.PendingUPF.IsEmpty() {
				smContext.SBIPFCPCommunicationChan <- smf_context.SessionUpdateSuccess
			}

			if smf_context.SMF_Self().ULCLSupport && smContext.BPManager != nil {
				if smContext.BPManager.BPStatus == smf_context.UnInitialized {
					smContext.SubPfcpLog.Infow("Uplink-classifier branch added")
					upfNodeID := smContext.GetNodeIDByLocalSEID(SEID)
					producer.AddPDUSessionAnchorAndULCL(smContext, upfNodeID)
					smContext.BPManager.BPStatus = smf_context.AddingPSA
				}
			}
		}

		smContext.SubPfcpLog.Infow("PFCP session modified", "seid", SEID)
	} else {
		smContext.SubPfcpLog.Infow("PFCP session modification failed", "seid", SEID)
		if smContext.SMContextState == smf_context.SmStatePfcpModify {
			smContext.SBIPFCPCommunicationChan <- smf_context.SessionUpdateFailed
		}
	}

	smContext.SubCtxLog.Debugw("PFCP Session Context")
	for _, ctx := range smContext.PFCPContext {
		smContext.SubCtxLog.Debugw("PFCP session modification response", "ctx", ctx.String())
	}
}

func HandlePfcpSessionDeletionResponse(msg *udp.Message) {
	rsp, ok := msg.PfcpMessage.(*message.SessionDeletionResponse)
	if !ok {
		logger.PfcpLog.Errorw("Invalid message type for session deletion response")
		return
	}
	logger.PfcpLog.Infow("PFCP session deletion answered by the UPF")
	SEID := rsp.SEID()

	if SEID == 0 {
		if eventData, ok := msg.EventData.(udp.PfcpEventData); !ok {
			logger.PfcpLog.Warnw("PFCP session deletion response discarded: invalid event data")
			return
		} else {
			SEID = eventData.LSEID
		}
	}
	smContext := smf_context.GetSMContextBySEID(SEID)

	if smContext == nil {
		logger.PfcpLog.Warnw("PFCP session deletion response discarded: no SM context")
		return
		// TODO fix: SEID should be the value sent by UPF but now the SEID value is from sm context
	}

	if rsp.Cause == nil {
		logger.PfcpLog.Errorw("PFCP Session Deletion Response missing Cause")
		return
	}

	causeValue, err := rsp.Cause.Cause()
	if err != nil {
		logger.PfcpLog.Errorw("Failed to parse Cause IE", "ie", err)
		return
	}

	// Credit the final URR Usage Report (total volume for this session) to the
	// subscriber before the session is torn down, then drop per-session tracking.
	// This is the report that fires on a graceful deregister (airplane mode), so
	// the used bytes survive to the next attach.
	if len(rsp.UsageReport) > 0 {
		var reported uint64
		for _, ur := range rsp.UsageReport {
			if vm, verr := ur.VolumeMeasurement(); verr == nil && vm != nil {
				if vm.TotalVolume > 0 {
					reported += vm.TotalVolume
				} else {
					reported += vm.UplinkVolume + vm.DownlinkVolume
				}
			}
		}
		if reported > 0 {
			smf_context.CreditSessionUsage(smContext.Supi, SEID, reported)
		}
	}
	smf_context.ClearSessionCredit(SEID)

	if causeValue == ie.CauseRequestAccepted {
		if smContext.SMContextState == smf_context.SmStatePfcpRelease {
			upfNodeID := smContext.GetNodeIDByLocalSEID(SEID)
			upfIP := upfNodeID.ResolveNodeIdToIp().String()
			delete(smContext.PendingUPF, upfIP)
			smContext.SubPduSessLog.Debugw("Delete pending pfcp response: UPF IP", "ip", upfIP)

			if smContext.PendingUPF.IsEmpty() && !smContext.LocalPurged {
				smContext.SBIPFCPCommunicationChan <- smf_context.SessionReleaseSuccess
			}
		}
		smContext.SubPfcpLog.Infow("PFCP session deleted", "seid", SEID)
	} else {
		if smContext.SMContextState == smf_context.SmStatePfcpRelease && !smContext.LocalPurged {
			smContext.SBIPFCPCommunicationChan <- smf_context.SessionReleaseSuccess
		}
		smContext.SubPfcpLog.Infow("PFCP session deletion failed", "seid", SEID)
	}
}

func HandlePfcpSessionReportRequest(msg *udp.Message) {
	req, ok := msg.PfcpMessage.(*message.SessionReportRequest)
	if !ok {
		logger.PfcpLog.Errorw("Invalid message type for session report request")
		return
	}

	logger.PfcpLog.Infow("PFCP session report from the UPF")

	SEID := req.SEID()
	smContext := smf_context.GetSMContextBySEID(SEID)
	seqFromUPF := req.Sequence()

	var cause uint8
	var pfcpSRflag smf_context.PFCPSRRspFlags

	if smContext == nil {
		logger.PfcpLog.Warnw("PFCP session report refused: no SM context")
		cause = ie.CauseRequestRejected

		// Rejecting buffering at UPF since not able to process Session Report Request
		pfcpSRflag.Drobu = true
		// TODO fix: SEID should be the value sent by UPF but now the SEID value is from sm context
		err := pfcp_message.SendPfcpSessionReportResponse(msg.RemoteAddr, cause, pfcpSRflag, seqFromUPF, SEID)
		if err != nil {
			logger.PfcpLog.Errorw("Failed to send PFCP Session Report Response", "error", err)
		}
		return
	}

	smContext.SMLock.Lock()
	defer smContext.SMLock.Unlock()

	// Answer under the SEID the user plane assigned, not the one it addressed us by.
	// See SMContext.RemoteSEIDByLocalSEID. The no-context branch above cannot do this --
	// with no context there is nothing to look the value up in -- so it still echoes.
	responseSEID := SEID
	if remoteSEID, found := smContext.RemoteSEIDByLocalSEID(SEID); found {
		responseSEID = remoteSEID
	} else {
		smContext.SubPfcpLog.Warnw("No PFCP context for this session ID: the report is answered under it", "seid", SEID)
	}

	// URR usage accounting: credit this session's reported volume to the
	// subscriber's persistent total, so a re-attached UE (new session/IP) resumes
	// from its used quota instead of resetting. UPF reports cumulative session
	// volume; CreditSessionUsage credits only the delta.
	if len(req.UsageReport) > 0 {
		var reported uint64
		for _, ur := range req.UsageReport {
			if vm, verr := ur.VolumeMeasurement(); verr == nil && vm != nil {
				if vm.TotalVolume > 0 {
					reported += vm.TotalVolume
				} else {
					reported += vm.UplinkVolume + vm.DownlinkVolume
				}
			}
		}
		if reported > 0 {
			smf_context.CreditSessionUsage(smContext.Supi, SEID, reported)
		}
	}
	usageOnly := req.ReportType != nil && req.ReportType.HasUSAR() && !req.ReportType.HasDLDR()

	// Default to a rejection carrying DROBU: any path that cannot act on this report
	// still answers it. TS 29.244 expects a response to every request, and silence left
	// the UPF retransmitting into nothing while holding traffic it should have released.
	cause = ie.CauseRequestRejected
	pfcpSRflag.Drobu = true

	if usageOnly {
		// A usage report is fully handled by the accounting above.
		cause = ie.CauseRequestAccepted
		pfcpSRflag.Drobu = false
	} else if smContext.UpCnxState == models.UPCNXSTATE_DEACTIVATED && req.ReportType.HasDLDR() {
		downlinkServiceInfo, err := req.DownlinkDataReport.DownlinkDataServiceInformation()
		if err != nil {
			logger.PfcpLog.Warnw("Downlink data report without service information")
		}

		if downlinkServiceInfo != nil {
			smContext.SubPfcpLog.Warnw("PFCP Session Report Request DownlinkDataServiceInformation handling is not implemented")
		}

		n1n2Request := models.NewN1N2MessageTransferRequest()
		defer util.CleanupMultipartTempFiles(n1n2Request)

		// TS 23.502 4.2.3.3 3a. Send Namf_Communication_N1N2MessageTransfer Request, SMF->AMF
		n2SmBuf, err := smf_context.BuildPDUSessionResourceSetupRequestTransfer(smContext)
		if err != nil {
			smContext.SubPduSessLog.Errorw("Build PDU Session Resource Setup Request Transfer failed", "error", err)
		} else {
			tmpFile, fileErr := util.CreatePayloadTempFile(n2SmBuf)
			if fileErr != nil {
				smContext.SubPduSessLog.Errorw("Failed to create temp file", "error", fileErr)
			} else {
				n1n2Request.SetBinaryDataN2Information(tmpFile)
			}
		}

		if n1n2Request.GetBinaryDataN2Information() != nil {
			// n1n2FailureTxfNotifURI to be added in n1n2 request transfer.
			// It is used as path by AMF to send failure notification message towards SMF
			n1n2FailureTxfNotifURI := "/nsmf-callback/sm-n1n2failnotify/"
			n1n2FailureTxfNotifURI += smContext.Ref

			n2InfoContent := models.NewN2InfoContent(models.RefToBinaryData{ContentId: "N2SmInformation"})
			n2InfoContent.SetNgapIeType(models.NGAPIETYPE_PDU_RES_SETUP_REQ)
			smInfo := models.NewN2SmInformation(smContext.PDUSessionID)
			smInfo.SetN2InfoContent(*n2InfoContent)
			if smContext.Snssai != nil {
				smInfo.SetSNssai(*smContext.Snssai)
			}
			n2InfoContainer := models.NewN2InfoContainer(models.N2INFORMATIONCLASS_SM)
			n2InfoContainer.SetSmInfo(*smInfo)

			// Temporarily assign SMF itself, TODO: TS 23.502 4.2.3.3 5. Namf_Communication_N1N2TransferFailureNotification
			jsonData := models.NewN1N2MessageTransferReqData()
			jsonData.SetPduSessionId(smContext.PDUSessionID)
			jsonData.SetSkipInd(false)
			jsonData.SetN1n2FailureTxfNotifURI(fmt.Sprintf("%s://%s:%d%s",
				smf_context.SMF_Self().URIScheme,
				smf_context.SMF_Self().RegisterIPv4,
				smf_context.SMF_Self().SBIPort,
				n1n2FailureTxfNotifURI))
			jsonData.SetN2InfoContainer(*n2InfoContainer)
			n1n2Request.SetJsonData(*jsonData)

			rspData, n1n2Err := consumer.SendN1N2TransferWithRediscovery(context.Background(), smContext, n1n2Request)
			if n1n2Err != nil {
				smContext.SubPfcpLog.Warnw("N1N2 transfer to the AMF failed", "error", n1n2Err)
			}
			if n1n2Err == nil && rspData != nil && rspData.GetCause() == models.N1N2MESSAGETRANSFERCAUSE_ATTEMPTING_TO_REACH_UE {
				smContext.SubPfcpLog.Infow("The AMF can page the UE", "answer", rspData.GetCause())

				pfcpSRflag.Drobu = false
				cause = ie.CauseRequestAccepted
			}
			if n1n2Err == nil && rspData != nil && rspData.GetCause() == models.N1N2MESSAGETRANSFERCAUSE_UE_NOT_RESPONDING {
				smContext.SubPfcpLog.Infow("The UE is not answering the N1N2 transfer", "answer", rspData.GetCause())
				// TODO: TS 23.502 4.2.3.3 3c. Failure indication
			}
		} else {
			smContext.SubPfcpLog.Warnw("N1N2 transfer skipped: no N2 SM information")
		}
	} else {
		smContext.SubPfcpLog.Warnw("Session report needs no action", "up_state", smContext.UpCnxState, "report_type", req.ReportType)
	}

	// TS 23.502 4.2.3.3 2b. Data Notification Ack, SMF->UPF. Sent on every path: the
	// cause says whether the report was acted on, and a peer can interpret a cause.
	smContext.SubPfcpLog.Infow("Session report answered", "cause", cause)

	if err := pfcp_message.SendPfcpSessionReportResponse(msg.RemoteAddr, cause, pfcpSRflag, seqFromUPF, responseSEID); err != nil {
		logger.PfcpLog.Errorw("Failed to send PFCP Session Report Response", "error", err)
	}
}

func HandlePfcpSessionReportResponse(msg *udp.Message) {
	logger.PfcpLog.Warnw("PFCP Session Report Response handling is not implemented")
}
