// SPDX-FileCopyrightText: 2022-present Intel Corporation
// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0
package adapter

import (
	"fmt"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"net"
	"sync"

	"github.com/TOSSI-Foundation/tossi-smf/consumer"
	"github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
	"github.com/TOSSI-Foundation/tossi-smf/pfcp/udp"
	"github.com/wmnsk/go-pfcp/ie"
	"github.com/wmnsk/go-pfcp/message"
)

func init() {
	PfcpTxns = make(map[uint32]*context.NodeID)
}

var (
	PfcpTxns    map[uint32]*context.NodeID
	PfcpTxnLock sync.Mutex
)

func FetchPfcpTxn(seqNo uint32) (upNodeID *context.NodeID) {
	PfcpTxnLock.Lock()
	defer PfcpTxnLock.Unlock()
	if upNodeID = PfcpTxns[seqNo]; upNodeID != nil {
		delete(PfcpTxns, seqNo)
	}
	return upNodeID
}

func InsertPfcpTxn(seqNo uint32, upNodeID *context.NodeID) {
	PfcpTxnLock.Lock()
	defer PfcpTxnLock.Unlock()
	PfcpTxns[seqNo] = upNodeID
}

/*
This function is called when smf runs with upfadapter and the communication between

	them is sync. smf already holds the lock before calling to the below API, so not required
	upfLock in handler functions
*/
func HandleAdapterPfcpRsp(pfcpMsg message.Message, evtData *udp.PfcpEventData) error {
	switch pfcpMsg.MessageType() {
	case message.MsgTypeAssociationSetupResponse:
		msg := udp.Message{PfcpMessage: pfcpMsg}
		HandlePfcpAssociationSetupResponse(&msg)
	case message.MsgTypeHeartbeatResponse:
		msg := udp.Message{PfcpMessage: pfcpMsg}
		HandlePfcpHeartbeatResponse(&msg)
	case message.MsgTypeSessionEstablishmentResponse:
		msg := udp.Message{PfcpMessage: pfcpMsg, EventData: *evtData}
		HandlePfcpSessionEstablishmentResponse(&msg)
	case message.MsgTypeSessionModificationResponse:
		msg := udp.Message{PfcpMessage: pfcpMsg, EventData: *evtData}
		HandlePfcpSessionModificationResponse(&msg)
	case message.MsgTypeSessionDeletionResponse:
		msg := udp.Message{PfcpMessage: pfcpMsg, EventData: *evtData}
		HandlePfcpSessionDeletionResponse(&msg)
	default:
		logger.PfcpLog.Errorw("Upf adapter invalid msg type", "pfcp_msg", tossilog.Text(pfcpMsg))
	}
	return nil
}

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

func HandlePfcpAssociationSetupResponse(msg *udp.Message) {
	rsp, ok := msg.PfcpMessage.(*message.AssociationSetupResponse)
	if !ok {
		logger.PfcpLog.Errorw("Invalid PFCP Association Setup Response")
		return
	}

	nodeIDIE := rsp.NodeID
	if nodeIDIE == nil {
		logger.PfcpLog.Errorw("Pfcp association setup response has no NodeID")
		return
	}

	nodeIDStr, err := nodeIDIE.NodeID()
	if err != nil {
		logger.PfcpLog.Errorw("Pfcp association setup response NodeID failed", "error", err)
		return
	}

	nodeID := context.NewNodeID(nodeIDStr)

	if rsp.Cause == nil {
		logger.PfcpLog.Errorw("Pfcp association setup response has no cause")
		return
	}

	causeValue, err := rsp.Cause.Cause()
	if err != nil {
		logger.PfcpLog.Errorw("Pfcp association setup response cause failed", "error", err)
		return
	}

	if causeValue == ie.CauseRequestAccepted {
		logger.PfcpLog.Infow("Handle PFCP Association Setup Response", "node_id", nodeID.ResolveNodeIdToIp().String())

		upf := context.RetrieveUPFNodeByNodeID(*nodeID)
		if upf == nil {
			logger.PfcpLog.Errorw("Can not find UPF", "upf", nodeID.ResolveNodeIdToIp().String())
			return
		}

		upf.UPFStatus = context.AssociatedSetUpSuccess
		logger.PfcpLog.Debugw("Upf status updated to associated", "upf_status", tossilog.Lazy(upf.UPFStatus))
		if rsp.RecoveryTimeStamp == nil {
			logger.PfcpLog.Errorw("Pfcp association setup response has no RecoveryTimeStamp")
			return
		}
		recoveryTimestamp, err := rsp.RecoveryTimeStamp.RecoveryTimeStamp()
		if err != nil {
			logger.PfcpLog.Errorw("Pfcp association setup response RecoveryTimeStamp failed", "error", err)
			return
		}
		// Compared before the overwrite below, for the same reason as on the native path: once the
		// held value has been replaced the evidence of the restart is gone, and what remains is the
		// state that hides it.
		if upf.HasRestarted(recoveryTimestamp) {
			logger.PfcpLog.Warnw("UPF restarted: its PFCP recovery timestamp changed (association setup response)", "upf", upf.NodeID)
			if context.OnRestart != nil {
				context.OnRestart(upf.NodeID, recoveryTimestamp)
			}
		}

		upf.RecoveryTimeStamp = context.RecoveryTimeStamp{
			RecoveryTimeStamp: recoveryTimestamp,
		}
		upf.NHeartBeat = 0 // reset Heartbeat attempt to 0
	}
}

func HandlePfcpHeartbeatResponse(msg *udp.Message) {
	rsp, ok := msg.PfcpMessage.(*message.HeartbeatResponse)
	if !ok {
		logger.PfcpLog.Errorw("Invalid PFCP Heartbeat Response")
		return
	}

	// Get NodeId from Seq:NodeId Map
	seq := rsp.Sequence()
	nodeID := FetchPfcpTxn(seq)

	if nodeID == nil {
		logger.PfcpLog.Errorw("No pending pfcp heartbeat response for sequence no", "seq", tossilog.Text(seq))
		// metrics.IncrementN4MsgStats(context.SMF_Self().NfInstanceID, pfcpmsgtypes.PfcpMsgTypeString(msg.PfcpMessage.Header.MessageType), "In", "Failure", "invalid_seqno")
		return
	}

	logger.PfcpLog.Debugw("Handle pfcp heartbeat response seq]", "seq", seq, "node_id", tossilog.Lazy(nodeID), "node_id_2", nodeID.ResolveNodeIdToIp().String())

	upf := context.RetrieveUPFNodeByNodeID(*nodeID)
	if upf == nil {
		logger.PfcpLog.Errorw("Can't find UPF", "upf", nodeID.ResolveNodeIdToIp().String())
		// metrics.IncrementN4MsgStats(context.SMF_Self().NfInstanceID, pfcpmsgtypes.PfcpMsgTypeString(msg.PfcpMessage.Header.MessageType), "In", "Failure", "unknown_upf")
		return
	}

	if rsp.RecoveryTimeStamp == nil {
		logger.PfcpLog.Errorw("Pfcp heartbeat response has no RecoveryTimeStamp")
		return
	}

	recoveryTimestamp, err := rsp.RecoveryTimeStamp.RecoveryTimeStamp()
	if err != nil {
		logger.PfcpLog.Errorw("Pfcp heartbeat response RecoveryTimeStamp failed", "error", err)
		return
	}

	if upf.HasRestarted(recoveryTimestamp) {
		// change UPF state to not associated so that
		// PFCP Association can be initiated again
		upf.UPFStatus = context.NotAssociated
		logger.PfcpLog.Warnw("UPF restarted: its PFCP recovery timestamp changed (heartbeat)", "upf", upf.NodeID)

		if context.OnRestart != nil {
			context.OnRestart(upf.NodeID, recoveryTimestamp)
		}
	}

	upf.NHeartBeat = 0 // reset Heartbeat attempt to 0
}

func HandlePfcpSessionEstablishmentResponse(msg *udp.Message) {
	rsp, ok := msg.PfcpMessage.(*message.SessionEstablishmentResponse)
	if !ok {
		logger.PfcpLog.Errorw("Invalid PFCP Session Establishment Response")
		return
	}
	logger.PfcpLog.Infow("In HandlePfcpSessionEstablishmentResponse")

	SEID := rsp.SEID()
	if SEID == 0 {
		if eventData, ok := msg.EventData.(udp.PfcpEventData); !ok {
			logger.PfcpLog.Warnw("PFCP session establishment response discarded: invalid event data")
			return
		} else {
			SEID = eventData.LSEID
		}
	}
	smContext := context.GetSMContextBySEID(SEID)
	if smContext == nil {
		logger.PfcpLog.Warnw("PFCP Session Establish Response found SM context nil, response discarded")
		return
	}
	smContext.SMLock.Lock()
	defer smContext.SMLock.Unlock()
	logger.PfcpLog.Infow("In HandlePfcpSessionEstablishmentResponse SEID", "seid", tossilog.Text(SEID))
	logger.PfcpLog.Infow("In HandlePfcpSessionEstablishmentResponse smContext", "sm_context", tossilog.Text(smContext))

	// Get NodeId from Seq:NodeId Map
	seq := rsp.Sequence()
	nodeID := FetchPfcpTxn(seq)
	if nodeID == nil {
		logger.PfcpLog.Errorw("No pending pfcp session establishment response for sequence no", "seq", tossilog.Text(seq))
		return
	}

	if rsp.UPFSEID != nil {
		NodeIDtoIP := nodeID.ResolveNodeIdToIp().String()
		pfcpSessionCtx := smContext.PFCPContext[NodeIDtoIP]
		rspUPFseid, err := rsp.UPFSEID.FSEID()
		if err != nil {
			logger.PfcpLog.Errorw("Pfcp session establishment response UPFSEID failed", "error", err)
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
				go func(sm *context.SMContext, oldIp, newIp net.IP) {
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
		upf := context.RetrieveUPFNodeByNodeID(*nodeID)
		if upf == nil {
			logger.PfcpLog.Errorw("Can't find UPF", "upf", nodeID.ResolveNodeIdToIp().String())
			return
		}
		upf.N3Interfaces = make([]context.UPFInterfaceInfo, 0)
		n3Interface := context.UPFInterfaceInfo{}
		n3Interface.IPv4EndPointAddresses = append(n3Interface.IPv4EndPointAddresses, fteid.IPv4Address)
		upf.N3Interfaces = append(upf.N3Interfaces, n3Interface)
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
	rspNodeID := context.NewNodeID(rspNodeIDStr)

	if ANUPF.UPF == nil {
		logger.PfcpLog.Errorw("Failed to get UPF from default path")
		return
	}

	if ANUPF.UPF.NodeID.ResolveNodeIdToIp().Equal(nodeID.ResolveNodeIdToIp()) {
		if rsp.Cause == nil {
			logger.PfcpLog.Errorw("Pfcp session establishment response has no cause")
			return
		}
		causeValue, err := rsp.Cause.Cause()
		if err != nil {
			logger.PfcpLog.Errorw("Pfcp session establishment response cause failed", "error", err)
			return
		}
		// Gated on the state, like the modification and release handlers. Restoration issues an
		// establishment without waiting on this channel, so an unconditional send here would leave a
		// stale value for whichever unrelated modification or release next waits on it.
		awaited := smContext.SMContextState == context.SmStatePfcpCreatePending
		// UPF Accept
		if causeValue == ie.CauseRequestAccepted {
			if awaited {
				smContext.SBIPFCPCommunicationChan <- context.SessionEstablishSuccess
			}
			smContext.SubPfcpLog.Infow("PFCP session established at the UPF")
		} else {
			if awaited {
				smContext.SBIPFCPCommunicationChan <- context.SessionEstablishFailed
			}
			smContext.SubPfcpLog.Errorw("PFCP Session Establishment rejected", "cause_value", tossilog.Text(causeValue))
			if causeValue == ie.CauseNoEstablishedPFCPAssociation {
				SetUpfInactive(*rspNodeID)
			}
		}
	}
}

func HandlePfcpSessionModificationResponse(msg *udp.Message) {
	pfcpRsp, ok := msg.PfcpMessage.(*message.SessionModificationResponse)
	if !ok {
		logger.PfcpLog.Errorw("Invalid PFCP Session Modification Response")
		return
	}
	logger.PfcpLog.Infow("PFCP session modification response received")

	cause := pfcpRsp.Cause
	if cause == nil {
		logger.PfcpLog.Warnw("PFCP Session Modification Response found invalid cause, response discarded")
		return
	}
	causeValue, err := cause.Cause()
	if err != nil {
		logger.PfcpLog.Errorw("PFCP Session Modification Response cause failed", "error", err)
		return
	}

	logger.PfcpLog.Infow("In HandlePfcpSessionModificationResponse pfcpRsp.Cause.CauseValue, accepted??", "cause_value", tossilog.Text(causeValue), "cause_request_accepted", tossilog.Text(causeValue == ie.CauseRequestAccepted))

	SEID := pfcpRsp.SEID()
	logger.PfcpLog.Infow("In HandlePfcpSessionModificationResponse SEID", "seid", tossilog.Text(SEID))

	if SEID == 0 {
		if eventData, ok := msg.EventData.(udp.PfcpEventData); !ok {
			logger.PfcpLog.Warnw("PFCP session modification response discarded: invalid event data")
			return
		} else {
			SEID = eventData.LSEID
		}
	}

	smContext := context.GetSMContextBySEID(SEID)
	logger.PfcpLog.Infow("In HandlePfcpSessionModificationResponse smContext found", "seid", tossilog.Text(smContext))
	if smContext == nil {
		logger.PfcpLog.Warnw("PFCP Session Modification Response found SM context nil, response discarded", "seid", SEID)
		return
	}

	if causeValue == ie.CauseRequestAccepted {
		smContext.SubPduSessLog.Infow("PFCP session modification accepted by the UPF")
		if smContext.SMContextState == context.SmStatePfcpModify {
			upfNodeID := smContext.GetNodeIDByLocalSEID(SEID)
			upfIP := upfNodeID.ResolveNodeIdToIp().String()
			delete(smContext.PendingUPF, upfIP)
			smContext.SubPduSessLog.Debugw("Delete pending pfcp response: UPF IP", "ip", upfIP)

			if smContext.PendingUPF.IsEmpty() {
				smContext.SBIPFCPCommunicationChan <- context.SessionUpdateSuccess
			}
		}

		smContext.SubPfcpLog.Infow("PFCP session modified", "seid", SEID)
	} else {
		smContext.SubPfcpLog.Infow("PFCP session modification failed", "seid", SEID)
		if smContext.SMContextState == context.SmStatePfcpModify {
			smContext.SBIPFCPCommunicationChan <- context.SessionUpdateFailed
		}
	}

	smContext.SubCtxLog.Debugw("PFCP Session Context")
	for _, ctx := range smContext.PFCPContext {
		smContext.SubCtxLog.Debugw("PFCP session modification response", "ctx", ctx.String())
	}
}

func HandlePfcpSessionDeletionResponse(msg *udp.Message) {
	pfcpRsp, ok := msg.PfcpMessage.(*message.SessionDeletionResponse)
	if !ok {
		logger.PfcpLog.Errorw("Invalid PFCP Session Deletion Response")
		return
	}
	logger.PfcpLog.Infow("PFCP session deletion answered by the UPF")
	SEID := pfcpRsp.SEID()

	if SEID == 0 {
		if eventData, ok := msg.EventData.(udp.PfcpEventData); !ok {
			logger.PfcpLog.Warnw("PFCP session deletion response discarded: invalid event data")
			return
		} else {
			SEID = eventData.LSEID
		}
	}
	smContext := context.GetSMContextBySEID(SEID)

	if smContext == nil {
		logger.PfcpLog.Warnw("PFCP session deletion response discarded: no SM context")
		return
	}

	cause := pfcpRsp.Cause
	if cause == nil {
		logger.PfcpLog.Warnw("PFCP Session Deletion Response found invalid cause, response discarded")
		return
	}

	causeValue, err := cause.Cause()
	if err != nil {
		logger.PfcpLog.Errorw("PFCP Session Deletion Response cause failed", "error", err)
		return
	}

	// URR usage accounting: credit the final Usage Report (cumulative session
	// volume) to the subscriber so a re-attached UE resumes from its used quota
	// instead of resetting (closes the airplane-mode loophole). Keyed by SUPI.
	{
		var reported uint64
		for _, ur := range pfcpRsp.UsageReport {
			if vm, verr := ur.VolumeMeasurement(); verr == nil && vm != nil {
				if vm.TotalVolume > 0 {
					reported += vm.TotalVolume
				} else {
					reported += vm.UplinkVolume + vm.DownlinkVolume
				}
			}
		}
		logger.PfcpLog.Infow("URR deletion report seid usageReports volume", "supi", smContext.Supi, "seid", SEID, "usage_reports", len(pfcpRsp.UsageReport), "reported", reported)
		if reported > 0 {
			context.CreditSessionUsage(smContext.Supi, SEID, reported)
		}
		context.ClearSessionCredit(SEID)
	}

	if causeValue == ie.CauseRequestAccepted {
		if smContext.SMContextState == context.SmStatePfcpRelease {
			upfNodeID := smContext.GetNodeIDByLocalSEID(SEID)
			upfIP := upfNodeID.ResolveNodeIdToIp().String()
			delete(smContext.PendingUPF, upfIP)
			smContext.SubPduSessLog.Debugw("Delete pending pfcp response: UPF IP", "ip", upfIP)

			if smContext.PendingUPF.IsEmpty() && !smContext.LocalPurged {
				smContext.SBIPFCPCommunicationChan <- context.SessionReleaseSuccess
			}
		}
		smContext.SubPfcpLog.Infow("PFCP session deleted", "seid", SEID)
	} else {
		if smContext.SMContextState == context.SmStatePfcpRelease && !smContext.LocalPurged {
			smContext.SBIPFCPCommunicationChan <- context.SessionReleaseSuccess
		}
		smContext.SubPfcpLog.Infow("PFCP session deletion failed", "seid", SEID)
	}
}

func SetUpfInactive(nodeID context.NodeID) {
	upf := context.RetrieveUPFNodeByNodeID(nodeID)
	if upf == nil {
		logger.PfcpLog.Errorw("Can not find UPF", "upf", nodeID.ResolveNodeIdToIp().String())
		// metrics.IncrementN4MsgStats(context.SMF_Self().NfInstanceID,
		//	pfcpmsgtypes.PfcpMsgTypeString(msgType),
		//	"In", "Failure", "unknown_upf")
		return
	}

	upf.UPFStatus = context.NotAssociated
	upf.NHeartBeat = 0 // reset Heartbeat attempt to 0
}
