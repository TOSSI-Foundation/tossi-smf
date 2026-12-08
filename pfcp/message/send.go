// SPDX-FileCopyrightText: 2022-present Intel Corporation
// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
//
// SPDX-License-Identifier: Apache-2.0

package message

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/nas/nasMessage"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	mi "github.com/TOSSI-Foundation/Tossi-libs/util/metricinfo"
	"github.com/TOSSI-Foundation/tossi-smf/consumer"
	smf_context "github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/factory"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
	"github.com/TOSSI-Foundation/tossi-smf/metrics"
	"github.com/TOSSI-Foundation/tossi-smf/pfcp/adapter"
	"github.com/TOSSI-Foundation/tossi-smf/pfcp/udp"
	"github.com/TOSSI-Foundation/tossi-smf/util"
	"github.com/wmnsk/go-pfcp/message"
)

var seq uint32

const UPFAdapterURL = "http://upf-adapter:8090"

func getSeqNumber() uint32 {
	smfCount := 1
	var err error
	if smfCountStr, ok := os.LookupEnv("SMF_COUNT"); ok {
		smfCount, err = strconv.Atoi(smfCountStr)
		if err != nil {
			logger.PfcpLog.Errorw("SMF_COUNT env variable is not a number", "smf_count_str", tossilog.Text(smfCountStr))
		}
	}

	seqNum := atomic.AddUint32(&seq, 1) + uint32((smfCount-1)*5000)
	logger.PfcpLog.Debugw("Unique seq num: smfCount from os; seqNum", "smf_count", tossilog.Lazy(smfCount), "seq_num", tossilog.Lazy(seqNum))
	return seqNum
}

func init() {
	PfcpTxns = make(map[uint32]*smf_context.NodeID)
}

var (
	PfcpTxns    map[uint32]*smf_context.NodeID
	PfcpTxnLock sync.Mutex
)

func FetchPfcpTxn(seqNo uint32) (upNodeID *smf_context.NodeID) {
	PfcpTxnLock.Lock()
	defer PfcpTxnLock.Unlock()
	if upNodeID = PfcpTxns[seqNo]; upNodeID != nil {
		delete(PfcpTxns, seqNo)
	}
	return upNodeID
}

func InsertPfcpTxn(seqNo uint32, upNodeID *smf_context.NodeID) {
	PfcpTxnLock.Lock()
	defer PfcpTxnLock.Unlock()
	PfcpTxns[seqNo] = upNodeID
}

func SendHeartbeatRequest(upNodeID smf_context.NodeID, upfPort uint16) error {
	msg := BuildPfcpHeartbeatRequest(getSeqNumber(), udp.GetServerStartTime())
	addr := &net.UDPAddr{
		IP:   upNodeID.ResolveNodeIdToIp(),
		Port: int(upfPort),
	}
	if factory.SmfConfig.Configuration.EnableUpfAdapter {
		adapter.InsertPfcpTxn(msg.Sequence(), &upNodeID)
		if rsp, err := SendPfcpMsgToAdapter(upNodeID, msg, addr, nil, UPFAdapterURL); err != nil {
			logger.PfcpLog.Errorw("Send pfcp heartbeat msg to upf-adapter failed", "error", err)
			return err
		} else {
			logger.PfcpLog.Debugw("Send pfcp heartbeat response", "response", tossilog.Lazy(rsp))
			defer func() {
				if err = rsp.Body.Close(); err != nil {
					logger.PfcpLog.Errorw("Close response body failed", "error", err)
				}
			}()
			if rsp.StatusCode == http.StatusOK {
				pfcpMsgBytes, err := io.ReadAll(rsp.Body)
				if err != nil {
					logger.PfcpLog.Fatalw("Send heartbeat request failed", "error", err)
				}
				pfcpMsgString := string(pfcpMsgBytes)
				logger.PfcpLog.Debugw("Pfcp rsp status ok", "pfcp_msg_string", pfcpMsgString)

				pfcpRspMsg, err := message.Parse(pfcpMsgBytes)
				if err != nil {
					logger.PfcpLog.Errorw("Parse pfcp heartbeat response failed", "error", err)
					return err
				}
				err = adapter.HandleAdapterPfcpRsp(pfcpRspMsg, nil)
				if err != nil {
					logger.PfcpLog.Errorw("Handle adapter pfcp response failed", "error", err)
				}
			}
		}
	} else {
		InsertPfcpTxn(msg.Sequence(), &upNodeID)
		if err := udp.SendPfcp(msg, addr, nil); err != nil {
			FetchPfcpTxn(msg.Sequence())
			return err
		}
	}
	logger.PfcpLog.Debugw("Sent pfcp heartbeat request seq", "message", msg.Sequence(), "node_id", upNodeID.ResolveNodeIdToIp().String())
	return nil
}

func SendPfcpAssociationSetupRequest(upNodeID smf_context.NodeID, upfPort uint16) error {
	if *factory.SmfConfig.Configuration.KafkaInfo.EnableKafka {
		// Send Metric event
		upfStatus := mi.MetricEvent{
			EventType: mi.CNfStatusEvt,
			NfStatusData: mi.CNfStatus{
				NfType:   mi.NfTypeUPF,
				NfStatus: mi.NfStatusDisconnected, NfName: string(upNodeID.NodeIdValue),
			},
		}
		err := metrics.StatWriter.PublishNfStatusEvent(upfStatus)
		if err != nil {
			logger.PfcpLog.Errorw("Failed to publish UPF status event", "error", err)
		}
	}

	if net.IP.Equal(upNodeID.ResolveNodeIdToIp(), net.IPv4zero) {
		return fmt.Errorf("PFCP Association Setup Request failed, invalid NodeId: %v", string(upNodeID.NodeIdValue))
	}

	pfcpMsg := BuildPfcpAssociationSetupRequest(getSeqNumber(), udp.GetServerStartTime(), smf_context.SMF_Self().CPNodeID.ResolveNodeIdToIp().String())
	addr := &net.UDPAddr{
		IP:   upNodeID.ResolveNodeIdToIp(),
		Port: int(upfPort),
	}
	logger.PfcpLog.Infow("PFCP association request sent to the UPF", "upf", upNodeID.ResolveNodeIdToIp().String())

	if factory.SmfConfig.Configuration.EnableUpfAdapter {
		if rsp, err := SendPfcpMsgToAdapter(upNodeID, pfcpMsg, addr, nil, UPFAdapterURL); err != nil {
			logger.PfcpLog.Errorw("Send pfcp association msg to upf-adapter failed", "error", err)
			return err
		} else {
			defer func() {
				if closeErr := rsp.Body.Close(); closeErr != nil {
					logger.PfcpLog.Errorw("Close response body failed", "error", closeErr)
				}
			}()
			logger.PfcpLog.Debugw("Send pfcp association response", "response", tossilog.Lazy(rsp))
			if rsp.StatusCode == http.StatusOK {
				pfcpMsgBytes, err := io.ReadAll(rsp.Body)
				if err != nil {
					logger.PfcpLog.Fatalw("Send PFCP association setup request failed", "error", err)
				}
				pfcpMsgString := string(pfcpMsgBytes)
				logger.PfcpLog.Debugw("Pfcp rsp status ok", "pfcp_msg_string", pfcpMsgString)
				pfcpRspMsg, err := message.Parse(pfcpMsgBytes)
				if err != nil {
					logger.PfcpLog.Errorw("Parse pfcp association response failed", "error", err)
					return err
				}
				err = adapter.HandleAdapterPfcpRsp(pfcpRspMsg, nil)
				if err != nil {
					logger.PfcpLog.Errorw("Handle adapter pfcp response failed", "error", err)
				}
			}
		}
	} else {
		InsertPfcpTxn(pfcpMsg.Sequence(), &upNodeID)
		err := udp.SendPfcp(pfcpMsg, addr, nil)
		if err != nil {
			return err
		}
	}
	return nil
}

func SendPfcpAssociationSetupResponse(upNodeID smf_context.NodeID, cause uint8, upfPort uint16) error {
	pfcpMsg := BuildPfcpAssociationSetupResponse(cause, udp.GetServerStartTime(), smf_context.SMF_Self().CPNodeID.ResolveNodeIdToIp().String())
	addr := &net.UDPAddr{
		IP:   upNodeID.ResolveNodeIdToIp(),
		Port: int(upfPort),
	}
	err := udp.SendPfcp(pfcpMsg, addr, nil)
	if err != nil {
		return err
	}
	logger.PfcpLog.Infow("PFCP association accepted", "upf", upNodeID.ResolveNodeIdToIp().String())
	return nil
}

func SendPfcpAssociationReleaseResponse(upNodeID smf_context.NodeID, cause uint8, upfPort uint16) error {
	pfcpMsg := BuildPfcpAssociationReleaseResponse(cause, smf_context.SMF_Self().CPNodeID.ResolveNodeIdToIp().String())
	addr := &net.UDPAddr{
		IP:   upNodeID.ResolveNodeIdToIp(),
		Port: int(upfPort),
	}
	err := udp.SendPfcp(pfcpMsg, addr, nil)
	if err != nil {
		return err
	}
	logger.PfcpLog.Infow("PFCP association release answered", "upf", upNodeID.ResolveNodeIdToIp().String())
	return nil
}

func SendPfcpSessionEstablishmentRequest(
	upNodeID smf_context.NodeID,
	ctx *smf_context.SMContext,
	pdrList []*smf_context.PDR,
	farList []*smf_context.FAR,
	barList []*smf_context.BAR,
	qerList []*smf_context.QER,
	upfPort uint16,
) error {
	upNodeIDStr := upNodeID.ResolveNodeIdToIp().String()
	pfcpContext, ok := ctx.PFCPContext[upNodeIDStr]
	if !ok {
		return fmt.Errorf("PFCP Context not found for NodeID[%v]", upNodeID)
	}

	nodeIDIPAddress := smf_context.SMF_Self().CPNodeID.ResolveNodeIdToIp()

	pfcpMsg, err := BuildPfcpSessionEstablishmentRequest(
		getSeqNumber(),
		nodeIDIPAddress.String(),
		nodeIDIPAddress,
		pfcpContext.LocalSEID,
		pdrList,
		farList,
		qerList,
	)
	if err != nil {
		return err
	}
	logger.PfcpLog.Debugw("In SendPfcpSessionEstablishmentRequest pfcpMsg.CPFSEID.Seid", "pfcp_msg", tossilog.Lazy(pfcpMsg.SEID()))
	ip := upNodeID.ResolveNodeIdToIp()

	upaddr := &net.UDPAddr{
		IP:   ip,
		Port: int(upfPort),
	}
	ctx.SubPduSessLog.Debugw("Send SendPfcpSessionEstablishmentRequest")
	ctx.SubPduSessLog.Debugw("Send to addr", "upaddr", upaddr.String())
	logger.PfcpLog.Infow("PFCP session establishment request prepared", "fseid", pfcpMsg.SEID())

	if factory.SmfConfig.Configuration.EnableUpfAdapter {
		adapter.InsertPfcpTxn(pfcpMsg.Sequence(), &upNodeID)
		if rsp, err := SendPfcpMsgToAdapter(upNodeID, pfcpMsg, upaddr, nil, UPFAdapterURL); err != nil {
			logger.PfcpLog.Errorw("Send pfcp session establish msg to upf-adapter failed", "error", err)
			HandlePfcpSendError(pfcpMsg, err)
			return err
		} else {
			defer func() {
				if closeErr := rsp.Body.Close(); closeErr != nil {
					logger.PfcpLog.Errorw("Close response body failed", "error", closeErr)
				}
			}()
			logger.PfcpLog.Debugw("Send pfcp session establish response", "response", tossilog.Lazy(rsp))
			if rsp.StatusCode == http.StatusOK {
				pfcpMsgBytes, err := io.ReadAll(rsp.Body)
				if err != nil {
					logger.PfcpLog.Fatalw("Send PFCP session establishment request failed", "error", err)
				}
				pfcpMsgString := string(pfcpMsgBytes)
				logger.PfcpLog.Debugw("Pfcp rsp status ok", "pfcp_msg_string", pfcpMsgString)
				pfcpRspMsg, err := message.Parse(pfcpMsgBytes)
				if err != nil {
					logger.PfcpLog.Errorw("Parse pfcp session establish response failed", "error", err)
					return err
				}
				eventData := udp.PfcpEventData{LSEID: ctx.PFCPContext[ip.String()].LocalSEID, ErrHandler: HandlePfcpSendError}
				err = adapter.HandleAdapterPfcpRsp(pfcpRspMsg, &eventData)
				if err != nil {
					logger.PfcpLog.Errorw("Handle adapter pfcp response failed", "error", err)
				}
			} else {
				// http status !OK
				HandlePfcpSendError(pfcpMsg, fmt.Errorf("send error to upf-adapter [%v]", rsp.StatusCode))
			}
		}
	} else {
		InsertPfcpTxn(pfcpMsg.Sequence(), &upNodeID)
		eventData := udp.PfcpEventData{LSEID: ctx.PFCPContext[ip.String()].LocalSEID, ErrHandler: HandlePfcpSendError}
		err := udp.SendPfcp(pfcpMsg, upaddr, eventData)
		if err != nil {
			return err
		}
	}
	ctx.SubPfcpLog.Infow("PFCP session establishment request sent to the UPF", "upf", ip.String())
	return nil
}

func SendPfcpSessionModificationRequest(
	upNodeID smf_context.NodeID,
	ctx *smf_context.SMContext,
	pdrList []*smf_context.PDR,
	farList []*smf_context.FAR,
	barList []*smf_context.BAR,
	qerList []*smf_context.QER,
	removePDR []*smf_context.PDR,
	removeFAR []*smf_context.FAR,
	removeQER []*smf_context.QER,
	upfPort uint16,
) error {
	seqNum := getSeqNumber()
	upNodeIDStr := upNodeID.ResolveNodeIdToIp().String()
	pfcpContext, ok := ctx.PFCPContext[upNodeIDStr]
	if !ok {
		return fmt.Errorf("PFCP Context not found for NodeID[%s]", upNodeIDStr)
	}
	pfcpMsg, err := BuildPfcpSessionModificationRequest(seqNum, pfcpContext.LocalSEID, pfcpContext.RemoteSEID, smf_context.SMF_Self().CPNodeID.ResolveNodeIdToIp(), pdrList, farList, qerList, removePDR, removeFAR, removeQER)
	if err != nil {
		return err
	}
	nodeIDtoIP := upNodeID.ResolveNodeIdToIp().String()
	upaddr := &net.UDPAddr{
		IP:   upNodeID.ResolveNodeIdToIp(),
		Port: int(upfPort),
	}

	if factory.SmfConfig.Configuration.EnableUpfAdapter {
		if rsp, err := SendPfcpMsgToAdapter(upNodeID, pfcpMsg, upaddr, nil, UPFAdapterURL); err != nil {
			logger.PfcpLog.Errorw("Send pfcp session modify msg to upf-adapter failed", "error", err)
			return err
		} else {
			defer func() {
				if closeErr := rsp.Body.Close(); closeErr != nil {
					logger.PfcpLog.Errorw("Close response body failed", "error", closeErr)
				}
			}()
			logger.PfcpLog.Debugw("Send pfcp session modify response", "response", tossilog.Lazy(rsp))
			if rsp.StatusCode == http.StatusOK {
				pfcpMsgBytes, err := io.ReadAll(rsp.Body)
				if err != nil {
					logger.PfcpLog.Fatalw("Send PFCP session modification request failed", "error", err)
				}
				pfcpMsgString := string(pfcpMsgBytes)
				logger.PfcpLog.Debugw("Pfcp rsp status ok", "pfcp_msg_string", pfcpMsgString)
				pfcpRspMsg, err := message.Parse(pfcpMsgBytes)
				if err != nil {
					logger.PfcpLog.Errorw("Parse pfcp session modify response failed", "error", err)
					return err
				}
				eventData := udp.PfcpEventData{LSEID: ctx.PFCPContext[nodeIDtoIP].LocalSEID, ErrHandler: HandlePfcpSendError}
				err = adapter.HandleAdapterPfcpRsp(pfcpRspMsg, &eventData)
				if err != nil {
					logger.PfcpLog.Errorw("Handle adapter pfcp response failed", "error", err)
				}
			}
		}
	} else {
		InsertPfcpTxn(pfcpMsg.Sequence(), &upNodeID)
		eventData := udp.PfcpEventData{LSEID: ctx.PFCPContext[nodeIDtoIP].LocalSEID, ErrHandler: HandlePfcpSendError}
		err := udp.SendPfcp(pfcpMsg, upaddr, eventData)
		if err != nil {
			logger.PfcpLog.Errorw("Send pfcp session modify msg to upf failed", "error", err)
		}
	}
	ctx.SubPfcpLog.Infow("PFCP session modification request sent to the UPF", "upf", upNodeID.ResolveNodeIdToIp().String())
	return nil
}

func SendPfcpSessionDeletionRequest(upNodeID smf_context.NodeID, ctx *smf_context.SMContext, upfPort uint16) error {
	seqNum := getSeqNumber()
	upNodeIDStr := upNodeID.ResolveNodeIdToIp().String()
	pfcpContext, ok := ctx.PFCPContext[upNodeIDStr]
	if !ok {
		return fmt.Errorf("PFCP Context not found for NodeID[%s]", upNodeIDStr)
	}
	pfcpMsg := BuildPfcpSessionDeletionRequest(seqNum, pfcpContext.LocalSEID, pfcpContext.RemoteSEID, smf_context.SMF_Self().CPNodeID.ResolveNodeIdToIp())

	upaddr := &net.UDPAddr{
		IP:   upNodeID.ResolveNodeIdToIp(),
		Port: int(upfPort),
	}

	if factory.SmfConfig.Configuration.EnableUpfAdapter {
		if rsp, err := SendPfcpMsgToAdapter(upNodeID, pfcpMsg, upaddr, nil, UPFAdapterURL); err != nil {
			logger.PfcpLog.Errorw("Send pfcp session delete msg to upf-adapter failed", "error", err)
			return err
		} else {
			defer func() {
				if closeErr := rsp.Body.Close(); closeErr != nil {
					logger.PfcpLog.Errorw("Close response body failed", "error", closeErr)
				}
			}()
			logger.PfcpLog.Debugw("Send pfcp session delete response", "response", tossilog.Lazy(rsp))
			if rsp.StatusCode == http.StatusOK {
				pfcpMsgBytes, err := io.ReadAll(rsp.Body)
				if err != nil {
					logger.PfcpLog.Fatalw("Send PFCP session deletion request failed", "error", err)
				}
				pfcpMsgString := string(pfcpMsgBytes)
				logger.PfcpLog.Debugw("Pfcp rsp status ok", "pfcp_msg_string", pfcpMsgString)
				pfcpRspMsg, err := message.Parse(pfcpMsgBytes)
				if err != nil {
					logger.PfcpLog.Errorw("Parse pfcp session delete response failed", "error", err)
					return err
				}
				eventData := udp.PfcpEventData{LSEID: pfcpContext.LocalSEID, ErrHandler: HandlePfcpSendError}
				err = adapter.HandleAdapterPfcpRsp(pfcpRspMsg, &eventData)
				if err != nil {
					logger.PfcpLog.Errorw("Handle adapter pfcp response failed", "error", err)
				}
			}
		}
	} else {
		InsertPfcpTxn(pfcpMsg.Sequence(), &upNodeID)
		eventData := udp.PfcpEventData{LSEID: pfcpContext.LocalSEID, ErrHandler: HandlePfcpSendError}
		err := udp.SendPfcp(pfcpMsg, upaddr, eventData)
		if err != nil {
			return err
		}
	}

	ctx.SubPfcpLog.Infow("PFCP session deletion request sent to the UPF", "upf", upNodeID.ResolveNodeIdToIp().String())
	return nil
}

func SendPfcpSessionReportResponse(addr *net.UDPAddr, cause uint8, pfcpSRflag smf_context.PFCPSRRspFlags, seqFromUPF uint32, SEID uint64) error {
	pfcpMsg := BuildPfcpSessionReportResponse(cause, pfcpSRflag.Drobu, seqFromUPF, SEID)
	err := udp.SendPfcp(pfcpMsg, addr, nil)
	if err != nil {
		return err
	}
	logger.PfcpLog.Infow("PFCP session report answered", "seq", seqFromUPF, "upf", addr.IP.String())
	return nil
}

func SendHeartbeatResponse(addr *net.UDPAddr, sequenceNumber uint32) error {
	pfcpMsg := BuildPfcpHeartbeatResponse(sequenceNumber, udp.GetServerStartTime())
	err := udp.SendPfcp(pfcpMsg, addr, nil)
	if err != nil {
		return err
	}
	logger.PfcpLog.Infow("PFCP heartbeat answered", "seq", sequenceNumber, "upf", addr.IP.String())
	return nil
}

func HandlePfcpSendError(msg message.Message, pfcpErr error) {
	logger.PfcpLog.Errorw("Send of PFCP msg failed", "message", tossilog.Text(msg.MessageTypeName()), "error", pfcpErr)
	metrics.IncrementN4MsgStats(smf_context.SMF_Self().NfInstanceID,
		msg.MessageTypeName(), "Out", "Failure", pfcpErr.Error())

	// Refresh SMF DNS Cache incase of any send failure(includes timeout)
	smf_context.RefreshDnsHostIpCache()

	switch msg.MessageType() {
	case message.MsgTypeSessionEstablishmentRequest:
		handleSendPfcpSessEstReqError(msg, pfcpErr)
	case message.MsgTypeSessionModificationRequest:
		handleSendPfcpSessModReqError(msg, pfcpErr)
	case message.MsgTypeSessionDeletionRequest:
		handleSendPfcpSessRelReqError(msg, pfcpErr)
	default:
		logger.PfcpLog.Errorw("Unable to send PFCP packet type and content", "message", tossilog.Text(msg.MessageTypeName()), "message_2", tossilog.Text(msg))
	}
}

func handleSendPfcpSessEstReqError(msg message.Message, pfcpErr error) {
	// Lets decode the PDU request
	pfcpEstReq, ok := msg.(*message.SessionEstablishmentRequest)
	if !ok {
		logger.PfcpLog.Errorw("Unable to decode PFCP Session Establishment Request")
		return
	}

	SEID := pfcpEstReq.SEID()
	smContext := smf_context.GetSMContextBySEID(SEID)
	if smContext == nil {
		logger.PfcpLog.Errorw("SMContext not found", "seid", tossilog.Text(SEID))
		return
	}
	smContext.SubPfcpLog.Errorw("PFCP Session Establishment send failure", "error", pfcpErr)
	smContext.RecordEstablishmentReject(metrics.Gsm5GSMCauseName(nasMessage.Cause5GSMRequestRejectedUnspecified))
	// N1N2 Request towards AMF
	n1n2Request := models.NewN1N2MessageTransferRequest()

	// N1 Container Info
	n1MsgContainer := models.NewN1MessageContainer("SM", models.RefToBinaryData{ContentId: "GSM_NAS"})

	// N1N2 Json Data
	jsonData := models.NewN1N2MessageTransferReqData()
	jsonData.SetPduSessionId(smContext.PDUSessionID)
	n1n2Request.SetJsonData(*jsonData)
	defer util.CleanupMultipartTempFiles(n1n2Request)

	if smNasBuf, err := smf_context.BuildGSMPDUSessionEstablishmentReject(smContext,
		nasMessage.Cause5GSMRequestRejectedUnspecified); err != nil {
		smContext.SubPduSessLog.Errorw("Build GSM PDUSessionEstablishmentReject failed", "error", err)
		smContext.ChangeState(smf_context.SmStateInit)
		smContext.SubCtxLog.Debugw("SMContextState Change State", "sm_context_state", smContext.SMContextState.String())
		smf_context.RemoveSMContext(smContext.Ref)
		return
	} else {
		tmpFile, fileErr := util.CreatePayloadTempFile(smNasBuf)
		if fileErr != nil {
			smContext.SubPduSessLog.Errorw("Failed to create temp file", "error", fileErr)
			smContext.ChangeState(smf_context.SmStateInit)
			smContext.SubCtxLog.Debugw("SMContextState Change State", "sm_context_state", smContext.SMContextState.String())
			smf_context.RemoveSMContext(smContext.Ref)
			return
		} else {
			n1n2Request.SetBinaryDataN1Message(tmpFile)
			jsonData := n1n2Request.GetJsonData()
			jsonData.SetN1MessageContainer(*n1MsgContainer)
			n1n2Request.SetJsonData(jsonData)
		}
	}

	// Send N1N2 Reject request. Hold SMLock across the transfer (AMF re-discovery may
	// mutate AMFProfile/ServingNfId/CommunicationClient) and the state transition so the
	// SMContext stays consistent against concurrent users.
	smContext.SMLock.Lock()
	rspData, err := consumer.SendN1N2TransferWithRediscovery(context.Background(), smContext, n1n2Request)
	smContext.ChangeState(smf_context.SmStateInit)
	smContext.SubCtxLog.Debugw("SMContextState Change State", "sm_context_state", smContext.SMContextState.String())
	smContext.SMLock.Unlock()
	if err != nil {
		smContext.SubPfcpLog.Warnw("N1N2 transfer to the AMF failed")
	}
	if err == nil && rspData != nil && rspData.GetCause() == models.N1N2MESSAGETRANSFERCAUSE_N1_MSG_NOT_TRANSFERRED {
		smContext.SubPfcpLog.Warnw("Send PFCP sess est req error failed", "cause", tossilog.Text(rspData.GetCause()))
	}
	smContext.SubPfcpLog.Errorw("PFCP send N1N2Transfer Reject initiated for id", "identifier", tossilog.Text(smContext.Identifier), "pdu_sess_id", tossilog.Text(smContext.PDUSessionID))

	// clear subscriber
	smf_context.RemoveSMContext(smContext.Ref)
}

func handleSendPfcpSessRelReqError(msg message.Message, pfcpErr error) {
	// Lets decode the PDU request
	pfcpRelReq, ok := msg.(*message.SessionDeletionRequest)
	if !ok {
		logger.PfcpLog.Errorw("Unable to decode PFCP Session Deletion Request")
		return
	}

	SEID := pfcpRelReq.SEID()
	smContext := smf_context.GetSMContextBySEID(SEID)
	if smContext != nil {
		smContext.SubPfcpLog.Errorw("PFCP Session Delete send failure", "error", pfcpErr)
		// Always send success
		smContext.SBIPFCPCommunicationChan <- smf_context.SessionReleaseSuccess
	}
}

func handleSendPfcpSessModReqError(msg message.Message, pfcpErr error) {
	// Lets decode the PDU request
	pfcpModReq, ok := msg.(*message.SessionModificationRequest)
	if !ok {
		logger.PfcpLog.Errorw("Unable to decode PFCP Session Modification Request")
		return
	}

	SEID := pfcpModReq.SEID()
	smContext := smf_context.GetSMContextBySEID(SEID)
	if smContext == nil {
		logger.PfcpLog.Errorw("SMContext not found", "seid", tossilog.Text(SEID))
		return
	}
	smContext.SubPfcpLog.Errorw("PFCP Session Modification send failure", "error", pfcpErr)

	smContext.SBIPFCPCommunicationChan <- smf_context.SessionUpdateTimeout
}

type adapterMessage struct {
	Body []byte `json:"body"`
}

type UdpPodPfcpMsg struct {
	// message type contains in Msg.Header
	Msg      adapterMessage     `json:"pfcpMsg"`
	Addr     *net.UDPAddr       `json:"addr"`
	SmfIp    string             `json:"smfIp"`
	UpNodeID smf_context.NodeID `json:"upNodeID"`
}

func GetLocalIP() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return ""
	}
	for _, address := range addrs {
		// check the address type and if it is not a loopback the display it
		if ipnet, ok := address.(*net.IPNet); ok && !ipnet.IP.IsLoopback() {
			if ipnet.IP.To4() != nil {
				return ipnet.IP.String()
			}
		}
	}
	return ""
}

// SendPfcpMsgToAdapter send pfcp msg to upf-adapter in http/json encoded format
func SendPfcpMsgToAdapter(upNodeID smf_context.NodeID, msg message.Message, addr *net.UDPAddr, eventData interface{}, url string) (*http.Response, error) {
	// get IP
	ip_str := GetLocalIP()

	buf := make([]byte, msg.MarshalLen())
	err := msg.MarshalTo(buf)
	if err != nil {
		logger.PfcpLog.Errorw("Marshal failed", "error", err)
		return nil, err
	}

	udpPodMsg := &UdpPodPfcpMsg{
		UpNodeID: upNodeID,
		SmfIp:    ip_str,
		Msg:      adapterMessage{Body: buf},
		Addr:     addr,
	}

	udpPodMsgJson, err := json.Marshal(udpPodMsg)
	if err != nil {
		logger.PfcpLog.Errorw("Json marshal failed", "error", err)
		return nil, err
	}

	logger.PfcpLog.Debugw("Json encoded udpPodMsg", "udp_pod_msg", udpPodMsgJson)
	// change the IP here
	logger.PfcpLog.Debugw("Send", "url", url)

	bodyReader := bytes.NewReader(udpPodMsgJson)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, bodyReader)
	if err != nil {
		logger.PfcpLog.Errorw("Client: could not create request", "error", err)
	}

	req.Header.Set("Content-Type", "application/json")

	client := http.Client{
		Timeout: 30 * time.Second,
	}
	// waiting for http response
	rsp, err := client.Do(req)
	if err != nil {
		logger.PfcpLog.Errorw("Client: error making http request", "error", err)
		return nil, err
	}

	return rsp, nil
}
