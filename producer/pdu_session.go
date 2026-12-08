// SPDX-FileCopyrightText: 2022-present Intel Corporation
// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
//
// SPDX-License-Identifier: Apache-2.0

package producer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"io"
	"net/http"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/nas"
	"github.com/TOSSI-Foundation/Tossi-libs/nas/nasMessage"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/Tossi-libs/util/httpwrapper"
	"github.com/TOSSI-Foundation/tossi-smf/consumer"
	smf_context "github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
	"github.com/TOSSI-Foundation/tossi-smf/metrics"
	"github.com/TOSSI-Foundation/tossi-smf/msgtypes/svcmsgtypes"
	pfcp_message "github.com/TOSSI-Foundation/tossi-smf/pfcp/message"
	"github.com/TOSSI-Foundation/tossi-smf/qos"
	"github.com/TOSSI-Foundation/tossi-smf/smferrors"
	"github.com/TOSSI-Foundation/tossi-smf/transaction"
	"github.com/TOSSI-Foundation/tossi-smf/util"
)

const (
	upfAssociationRetryTimeout  = 2 * time.Second
	upfAssociationRetryInterval = 50 * time.Millisecond
)

// n2SmInformationContentID names the N2 SM information part of a multipart N1N2 transfer.
const n2SmInformationContentID = "N2SmInformation"

func ensureDataPathUpfAssociated(dataPath *smf_context.DataPath) error {
	for node := dataPath.FirstDPNode; node != nil; node = node.Next() {
		if node.UPF == nil {
			continue
		}

		currentUPF := smf_context.RetrieveUPFNodeByNodeID(node.UPF.NodeID)
		if currentUPF == nil {
			currentUPF = smf_context.RetrieveUPFNodeByNodeID(*smf_context.NewNodeID(node.GetNodeIP()))
		}
		if currentUPF != nil {
			node.UPF = currentUPF
		}

		node.UPF.UpfLock.RLock()
		status := node.UPF.UPFStatus
		node.UPF.UpfLock.RUnlock()
		if status == smf_context.AssociatedSetUpSuccess {
			continue
		}

		if err := pfcp_message.SendPfcpAssociationSetupRequest(node.UPF.NodeID, node.UPF.Port); err != nil {
			return fmt.Errorf("send PFCP Association Setup Request to UPF %s failed: %w", node.GetNodeIP(), err)
		}

		deadline := time.Now().Add(upfAssociationRetryTimeout)
		for time.Now().Before(deadline) {
			currentUPF = smf_context.RetrieveUPFNodeByNodeID(node.UPF.NodeID)
			if currentUPF == nil {
				currentUPF = smf_context.RetrieveUPFNodeByNodeID(*smf_context.NewNodeID(node.GetNodeIP()))
			}
			if currentUPF != nil {
				node.UPF = currentUPF
			}

			node.UPF.UpfLock.RLock()
			status = node.UPF.UPFStatus
			node.UPF.UpfLock.RUnlock()
			if status == smf_context.AssociatedSetUpSuccess {
				break
			}
			time.Sleep(upfAssociationRetryInterval)
		}

		if status != smf_context.AssociatedSetUpSuccess {
			return fmt.Errorf("UPF %s not associated after PFCP association retry", node.GetNodeIP())
		}
	}

	return nil
}

func formContextCreateErrRsp(httpStatus int, problemBody models.ExtProblemDetails) *httpwrapper.Response {
	jsonData := models.NewSmContextCreateError(problemBody)
	responseBody := models.NewPostSmContexts400Response()
	responseBody.SetJsonData(*jsonData)
	return &httpwrapper.Response{
		Header: nil,
		Status: httpStatus,
		Body:   responseBody,
	}
}

func HandlePduSessionContextReplacement(smCtxtRef string) error {
	smCtxt := smf_context.GetSMContext(smCtxtRef)

	if smCtxt != nil {
		smCtxt.SubPduSessLog.Warnw("PDU session setup: an old context exists for this session, purging it")
		smCtxt.SMLock.Lock()

		smCtxt.LocalPurged = true
		smCtxt.SetReleaseTrigger(metrics.InitiatorNetwork, metrics.CauseNone)

		// Disassociate ctxt from any look-ups(Report-Req from UPF shouldn't get this context)
		// RemoveSMContextLocked already transitions to SmStateRelease, which publishes the Kafka
		// event; publishing again here would duplicate it. The Locked variant is used, not
		// RemoveSMContext, because SMLock is already held above and it is not reentrant.
		smf_context.RemoveSMContextLocked(smCtxt)

		// check if PCF session set, send release(Npcf_SMPolicyControl_Delete)
		// TODO: not done as part of ctxt release

		// Check if UPF session set, send release
		if smCtxt.Tunnel != nil {
			releaseTunnel(smCtxt)
		}

		smCtxt.SMLock.Unlock()
	}

	return nil
}

func HandlePDUSessionSMContextCreate(eventData interface{}) error {
	txn := eventData.(*transaction.Transaction)
	request := txn.Req.(models.PostSmContextsRequest)
	smContext := txn.Ctxt.(*smf_context.SMContext)

	// GSM State
	// PDU Session Establishment Accept/Reject
	response := models.NewPostSmContexts201Response()
	response.SetJsonData(*models.NewSmContextCreatedData())

	// Counted before anything below can refuse the request, so that every attempt is followed by
	// exactly one outcome.
	requestedData, _ := request.GetJsonDataOk()
	requestedSnssai, _ := requestedData.GetSNssaiOk()
	smContext.RecordEstablishmentAttempt(requestedSnssai, requestedData.GetDnn(), txn.StartTime())

	// Check has PDU Session Establishment Request
	logger.PduSessLog.Debugw("PDU session request from the AMF", "request", request)
	if !request.HasBinaryDataN1SmMessage() {
		smContext.SubPduSessLog.Errorw("PDU session setup: missing N1 SM message payload")
		txn.Rsp = formContextCreateErrRsp(http.StatusForbidden, smferrors.N1SmError)
		smContext.RecordEstablishmentReject(metrics.CauseN1SmError)
		return fmt.Errorf("MissingN1SmMessage")
	}
	m := nas.NewMessage()
	fileBytes, err := io.ReadAll(request.GetBinaryDataN1SmMessage())
	if err != nil {
		smContext.SubPduSessLog.Errorw("Failed to read file", "error", err)
	}
	if err := m.GsmMessageDecode(&fileBytes); err != nil ||
		m.GsmHeader.GetMessageType() != nas.MsgTypePDUSessionEstablishmentRequest {
		logger.PduSessLog.Errorw("PDU session setup: GsmMessageDecode Error", "error", err)

		txn.Rsp = formContextCreateErrRsp(http.StatusForbidden, smferrors.N1SmError)
		smContext.RecordEstablishmentReject(metrics.CauseN1SmError)
		return fmt.Errorf("GsmMsgDecodeError")
	}

	// Record the procedure transaction identity as soon as the request is decoded, because the
	// reject builders read it from the SM context and several refusals below are raised before
	// HandlePDUSessionEstablishmentRequest, which is otherwise the only place it is stored. A
	// rejection carrying an unassigned PTI is one the UE must ignore per TS 24.501 clause 7.3.1,
	// UE procedures item e), so those refusals would reach the UE and be discarded.
	smContext.Pti = m.PDUSessionEstablishmentRequest.GetPTI()

	createData, _ := request.GetJsonDataOk()

	// Create SM context
	// smContext := smf_context.NewSMContext(createData.Supi, createData.PduSessionId)
	smContext.SubPduSessLog.Debugw("PDU session setup: SM context created")
	// smContext.ChangeState(smf_context.SmStateActivePending)
	smContext.SubCtxLog.Debugw("PDU session setup: SMContextState change state", "sm_context_state", smContext.SMContextState.String())
	smContext.SetCreateData(createData)
	smContext.SubPduSessLog.Infow("PDU session requested", smContext.LogFacts("access", smContext.AnType,
		"rat", smContext.RatType, "amf", smContext.ServingNfId)...)
	smContext.SmStatusNotifyUri = createData.GetSmContextStatusUri()

	smContext.SMLock.Lock()
	defer smContext.SMLock.Unlock()

	// DNN Information from config
	smContext.DNNInfo = smf_context.RetrieveDnnInformation(createData.GetSNssai(), createData.GetDnn())
	if smContext.DNNInfo == nil {
		smContext.SubPduSessLog.Errorw("PDU session setup: S-NSSAI[sst] DNN not matched DNN Config", "sst", createData.SNssai.Sst, "sd", createData.SNssai.Sd, "dnn", createData.Dnn)
		txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("DnnNotSupported")
		return fmt.Errorf("SnssaiError")
	}

	// Query UDM
	if problemDetails, err := consumer.SendNFDiscoveryUDM(); err != nil {
		smContext.SubPduSessLog.Errorw("PDU session setup: send NF Discovery Serving UDM failed", "error", err)
		txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("UDMDiscoveryFailure")
		return fmt.Errorf("UdmError")
	} else if problemDetails != nil {
		smContext.SubPduSessLog.Errorw("PDU session setup: send NF Discovery Serving UDM Problem", "problem_details", tossilog.Text(problemDetails))
		txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("UDMDiscoveryFailure")
		return fmt.Errorf("UdmError")
	} else {
		smContext.SubPduSessLog.Infow("UDM found for the session", smContext.LogFacts()...)
	}

	// IP Allocation
	if ip, err := smContext.DNNInfo.UeIPAllocator.Allocate(smContext.Supi); err != nil {
		smContext.SubPduSessLog.Errorw("PDU session setup: failed allocate IP address", "error", err)
		txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("IpAllocError")
		return fmt.Errorf("IpAllocError")
	} else {
		smContext.PDUAddress = &smf_context.UeIpAddr{Ip: ip, UpfProvided: false}
		smContext.SubPduSessLog.Infow("UE address allocated", smContext.LogFacts()...)
	}

	// UDM-Fetch Subscription Data based on servingnetwork.plmn and dnn, snssai
	smPlmnID := models.NewPlmnIdNidWithDefaults()
	if createData.ServingNetwork.HasNid() {
		*smPlmnID = createData.GetServingNetwork()
	} else {
		smContext.SubPduSessLog.Warnw("No serving network from the AMF: taken from the GUAMI")
		*smPlmnID = createData.Guami.GetPlmnId()
	}
	smfSelf := smf_context.SMF_Self()
	SubscriberDataManagementClient := smfSelf.SubscriberDataManagementClient
	metrics.IncrementSvcUdmMsgStats(smf_context.SMF_Self().NfInstanceID, string(svcmsgtypes.SmSubscriptionDataRetrieval), "Out", "", "")

	apiGetSmDataRequest := SubscriberDataManagementClient.SessionManagementSubscriptionDataRetrievalAPI.
		GetSmData(context.Background(), smContext.Supi)
	apiGetSmDataRequest = apiGetSmDataRequest.Dnn(createData.GetDnn())
	apiGetSmDataRequest = apiGetSmDataRequest.PlmnId(models.PlmnId{Mcc: smPlmnID.GetMcc(), Mnc: smPlmnID.GetMnc()})
	apiGetSmDataRequest = apiGetSmDataRequest.SingleNssai(*smContext.Snssai)

	if sessSubData, rsp, err := SubscriberDataManagementClient.SessionManagementSubscriptionDataRetrievalAPI.
		GetSmDataExecute(apiGetSmDataRequest); err != nil {
		if rsp != nil && rsp.StatusCode == http.StatusOK {
			rawBody, bodyErr := io.ReadAll(rsp.Body)
			if bodyErr != nil {
				smContext.SubPduSessLog.Warnw("PDU session SM context create failed", "error", bodyErr)
			} else {
				rsp.Body = io.NopCloser(bytes.NewBuffer(rawBody))
				var individualSmSubsData []models.SessionManagementSubscriptionData
				if unmarshalErr := json.Unmarshal(rawBody, &individualSmSubsData); unmarshalErr == nil {
					fallbackResponse := models.ArrayOfSessionManagementSubscriptionDataAsSmSubsData(&individualSmSubsData)
					sessSubData = &fallbackResponse
					err = nil
				} else {
					smContext.SubPduSessLog.Warnw("PDU session SM context create failed", "error", unmarshalErr)
				}
			}
		}
		if err == nil {
			defer func() {
				if rspCloseErr := rsp.Body.Close(); rspCloseErr != nil {
					smContext.SubPduSessLog.Errorw("PDU session setup: GetSmData response body cannot close", "error", rspCloseErr)
				}
			}()
			metrics.IncrementSvcUdmMsgStats(smfSelf.NfInstanceID, string(svcmsgtypes.SmSubscriptionDataRetrieval), "In", http.StatusText(rsp.StatusCode), "")
			slice := *sessSubData.ArrayOfSessionManagementSubscriptionData
			dnnConf := *slice[0].DnnConfigurations
			smContext.DnnConfiguration = dnnConf[smContext.Dnn]
			smContext.SubPduSessLog.Infow("Session subscription received from the UDM", smContext.LogFacts()...)
		} else {
			metrics.IncrementSvcUdmMsgStats(smfSelf.NfInstanceID, string(svcmsgtypes.SmSubscriptionDataRetrieval), "In", http.StatusText(rsp.StatusCode), err.Error())
			smContext.SubPduSessLog.Errorw("PDU session setup: get SessionManagementSubscriptionData error", "error", err)
			txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("SubscriptionDataFetchError")
			return fmt.Errorf("SubscriptionError")
		}
	} else {
		defer func() {
			if rspCloseErr := rsp.Body.Close(); rspCloseErr != nil {
				smContext.SubPduSessLog.Errorw("PDU session setup: GetSmData response body cannot close", "error", rspCloseErr)
			}
		}()
		if sessSubData != nil {
			metrics.IncrementSvcUdmMsgStats(smfSelf.NfInstanceID, string(svcmsgtypes.SmSubscriptionDataRetrieval), "In", http.StatusText(rsp.StatusCode), "")
			slice := *sessSubData.ArrayOfSessionManagementSubscriptionData
			dnnConf := *slice[0].DnnConfigurations
			smContext.DnnConfiguration = dnnConf[smContext.Dnn]
			smContext.SubPduSessLog.Infow("Session subscription received from the UDM", smContext.LogFacts()...)
		} else {
			metrics.IncrementSvcUdmMsgStats(smfSelf.NfInstanceID, string(svcmsgtypes.SmSubscriptionDataRetrieval), "In", http.StatusText(rsp.StatusCode), "NilSubscriptionData")
			smContext.SubPduSessLog.Errorw("PDU session setup: SessionManagementSubscriptionData from UDM is nil")
			txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("SubscriptionDataLenError")
			return fmt.Errorf("NoSubscriptionError")
		}
	}

	// Decode UE content(PCO)
	establishmentRequest := m.PDUSessionEstablishmentRequest
	if err := smContext.HandlePDUSessionEstablishmentRequest(establishmentRequest); err != nil {
		smContext.SubPduSessLog.Errorw("PDU session setup: invalid PDU session establishment request", "error", err)
		txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("PDUSessionTypeIPv4OnlyAllowed")
		return fmt.Errorf("invalid PDU session establishment request: %w", err)
	}

	if smContext.SelectedPDUSessionType == nasMessage.PDUSessionTypeUnstructured {
		smContext.SubPduSessLog.Errorw("Unstructured PDU Session Not Supported")
		txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("PDUSessionTypeIPv4OnlyAllowed")
		return fmt.Errorf("unstructured PDU Session not supported")
	}

	if err := smContext.PCFSelection(); err != nil {
		smContext.SubPduSessLog.Errorw("PDU session setup: send NF Discovery Serving PCF failed", "error", err)
		txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("PCFDiscoveryFailure")
		return fmt.Errorf("PcfError")
	}
	smContext.SubPduSessLog.Infow("PCF found for the session", smContext.LogFacts()...)

	// PCF Policy Association
	var smPolicyDecision *models.SmPolicyDecision
	metrics.IncrementSvcPcfMsgStats(smfSelf.NfInstanceID, string(svcmsgtypes.SmPolicyAssociationCreate), "Out", "", "")
	if smPolicyDecisionRsp, httpStatus, err := consumer.SendSMPolicyAssociationCreate(smContext); err != nil {
		metrics.IncrementSvcPcfMsgStats(smfSelf.NfInstanceID, string(svcmsgtypes.SmPolicyAssociationCreate), "In", http.StatusText(httpStatus), err.Error())
		smContext.SubPduSessLog.Errorw("PDU session setup: SMPolicyAssociationCreate error", "error", err)
		txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("PCFPolicyCreateFailure")
		return fmt.Errorf("PcfAssoError")
	} else if httpStatus != http.StatusCreated {
		metrics.IncrementSvcPcfMsgStats(smfSelf.NfInstanceID, string(svcmsgtypes.SmPolicyAssociationCreate), "In", http.StatusText(httpStatus), "error")
		smContext.SubPduSessLog.Errorw("PDU session setup: SMPolicyAssociationCreate http status", "http", tossilog.Text(http.StatusText(httpStatus)))
		txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("PCFPolicyCreateFailure")
		return fmt.Errorf("PcfAssoError")
	} else {
		smContext.SubPduSessLog.Infow("Session policy received from the PCF", smContext.LogFacts()...)
		smPolicyDecision = smPolicyDecisionRsp

		// smPolicyDecision = qos.TestMakeSamplePolicyDecision()
		// Derive QoS change(compare existing vs received Policy Decision)
		smContext.SubQosLog.Debugw("PDU session setup: received SM policy data", "qos", tossilog.Lazy(qos.SmPolicyDecisionString(smPolicyDecision)))
		policyUpdates := qos.BuildSmPolicyUpdate(&smContext.SmPolicyData, smPolicyDecision)
		smContext.SubQosLog.Debugw("PDU session setup: generated SM policy update", "policy_updates", tossilog.Lazy(policyUpdates))
		smContext.SmPolicyUpdates = append(smContext.SmPolicyUpdates, policyUpdates)
	}

	// dataPath selection
	smContext.Tunnel = smf_context.NewUPTunnel()
	var defaultPath *smf_context.DataPath
	upfSelectionParams := &smf_context.UPFSelectionParams{
		Dnn: createData.GetDnn(),
		SNssai: &smf_context.SNssai{
			Sst: createData.SNssai.GetSst(),
			Sd:  createData.SNssai.GetSd(),
		},
	}

	if smfSelf.ULCLSupport && smfSelf.UeRoutingManager != nil && smfSelf.UeRoutingManager.HasPath(createData.GetSupi()) {
		smContext.SubPduSessLog.Infow("User-plane path: a pre-configured route for this UE", smContext.LogFacts()...)
		uePreConfigPaths := smfSelf.UeRoutingManager.GetPath(createData.GetSupi())
		smContext.Tunnel.DataPathPool = uePreConfigPaths.DataPathPool
		smContext.Tunnel.PathIDGenerator = uePreConfigPaths.PathIDGenerator
		defaultPath = smContext.Tunnel.DataPathPool.GetDefaultPath()
		if defaultPath == nil {
			smContext.SubPduSessLog.Warnw("No default user-plane path for this UE", "supi", createData.Supi)
		} else if err := ensureDataPathUpfAssociated(defaultPath); err != nil {
			// Refused for the same reason as the activation below: a session whose user plane was
			// never associated has nothing to accept with, and carrying on builds an accept for a
			// path that does not exist. The branch beside this one has always refused here.
			smContext.SubPduSessLog.Errorw("EnsureDataPathUpfAssociated failed", "supi", createData.Supi, "error", err)
			txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("UPFDataPathError")

			return fmt.Errorf("DataPathError")
		} else if err := defaultPath.ActivateTunnelAndPDR(smContext, 255); err != nil {
			// The failure is reported and the session refused, rather than reported and carried on
			// as it was before. A session whose user plane could not be built has
			// nothing to accept with: the establishment accept that follows reads the active
			// session rule for the Session-AMBR, and the same absence that stopped the build stops
			// that too -- one step later, as a panic, in a builder that cannot say what went wrong.
			smContext.SubPduSessLog.Errorw("ActivateTunnelAndPDR failed", "supi", createData.Supi, "error", err)
			txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("UPFDataPathError")

			return fmt.Errorf("DataPathError")
		}
		smContext.BPManager = smf_context.NewBPManager(createData.GetSupi())
	} else {
		// UE has no pre-config path.
		// Use default route
		smContext.SubPduSessLog.Infow("User-plane path: chosen by UPF selection (no pre-configured route)", smContext.LogFacts()...)
		defaultUPPath := smf_context.GetUserPlaneInformation().GetDefaultUserPlanePathByDNN(upfSelectionParams)
		defaultPath = smf_context.GenerateDataPath(defaultUPPath)
		if defaultPath != nil {
			defaultPath.IsDefaultPath = true
			smContext.Tunnel.AddDataPath(defaultPath)
			if err := ensureDataPathUpfAssociated(defaultPath); err != nil {
				smContext.SubPduSessLog.Errorw("PDU session setup: UPF association recovery failed", "error", err)
				txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("UPFDataPathError")
				return fmt.Errorf("DataPathError")
			}
			if err := defaultPath.ActivateTunnelAndPDR(smContext, 255); err != nil {
				smContext.SubPduSessLog.Errorw("PDU session setup: data path failed", "error", err)
				txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("UPFDataPathError")
				return fmt.Errorf("DataPathError")
			}
		}
	}

	if defaultPath == nil {
		smContext.ChangeState(smf_context.SmStateInit)
		smContext.SubCtxLog.Debugw("PDU session setup: SMContextState Change State", "sm_context_state", smContext.SMContextState.String())
		smContext.SubPduSessLog.Errorw("PDU session setup: data path not found for selection param", "upf_selection_params", upfSelectionParams.String())

		txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("InsufficientResourceSliceDnn")
		return fmt.Errorf("InsufficientResourceSliceDnn")
	}

	// AMF Selection for SMF -> AMF communication
	if problemDetails, err := consumer.SendNFDiscoveryServingAMF(smContext); err != nil {
		smContext.SubPduSessLog.Errorw("PDU session setup: send NF Discovery Serving AMF failed", "error", err)
		txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("AMFDiscoveryFailure")
		return fmt.Errorf("AmfError")
	} else if problemDetails != nil {
		smContext.SubPduSessLog.Warnw("PDU session setup: send NF Discovery Serving AMF Problem", "problem_details", tossilog.Text(problemDetails))
		txn.Rsp = smContext.GeneratePDUSessionEstablishmentReject("AMFDiscoveryFailure")
		return fmt.Errorf("AmfError")
	} else {
		smContext.SubPduSessLog.Infow("AMF found for the session", smContext.LogFacts()...)
	}

	smContext.RebuildCommunicationClient()

	response.SetJsonData(*smContext.BuildCreatedData())
	txn.Rsp = &httpwrapper.Response{
		Header: http.Header{
			"Location": {smContext.Ref},
		},
		Status: http.StatusCreated,
		Body:   response,
	}

	smContext.SubPduSessLog.Infow("PDU session context created", smContext.LogFacts()...)

	return nil
	// TODO: UECM registration
}

func HandlePDUSessionSMContextUpdate(eventData interface{}) error {
	txn := eventData.(*transaction.Transaction)
	smContext := txn.Ctxt.(*smf_context.SMContext)

	smContext.SubPduSessLog.Debugw("PDU session update: update received")
	smContext.SMLock.Lock()
	defer smContext.SMLock.Unlock()

	pfcpAction := &pfcpAction{}
	var response models.UpdateSmContext200Response
	response.SetJsonData(*models.NewSmContextUpdatedData())

	// N1 Msg Handling
	if err := HandleUpdateN1Msg(txn, &response, pfcpAction); err != nil {
		return err
	}

	pfcpParam := &pfcpParam{
		pdrList: []*smf_context.PDR{},
		farList: []*smf_context.FAR{},
		barList: []*smf_context.BAR{},
		qerList: []*smf_context.QER{},
	}

	// UP Cnx State handling
	if err := HandleUpCnxState(txn, &response, pfcpAction, pfcpParam); err != nil {
		return err
	}

	// N2 Msg Handling
	if err := HandleUpdateN2Msg(txn, &response, pfcpAction, pfcpParam); err != nil {
		return err
	}

	// Ho state handling
	if err := HandleUpdateHoState(txn, &response, pfcpAction, pfcpParam); err != nil {
		return err
	}

	// Cause handling
	if err := HandleUpdateCause(txn, &response, pfcpAction); err != nil {
		return err
	}

	var httpResponse *httpwrapper.Response
	// Check FSM and take corresponding action
	switch smContext.SMContextState {
	case smf_context.SmStatePfcpModify:

		smContext.SubCtxLog.Debugw("PDU session update: ctxt in PFCP Modification State")
		var err error

		// Initiate PFCP Delete
		if pfcpAction.sendPfcpDelete {
			smContext.SubPduSessLog.Infow("PDU session update: asking the UPF to delete the PFCP session")
			smContext.ChangeState(smf_context.SmStatePfcpRelease)
			smContext.SubCtxLog.Debugw("PDU session update: SMContextState Change State", "sm_context_state", smContext.SMContextState.String())

			// Initiate PFCP Release
			if err = SendPfcpSessionReleaseReq(smContext); err != nil {
				smContext.SubCtxLog.Errorw("Pfcp session release failed", "error", err)
			}

			// Change state to InactivePending
			smContext.ChangeState(smf_context.SmStateInActivePending)
			smContext.SubCtxLog.Debugw("PDU session update: SMContextState Change State", "sm_context_state", smContext.SMContextState.String())

			// Update response to success
			httpResponse = &httpwrapper.Response{
				Status: http.StatusOK,
				Body:   response,
			}
		} else if pfcpAction.sendPfcpModify {
			smContext.ChangeState(smf_context.SmStatePfcpModify)
			smContext.SubCtxLog.Debugw("PDU session update: SMContextState Change State", "sm_context_state", smContext.SMContextState.String())
			smContext.SubPduSessLog.Infow("PDU session update: asking the UPF to modify the PFCP session")

			// Initiate PFCP Modify
			if err = SendPfcpSessionModifyReq(smContext, pfcpParam); err != nil {
				// Modify failure
				smContext.SubCtxLog.Errorw("Pfcp session modify failed", "error", err)

				// Form Modify err rsp
				httpResponse = makePduCtxtModifyErrRsp(smContext, err.Error())

				/*
					// TODO: Add Ctxt cleanup if PFCP response is context not found,
					// just initiating PFCP session release will not help
						//PFCP Modify Err, initiate release
						SendPfcpSessionReleaseReq(smContext)

						//Change state to InactivePending
						smContext.ChangeState(smf_context.SmStateInActivePending)
						smContext.SubCtxLog.Debugw("PDU session update: SMContextState Change State", "sm_context_state", smContext.SMContextState.String())
				*/
			} else {
				// Modify Success
				httpResponse = &httpwrapper.Response{
					Status: http.StatusOK,
					Body:   response,
				}

				smContext.ChangeState(smf_context.SmStateActive)
				smContext.SubCtxLog.Debugw("SMContextState Change State", "sm_context_state", smContext.SMContextState.String())
			}
		}

	case smf_context.SmStateModify:
		smContext.SubCtxLog.Debugw("PDU session update: ctxt in Modification Pending")
		smContext.ChangeState(smf_context.SmStateActive)
		smContext.SubCtxLog.Debugw("PDU session update: SMContextState Change State", "sm_context_state", smContext.SMContextState.String())
		httpResponse = &httpwrapper.Response{
			Status: http.StatusOK,
			Body:   response,
		}
	case smf_context.SmStateInit, smf_context.SmStateInActivePending, smf_context.SmStateRelease:
		// SmStateRelease here means the N1 PDUSessionReleaseComplete handler or the N2
		// duplicate-session-ID handler above already removed the context
		// (RemoveSMContextLocked); the AMF still gets its 200 OK for this request.
		smContext.SubCtxLog.Debugw("PDU session update: ctxt in SmStateInit, SmStateInActivePending, SmStateRelease")
		httpResponse = &httpwrapper.Response{
			Status: http.StatusOK,
			Body:   response,
		}
	default:
		smContext.SubPduSessLog.Warnw("PDU session update in an unexpected state", "state", smContext.SMContextState)
		httpResponse = &httpwrapper.Response{
			Status: http.StatusOK,
			Body:   response,
		}
	}

	txn.Rsp = httpResponse
	return nil
}

func makePduCtxtModifyErrRsp(smContext *smf_context.SMContext, errStr string) *httpwrapper.Response {
	problemDetail := smferrors.NewExtProblemDetailsWithCause(errStr, http.StatusServiceUnavailable, errStr, "UPF_NOT_RESPONDING")
	var n1buf, n2buf []byte
	var err error
	if n1buf, err = smf_context.BuildGSMPDUSessionReleaseCommand(smContext); err != nil {
		smContext.SubPduSessLog.Errorw("PDU session update: build GSM PDUSessionReleaseCommand failed", "error", err)
	}

	if n2buf, err = smf_context.BuildPDUSessionResourceReleaseCommandTransfer(smContext); err != nil {
		smContext.SubPduSessLog.Errorw("PDU session update: build PDUSessionResourceReleaseCommandTransfer failed", "error", err)
	}

	tmpFile, err := util.CreatePayloadTempFile(n1buf)
	if err != nil {
		smContext.SubPduSessLog.Errorw("Make PDU ctxt modify err rsp failed", "error", err)
	}
	tmpFile1, err1 := util.CreatePayloadTempFile(n2buf)
	if err1 != nil {
		smContext.SubPduSessLog.Errorw("Make PDU ctxt modify err rsp failed", "error", err1)
	}
	jsonData := models.NewSmContextUpdateError(problemDetail)
	responseBody := models.NewUpdateSmContext400Response()
	if tmpFile != nil {
		jsonData.SetN1SmMsg(models.RefToBinaryData{ContentId: smf_context.PDU_SESS_REL_CMD})
		responseBody.SetBinaryDataN1SmMessage(tmpFile)
	}
	if tmpFile1 != nil {
		jsonData.SetN2SmInfo(models.RefToBinaryData{ContentId: smf_context.PDU_SESS_REL_CMD})
		jsonData.SetN2SmInfoType(models.N2SMINFOTYPE_PDU_RES_REL_CMD)
		responseBody.SetBinaryDataN2SmInformation(tmpFile1)
	}
	responseBody.SetJsonData(*jsonData)
	httpResponse := &httpwrapper.Response{
		Status: http.StatusServiceUnavailable,
		Body:   responseBody, // Depends on the reason why N4 fail
	}

	return httpResponse
}

/*
	func HandleNwInitiatedPduSessionRelease(smContextRef string) {
		smContext := smf_context.GetSMContext(smContextRef)
		PFCPResponseStatus := <-smContext.SBIPFCPCommunicationChan

		switch PFCPResponseStatus {
		case smf_context.SessionReleaseSuccess:
			smContext.SubCtxLog.Debugw("PDU session release: PFCP SessionReleaseSuccess")
			smContext.ChangeState(smf_context.SmStateInActivePending)
			smContext.SubCtxLog.Debugw("PDU session release: SMContextState Change State", "sm_context_state", smContext.SMContextState.String())
		//TODO: i will uncomment this
		//case smf_context.SessionReleaseTimeout:
		//	fallthrough
		case smf_context.SessionReleaseFailed:
			smContext.SubCtxLog.Debugw("PDU session release: PFCP SessionReleaseFailed")
			smContext.ChangeState(smf_context.SmStateInActivePending)
			smContext.SubCtxLog.Debugw("PDU session release: SMContextState Change State", "sm_context_state", smContext.SMContextState.String())
		}

		smf_context.RemoveSMContext(smContext.Ref)
	}
*/
func HandlePDUSessionSMContextRelease(eventData interface{}) error {
	txn := eventData.(*transaction.Transaction)
	body := txn.Req.(models.ReleaseSmContextRequest)
	smContext := txn.Ctxt.(*smf_context.SMContext)

	smContext.SMLock.Lock()
	defer smContext.SMLock.Unlock()

	smContext.SubPduSessLog.Infow("PDU session release: PDU Session SMContext Release received")

	// An NGAP cause means the release came up from the access network; otherwise the AMF decided it.
	releaseData, _ := body.GetJsonDataOk()
	if _, fromAN := releaseData.GetNgApCauseOk(); fromAN {
		smContext.SetReleaseTrigger(metrics.InitiatorAN, metrics.CauseNone)
	} else {
		smContext.SetReleaseTrigger(metrics.InitiatorNetwork, metrics.CauseNone)
	}

	// Send Policy delete
	metrics.IncrementSvcPcfMsgStats(smf_context.SMF_Self().NfInstanceID, string(svcmsgtypes.SmPolicyAssociationDelete), "Out", "", "")
	if httpStatus, err := consumer.SendSMPolicyAssociationDelete(smContext, &body); err != nil {
		metrics.IncrementSvcPcfMsgStats(smf_context.SMF_Self().NfInstanceID, string(svcmsgtypes.SmPolicyAssociationDelete), "In", http.StatusText(httpStatus), err.Error())
		smContext.SubCtxLog.Errorw("PDU session release: SM policy delete failed", "error", err)
	} else {
		metrics.IncrementSvcPcfMsgStats(smf_context.SMF_Self().NfInstanceID, string(svcmsgtypes.SmPolicyAssociationDelete), "In", http.StatusText(httpStatus), "")
		smContext.SubCtxLog.Infow("PDU session release: SM policy delete success with http status", "status", tossilog.Text(httpStatus))
	}

	// Release UE IP-Address
	err := smContext.ReleaseUeIpAddr()
	if err != nil {
		smContext.SubPduSessLog.Errorw("PDU session release: release UE IP address failed", "error", err)
	}

	// Initiate PFCP release
	smContext.ChangeState(smf_context.SmStatePfcpRelease)
	smContext.SubCtxLog.Debugw("PDU session release: SMContextState Change State", "sm_context_state", smContext.SMContextState.String())

	var httpResponse *httpwrapper.Response

	// Release User-plane
	drainPfcpResponse(smContext)
	if ok := releaseTunnel(smContext); !ok {
		// already released
		httpResponse = &httpwrapper.Response{
			Status: http.StatusNoContent,
			Body:   nil,
		}

		txn.Rsp = httpResponse
		// RemoveSMContextLocked, not RemoveSMContext, since SMLock is already held by this
		// function's deferred unlock above and the lock is not reentrant.
		smf_context.RemoveSMContextLocked(smContext)
		return nil
	}

	PFCPResponseStatus := awaitPfcpResponse(smContext, smf_context.SessionReleaseTimeout)

	switch PFCPResponseStatus {
	case smf_context.SessionReleaseSuccess:
		smContext.SubCtxLog.Debugw("PDU session release: PFCP SessionReleaseSuccess")
		smContext.ChangeState(smf_context.SmStatePfcpRelease)
		smContext.SubCtxLog.Debugw("PDU session release: SMContextState Change State", "sm_context_state", smContext.SMContextState.String())
		httpResponse = &httpwrapper.Response{
			Status: http.StatusNoContent,
			Body:   nil,
		}

	case smf_context.SessionReleaseTimeout:
		smContext.SubCtxLog.Debugw("PDU session release: PFCP SessionReleaseTimeout")
		smContext.ChangeState(smf_context.SmStateActive)
		httpResponse = &httpwrapper.Response{
			Status: int(http.StatusInternalServerError),
		}

	case smf_context.SessionReleaseFailed:
		// Update SmContext Request(N1 PDU Session Release Request)
		// Send PDU Session Release Reject
		smContext.SubCtxLog.Debugw("PDU session release: PFCP SessionReleaseFailed")
		problemDetail := smferrors.NewExtProblemDetailsSystemFailure()
		httpResponse = &httpwrapper.Response{
			Status: int(problemDetail.GetStatus()),
		}
		smContext.ChangeState(smf_context.SmStateActive)
		smContext.SubCtxLog.Debugw("PDU session release: SMContextState Change State", "sm_context_state", smContext.SMContextState.String())
		jsonData := models.NewSmContextUpdateError(problemDetail)
		errResponse := models.NewUpdateSmContext400Response()
		errResponse.SetJsonData(*jsonData)
		if buf, err := smf_context.BuildGSMPDUSessionReleaseReject(smContext); err != nil {
			smContext.SubPduSessLog.Errorw("PDU session release: build GSM PDUSessionReleaseReject failed", "error", err)
		} else {
			tmpFile, err := util.CreatePayloadTempFile(buf)
			if err != nil {
				smContext.SubPduSessLog.Errorw("PDU session SM context release failed", "error", err)
			} else {
				errResponse.SetBinaryDataN1SmMessage(tmpFile)
			}
		}

		if errResponse.HasBinaryDataN1SmMessage() {
			jd := errResponse.GetJsonData()
			jd.SetN1SmMsg(models.RefToBinaryData{ContentId: smf_context.PDU_SESS_REL_REJECT})
			errResponse.SetJsonData(jd)
		}
		httpResponse.Body = errResponse
	default:
		smContext.SubCtxLog.Warnw("PDU session release: The state shouldn't be", "pfcp_response_status", PFCPResponseStatus)

		smContext.SubCtxLog.Debugw("PDU session release: in case Unknown")
		problemDetail := smferrors.NewExtProblemDetailsSystemFailure()
		httpResponse = &httpwrapper.Response{
			Status: int(problemDetail.GetStatus()),
		}
		smContext.ChangeState(smf_context.SmStateActive)
		smContext.SubCtxLog.Debugw("PDU session release: SMContextState Change State", "sm_context_state", smContext.SMContextState.String())
		jsonData := models.NewSmContextUpdateError(problemDetail)
		errResponse := models.NewUpdateSmContext400Response()
		errResponse.SetJsonData(*jsonData)
		if buf, err := smf_context.BuildGSMPDUSessionReleaseReject(smContext); err != nil {
			smContext.SubPduSessLog.Errorw("PDU session release: build GSM PDUSessionReleaseReject failed", "error", err)
		} else {
			tmpFile, err := util.CreatePayloadTempFile(buf)
			if err != nil {
				smContext.SubPduSessLog.Errorw("PDU session SM context release failed", "error", err)
			} else {
				errResponse.SetBinaryDataN1SmMessage(tmpFile)
			}
		}

		if errResponse.HasBinaryDataN1SmMessage() {
			jd := errResponse.GetJsonData()
			jd.SetN1SmMsg(models.RefToBinaryData{ContentId: smf_context.PDU_SESS_REL_REJECT})
			errResponse.SetJsonData(jd)
		}
		httpResponse.Body = errResponse
	}

	txn.Rsp = httpResponse
	if PFCPResponseStatus == smf_context.SessionReleaseSuccess {
		// RemoveSMContextLocked, not RemoveSMContext, since SMLock is already held by this
		// function's deferred unlock above and the lock is not reentrant.
		smf_context.RemoveSMContextLocked(smContext)
	}

	return nil
}

func releaseTunnel(smContext *smf_context.SMContext) bool {
	if smContext.Tunnel == nil {
		smContext.SubPduSessLog.Warnw("ReleaseTunnel, pfcp tunnel already released")
		return false
	}
	deletedPFCPNode := make(map[string]bool)
	smContext.PendingUPF = make(smf_context.PendingUPF)
	for _, dataPath := range smContext.Tunnel.DataPathPool {
		dataPath.DeactivateTunnelAndPDR(smContext)
		for curDataPathNode := dataPath.FirstDPNode; curDataPathNode != nil; curDataPathNode = curDataPathNode.Next() {
			curUPFID, err := curDataPathNode.GetUPFID()
			if err != nil {
				smContext.SubPduSessLog.Errorw("Release tunnel failed", "error", err)
				continue
			}
			if _, exist := deletedPFCPNode[curUPFID]; !exist {
				err := pfcp_message.SendPfcpSessionDeletionRequest(curDataPathNode.UPF.NodeID, smContext, curDataPathNode.UPF.Port)
				if err != nil {
					smContext.SubPduSessLog.Errorw("ReleaseTunnel, send PFCP session deletion request failed", "error", err)
				}
				deletedPFCPNode[curUPFID] = true
				smContext.PendingUPF[curDataPathNode.GetNodeIP()] = true
			}
		}
	}
	smContext.Tunnel = nil
	return true
}

func SendPduSessN1N2Transfer(smContext *smf_context.SMContext, success bool) error {
	// N1N2 Request towards AMF
	n1n2Request := models.NewN1N2MessageTransferRequest()
	defer util.CleanupMultipartTempFiles(n1n2Request)

	// N2 Container Info
	n2InfoContent := models.NewN2InfoContent(models.RefToBinaryData{ContentId: n2SmInformationContentID})
	n2InfoContent.SetNgapIeType(models.NGAPIETYPE_PDU_RES_SETUP_REQ)
	smInfo := models.NewN2SmInformation(smContext.PDUSessionID)
	smInfo.SetN2InfoContent(*n2InfoContent)
	if smContext.Snssai != nil {
		smInfo.SetSNssai(*smContext.Snssai)
	}
	n2InfoContainer := models.NewN2InfoContainer(models.N2INFORMATIONCLASS_SM)
	n2InfoContainer.SetSmInfo(*smInfo)

	// N1 Container Info
	n1MsgContainer := models.NewN1MessageContainer("SM", models.RefToBinaryData{ContentId: "GSM_NAS"})

	// N1N2 Json Data
	jsonData := models.NewN1N2MessageTransferReqData()
	jsonData.SetPduSessionId(smContext.PDUSessionID)
	n1n2Request.SetJsonData(*jsonData)

	if success {
		if smNasBuf, err := smf_context.BuildGSMPDUSessionEstablishmentAccept(smContext); err != nil {
			logger.PduSessLog.Errorw("Build GSM PDUSessionEstablishmentAccept failed", "error", err)
		} else {
			tmpFile, err := util.CreatePayloadTempFile(smNasBuf)
			if err != nil {
				smContext.SubPduSessLog.Errorw("Send PDU sess N1N2 transfer failed", "error", err)
			} else {
				n1n2Request.SetBinaryDataN1Message(tmpFile)
				jsonData := n1n2Request.GetJsonData()
				jsonData.SetN1MessageContainer(*n1MsgContainer)
				n1n2Request.SetJsonData(jsonData)
			}
		}

		if n2Pdu, err := smf_context.BuildPDUSessionResourceSetupRequestTransfer(smContext); err != nil {
			logger.PduSessLog.Errorw("Build PDUSessionResourceSetupRequestTransfer failed", "error", err)
		} else {
			tmpFile, err := util.CreatePayloadTempFile(n2Pdu)
			if err != nil {
				smContext.SubPduSessLog.Errorw("Send PDU sess N1N2 transfer failed", "error", err)
			} else {
				n1n2Request.SetBinaryDataN2Information(tmpFile)
				jsonData := n1n2Request.GetJsonData()
				jsonData.SetN2InfoContainer(*n2InfoContainer)
				n1n2Request.SetJsonData(jsonData)
			}
		}
	} else {
		if smNasBuf, err := smf_context.BuildGSMPDUSessionEstablishmentReject(smContext,
			nasMessage.Cause5GSMRequestRejectedUnspecified); err != nil {
			logger.PduSessLog.Errorw("Build GSM PDUSessionEstablishmentReject failed", "error", err)
		} else {
			tmpFile, err := util.CreatePayloadTempFile(smNasBuf)
			if err != nil {
				smContext.SubPduSessLog.Errorw("Send PDU sess N1N2 transfer failed", "error", err)
			} else {
				n1n2Request.SetBinaryDataN1Message(tmpFile)
				jsonData := n1n2Request.GetJsonData()
				jsonData.SetN1MessageContainer(*n1MsgContainer)
				n1n2Request.SetJsonData(jsonData)
			}
		}
	}

	smContext.SubPduSessLog.Infow("N1N2 transfer initiated")
	// Hold SMLock across the transfer: AMF re-discovery may mutate
	// AMFProfile/ServingNfId/CommunicationClient, which must not race with other
	// SMContext users. Released before CommitSmPolicyDecision, which locks itself.
	smContext.SMLock.Lock()
	rspData, err := consumer.SendN1N2TransferWithRediscovery(context.Background(), smContext, n1n2Request)
	recordEstablishmentTransferOutcome(smContext, success, rspData, err)
	smContext.SMLock.Unlock()
	if err != nil {
		smContext.SubPfcpLog.Warnw("Send N1N2Transfer failed", "error", err)
		err = smContext.CommitSmPolicyDecision(false)
		if err != nil {
			smContext.SubPfcpLog.Errorw("CommitSmPolicyDecision failed", "error", err)
		}
		return err
	}
	if rspData.GetCause() == models.N1N2MESSAGETRANSFERCAUSE_N1_MSG_NOT_TRANSFERRED {
		smContext.SubPfcpLog.Errorw("N1N2MessageTransfer failure", "cause", tossilog.Text(rspData.GetCause()))
		err = smContext.CommitSmPolicyDecision(false)
		if err != nil {
			smContext.SubPfcpLog.Errorw("CommitSmPolicyDecision failed", "error", err)
		}
		return fmt.Errorf("N1N2MessageTransfer failure, %v", rspData.GetCause())
	}

	err = smContext.CommitSmPolicyDecision(true)
	if err != nil {
		smContext.SubPfcpLog.Errorw("CommitSmPolicyDecision failed", "error", err)
	}
	smContext.SubPduSessLog.Infow("N1N2 Transfer completed")
	return nil
}

// recordEstablishmentTransferOutcome counts the establishment outcome carried by the N1N2 transfer
// SendPduSessN1N2Transfer just made. An accept counts only once the AMF has taken it, since that
// is what moves the session to SmStateActive; an accept the AMF did not take leaves the session
// short of active and is counted as a reject with an internal cause. A reject is counted with the
// 5GSM cause it carries whether or not it reached the UE. The caller holds SMLock.
func recordEstablishmentTransferOutcome(smContext *smf_context.SMContext, success bool,
	rspData *models.N1N2MessageTransferRspData, err error,
) {
	if !success {
		smContext.RecordEstablishmentReject(metrics.Gsm5GSMCauseName(nasMessage.Cause5GSMRequestRejectedUnspecified))
		return
	}
	if err != nil || rspData.GetCause() == models.N1N2MESSAGETRANSFERCAUSE_N1_MSG_NOT_TRANSFERRED {
		smContext.RecordEstablishmentReject(metrics.CauseN1N2TransferFailed)
		return
	}
	smContext.RecordEstablishmentAccept()
}

func HandlePduSessN1N2TransFailInd(eventData interface{}) error {
	txn := eventData.(*transaction.Transaction)
	smContext := txn.Ctxt.(*smf_context.SMContext)

	smContext.SubPduSessLog.Infow("In HandlePduSessN1N2TransFailInd, N1N2 Transfer Failure Notification received")

	var httpResponse *httpwrapper.Response

	// Set only once a modification is actually on its way to the UPF: every path that
	// does not send one must answer the notification instead of waiting for a response
	// that cannot come.
	awaitingModification := false

	pdrList := []*smf_context.PDR{}
	farList := []*smf_context.FAR{}
	qerList := []*smf_context.QER{}
	barList := []*smf_context.BAR{}

	if smContext.Tunnel != nil {
		for _, dataPath := range smContext.Tunnel.DataPathPool {
			ANUPF := dataPath.FirstDPNode
			for _, DLPDR := range ANUPF.DownLinkTunnel.PDR {
				if DLPDR == nil {
					smContext.SubPduSessLog.Errorw("AN Release Error")
					return fmt.Errorf("AN Release Error")
				} else {
					DLPDR.FAR.ApplyAction = smf_context.ApplyAction{Buff: false, Drop: true, Dupl: false, Forw: false, Nocp: false}
					DLPDR.FAR.State = smf_context.RULE_UPDATE
					farList = append(farList, DLPDR.FAR)
				}
			}
		}

		defaultPath := smContext.Tunnel.DataPathPool.GetDefaultPath()
		ANUPF := defaultPath.FirstDPNode

		// Await only the UPF this actually sends to. Marking one entry per data path
		// while sending a single modification means the response handlers -- which
		// signal only once PendingUPF is empty -- never signal for a session with more
		// than one path, and the wait below does not end. The rules of the other paths
		// are still in farList, as they were before: that they go to one UPF is a
		// separate defect, and pretending to await answers that were never asked for
		// does not fix it.
		smContext.PendingUPF = make(smf_context.PendingUPF)
		smContext.PendingUPF[ANUPF.GetNodeIP()] = true

		// The response handler only signals SBIPFCPCommunicationChan while the context
		// is in this state. Without the transition the modification was answered, the
		// signal was never sent, and the wait below never ended.
		stateBeforeModify := smContext.SMContextState
		smContext.ChangeState(smf_context.SmStatePfcpModify)

		// Sending PFCP modification with flag set to DROP the packets.
		drainPfcpResponse(smContext)
		err := pfcp_message.SendPfcpSessionModificationRequest(ANUPF.UPF.NodeID, smContext, pdrList, farList, barList, qerList, nil, nil, nil, ANUPF.UPF.Port)
		if err != nil {
			smContext.SubPduSessLog.Errorw("Pfcp Session Modification Request failed", "error", err)

			abandonPendingModify(smContext, stateBeforeModify)
		} else {
			awaitingModification = true
		}
	}

	if !awaitingModification {
		// Nothing was sent, so nothing will arrive. Waiting anyway left the AMF's
		// notification unanswered until its client gave up after 30 s, and left a reader
		// parked on a channel of depth one that belongs to this session: the next
		// modification, release or activation for it would have its response consumed
		// here and its own waiter would hang instead.
		smContext.SubPduSessLog.Infow("No PFCP modification was sent, answering the notification without waiting")
		txn.Rsp = &httpwrapper.Response{Status: http.StatusNoContent}

		return nil
	}

	// Listening PFCP modification response.
	PFCPResponseStatus := awaitPfcpResponse(smContext, smf_context.SessionUpdateTimeout)

	httpResponse = HandlePFCPResponse(smContext, PFCPResponseStatus)
	txn.Rsp = httpResponse
	return nil
}

// abandonPendingModify undoes the bookkeeping for a modification that was never sent.
//
// Both halves matter and they have to stay together, which is why they are one function.
// Leaving the state at PfcpModify strands the session for every later operation that expects
// to find it settled. Leaving the pending entry is worse and less obvious: the handover path
// merges into whatever PendingUPF already holds rather than replacing it
// (collectHoFARsForPFCPModify in n1n2_data_handler.go), and the response handlers signal
// SBIPFCPCommunicationChan only once the map is empty. An entry for a request that was never
// sent is deleted by no answer, so the next operation to wait on that channel waits for good --
// the indefinite wait this change exists to remove, reintroduced through its own failure path.
func abandonPendingModify(smContext *smf_context.SMContext, previous smf_context.SMContextState) {
	smContext.ChangeState(previous)
	smContext.PendingUPF = make(smf_context.PendingUPF)
}

// Handles PFCP response depending upon response cause recevied.
func HandlePFCPResponse(smContext *smf_context.SMContext,
	PFCPResponseStatus smf_context.PFCPSessionResponseStatus,
) *httpwrapper.Response {
	smContext.SubPfcpLog.Debugw("In HandlePFCPResponse")
	var httpResponse *httpwrapper.Response

	switch PFCPResponseStatus {
	case smf_context.SessionUpdateSuccess:
		smContext.SubCtxLog.Debugw("PDU session update: PFCP Session Update Success")
		smContext.ChangeState(smf_context.SmStateActive)
		smContext.SubCtxLog.Debugw("SMContextState Change State", "sm_context_state", smContext.SMContextState.String())
		httpResponse = &httpwrapper.Response{
			Status: http.StatusNoContent,
			Body:   nil,
		}
	case smf_context.SessionUpdateFailed:
		smContext.SubCtxLog.Debugw("PDU session update: PFCP Session Update Failed")
		smContext.ChangeState(smf_context.SmStateActive)
		smContext.SubCtxLog.Debugw("PDU session update: SMContextState Change State", "sm_context_state", smContext.SMContextState.String())
		// It is just a template
		jsonData := models.NewSmContextUpdateError(smferrors.N1SmError)
		errBody := models.NewUpdateSmContext400Response()
		errBody.SetJsonData(*jsonData)
		httpResponse = &httpwrapper.Response{
			Status: http.StatusForbidden,
			Body:   errBody, // Depends on the reason why N4 fail
		}
	case smf_context.SessionUpdateTimeout:
		smContext.SubCtxLog.Debugw("PDU session update: PFCP Session Modification Timeout")

		problemDetail := smferrors.NewExtProblemDetailsWithCause("PFCP Session Mod Timeout", http.StatusGatewayTimeout, "PFCP Session Modification Timeout", "UPF_NOT_RESPONDING")
		var n1buf, n2buf []byte
		var err error
		if n1buf, err = smf_context.BuildGSMPDUSessionReleaseCommand(smContext); err != nil {
			smContext.SubPduSessLog.Errorw("PDU session update: build GSM PDUSessionReleaseCommand failed", "error", err)
		}

		if n2buf, err = smf_context.BuildPDUSessionResourceReleaseCommandTransfer(smContext); err != nil {
			smContext.SubPduSessLog.Errorw("PDU session update: build PDUSessionResourceReleaseCommandTransfer failed", "error", err)
		}

		smContext.ChangeState(smf_context.SmStatePfcpModify)
		smContext.SubCtxLog.Debugw("PDU session update: SMContextState Change State", "sm_context_state", smContext.SMContextState.String())

		tmpFile, err := util.CreatePayloadTempFile(n1buf)
		if err != nil {
			smContext.SubPduSessLog.Errorw("PFCP response failed", "error", err)
		}
		tmpFile1, err1 := util.CreatePayloadTempFile(n2buf)
		if err1 != nil {
			smContext.SubPduSessLog.Errorw("PFCP response failed", "error", err1)
		}
		jsonData := models.NewSmContextUpdateError(problemDetail)
		responseBody := models.NewUpdateSmContext400Response()
		if tmpFile != nil {
			jsonData.SetN1SmMsg(models.RefToBinaryData{ContentId: smf_context.PDU_SESS_REL_CMD})
			responseBody.SetBinaryDataN1SmMessage(tmpFile)
		}
		if tmpFile1 != nil {
			jsonData.SetN2SmInfo(models.RefToBinaryData{ContentId: smf_context.PDU_SESS_REL_CMD})
			jsonData.SetN2SmInfoType(models.N2SMINFOTYPE_PDU_RES_REL_CMD)
			responseBody.SetBinaryDataN2SmInformation(tmpFile1)
		}
		responseBody.SetJsonData(*jsonData)

		httpResponse = &httpwrapper.Response{
			Status: http.StatusGatewayTimeout,
			Body:   responseBody, // Depends on the reason why N4 fail
		}

		err = SendPfcpSessionReleaseReq(smContext)
		if err != nil {
			smContext.SubCtxLog.Errorw("Pfcp session release failed", "error", err)
		}

	default:
		smContext.SubPduSessLog.Warnw("PDU session update in an unexpected state", "state", smContext.SMContextState)
		httpResponse = &httpwrapper.Response{
			Status: http.StatusNoContent,
			Body:   nil,
		}
	}

	smContext.SubPfcpLog.Debugw("Out HandlePFCPResponse")
	return httpResponse
}
