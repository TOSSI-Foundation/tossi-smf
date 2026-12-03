// SPDX-FileCopyrightText: 2022-present Intel Corporation
// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package fsm

import (
	"fmt"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"net/http"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/Tossi-libs/util/httpwrapper"
	smf_context "github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/factory"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
	"github.com/TOSSI-Foundation/tossi-smf/msgtypes/svcmsgtypes"
	"github.com/TOSSI-Foundation/tossi-smf/producer"
	"github.com/TOSSI-Foundation/tossi-smf/smferrors"
	"github.com/TOSSI-Foundation/tossi-smf/transaction"
)

func (SmfTxnFsm) TxnInit(txn *transaction.Transaction) (transaction.TxnEvent, error) {
	txn.TxnFsmLog.Debugw("Handle event", "txn_event_init", transaction.TxnEventInit.String())
	return transaction.TxnEventDecode, nil
}

func (SmfTxnFsm) TxnDecode(txn *transaction.Transaction) (transaction.TxnEvent, error) {
	return transaction.TxnEventLoadCtxt, nil
}

func (SmfTxnFsm) TxnLoadCtxt(txn *transaction.Transaction) (transaction.TxnEvent, error) {
	switch txn.MsgType {
	case svcmsgtypes.CreateSmContext:
		req := txn.Req.(models.PostSmContextsRequest)
		createData, _ := req.GetJsonDataOk()
		if smCtxtRef, err := smf_context.ResolveRef(createData.GetSupi(), createData.GetPduSessionId()); err == nil {
			// Previous context exist
			err := producer.HandlePduSessionContextReplacement(smCtxtRef)
			if err != nil {
				txn.TxnFsmLog.Errorw("Handle event, next-event failed", "txn_event_load_ctxt", transaction.TxnEventLoadCtxt.String(), "txn_event_failure", transaction.TxnEventFailure.String(), "error", err)
			}
		}
		// Create fresh context
		txn.Ctxt = smf_context.NewSMContext(createData.GetSupi(), createData.GetPduSessionId())
		CtxtKey, err := smf_context.ResolveRef(createData.GetSupi(), createData.GetPduSessionId())
		if err != nil {
			txn.TxnFsmLog.Errorw("Handle event, next-event failed", "txn_event_load_ctxt", transaction.TxnEventLoadCtxt.String(), "txn_event_failure", transaction.TxnEventFailure.String(), "error", err)
		}
		txn.CtxtKey = CtxtKey
	case svcmsgtypes.UpdateSmContext:
		fallthrough
	case svcmsgtypes.ReleaseSmContext:
		fallthrough
	case svcmsgtypes.SmPolicyUpdateNotification:
		txn.Ctxt = smf_context.GetSMContext(txn.CtxtKey)

	case svcmsgtypes.PfcpSessCreate:
		fallthrough
		// txn.Ctxt = smf_context.GetSMContext(txn.CtxtKey)
	case svcmsgtypes.N1N2MessageTransfer:
		// Pre-loaded- No action
	case svcmsgtypes.PfcpSessCreateFailure:
		// Pre-loaded- No action
	case svcmsgtypes.N1N2MessageTransferFailureNotification:
		txn.Ctxt = smf_context.GetSMContext(txn.CtxtKey)
	default:
		txn.TxnFsmLog.Errorw("Handle event, next-event, unknown msgtype", "txn_event_load_ctxt", transaction.TxnEventLoadCtxt.String(), "txn_event_failure", transaction.TxnEventFailure.String(), "msg_type", tossilog.Text(txn.MsgType))
		return transaction.TxnEventFailure, fmt.Errorf("invalid Msg to load Txn")
	}

	if txn.Ctxt.(*smf_context.SMContext) == nil {
		txn.TxnFsmLog.Errorw("Handle event not found", "txn_event_load_ctxt", transaction.TxnEventLoadCtxt.String(), "ctxt_key", tossilog.Text(txn.CtxtKey))
		return transaction.TxnEventFailure, fmt.Errorf("ctxt not found")
	}

	return transaction.TxnEventCtxtPost, nil
}

func (SmfTxnFsm) TxnCtxtPost(txn *transaction.Transaction) (transaction.TxnEvent, error) {
	smContext := txn.Ctxt.(*smf_context.SMContext)

	// Lock the bus before modifying
	smContext.SMTxnBusLock.Lock()
	defer smContext.SMTxnBusLock.Unlock()

	// If already Active Txn running then post it to SMF Txn Bus
	if smContext.ActiveTxn != nil {
		smContext.TxnBus = smContext.TxnBus.AddTxn(txn)

		// Txn has been posted and shall be scheduled later
		txn.TxnFsmLog.Debugw("Event, next-event, txn queued", "txn_event_ctxt_post", transaction.TxnEventCtxtPost.String(), "txn_event_exit", transaction.TxnEventExit.String())
		return transaction.TxnEventQueue, nil
	}

	// No other Txn running, lets proceed with current Txn

	return transaction.TxnEventRun, nil
}

func (SmfTxnFsm) TxnCtxtRun(txn *transaction.Transaction) (transaction.TxnEvent, error) {
	smContext := txn.Ctxt.(*smf_context.SMContext)

	// There shouldn't be any active Txn if current Txn has reached to Run state
	// Probably, abort it
	smContext.SMTxnBusLock.Lock()
	defer smContext.SMTxnBusLock.Unlock()

	if smContext.ActiveTxn != nil {
		logger.TxnFsmLog.Errorw("Active transaction not completed", "active_txn", tossilog.Text(smContext.ActiveTxn))
	}

	// make current txn as Active now, move it to processing
	smContext.ActiveTxn = txn
	return transaction.TxnEventProcess, nil
}

func (SmfTxnFsm) TxnProcess(txn *transaction.Transaction) (transaction.TxnEvent, error) {
	smContext := txn.Ctxt.(*smf_context.SMContext)
	if smContext == nil {
		txn.TxnFsmLog.Errorw("Event, next-event, SM context invalid", "txn_event_process", transaction.TxnEventProcess.String(), "txn_event_failure", transaction.TxnEventFailure.String())
		return transaction.TxnEventFailure, fmt.Errorf("TxnProcess, invalid SM Ctxt")
	}

	var event SmEvent

	if factory.SmfConfig.Configuration.EnableDbStore {
		smContextPool := smf_context.GetSmContextPool()
		if _, ok := smContextPool.Load(smContext.Ref); !ok {
			smf_context.StoreSmContextPool(smContext)
		}
	}

	switch txn.MsgType {
	case svcmsgtypes.CreateSmContext:
		event = SmEventPduSessCreate
	case svcmsgtypes.UpdateSmContext:
		event = SmEventPduSessModify
		// req := txn.Req.(models.UpdateSmContextRequest)
	case svcmsgtypes.ReleaseSmContext:
		event = SmEventPduSessRelease
	case svcmsgtypes.PfcpSessCreate:
		event = SmEventPfcpSessCreate
	case svcmsgtypes.PfcpSessCreateFailure:
		event = SmEventPfcpSessCreateFailure
	case svcmsgtypes.N1N2MessageTransfer:
		event = SmEventPduSessN1N2Transfer
	case svcmsgtypes.N1N2MessageTransferFailureNotification:
		event = SmEventPduSessN1N2TransferFailureIndication
	case svcmsgtypes.SmPolicyUpdateNotification:
		event = SmEventPolicyUpdateNotify
	default:
		event = SmEventInvalid
	}

	eventData := SmEventData{Txn: txn}

	if err := HandleEvent(smContext, event, eventData); err != nil {
		smContext.SubFsmLog.Errorw("Handle event failed", "txn_event_process", transaction.TxnEventProcess.String(), "error", err)
		return transaction.TxnEventFailure, err
	}
	return transaction.TxnEventSuccess, nil
}

func (SmfTxnFsm) TxnSuccess(txn *transaction.Transaction) (transaction.TxnEvent, error) {
	switch txn.MsgType {
	case svcmsgtypes.PfcpSessCreate:

		nextTxn := transaction.NewTransaction(nil, nil, svcmsgtypes.N1N2MessageTransfer)
		nextTxn.Ctxt = txn.Ctxt
		smContext := txn.Ctxt.(*smf_context.SMContext)
		smContext.SMTxnBusLock.Lock()
		smContext.TxnBus = smContext.TxnBus.AddTxn(nextTxn)
		smContext.SMTxnBusLock.Unlock()
		go func(nextTxn *transaction.Transaction) {
			// Initiate N1N2 Transfer

			// nextTxn.StartTxnLifeCycle(SmfTxnFsmHandle)
			<-nextTxn.Status
		}(nextTxn)
	}

	// put Success Rsp
	txn.Status <- true
	return transaction.TxnEventSave, nil
}

func (SmfTxnFsm) TxnFailure(txn *transaction.Transaction) (transaction.TxnEvent, error) {
	// Put Failure Rsp
	switch txn.MsgType {
	case svcmsgtypes.PfcpSessCreate:
		if txn.Ctxt != nil && txn.Ctxt.(*smf_context.SMContext).SMContextState == smf_context.SmStatePfcpCreatePending {
			nextTxn := transaction.NewTransaction(nil, nil, svcmsgtypes.PfcpSessCreateFailure)
			nextTxn.Ctxt = txn.Ctxt
			smContext := txn.Ctxt.(*smf_context.SMContext)
			smContext.SMTxnBusLock.Lock()
			smContext.TxnBus = smContext.TxnBus.AddTxn(nextTxn)
			smContext.SMTxnBusLock.Unlock()
			go func(nextTxn *transaction.Transaction) {
				// Initiate N1N2 Transfer

				// nextTxn.StartTxnLifeCycle(SmfTxnFsmHandle)
				<-nextTxn.Status
			}(nextTxn)
		}

	case svcmsgtypes.UpdateSmContext:
		if txn.Ctxt == nil {
			logger.PduSessLog.Warnw("PDUSessionSMContextUpdate is not found", "sm_context", txn.CtxtKey)

			jsonData := models.NewSmContextUpdateError(smferrors.SMContextNotFound)
			jsonData.SetUpCnxState(models.UPCNXSTATE_DEACTIVATED)
			errBody := models.NewUpdateSmContext400Response()
			errBody.SetJsonData(*jsonData)
			httpResponse := &httpwrapper.Response{
				Header: nil,
				Status: http.StatusNotFound,
				Body:   errBody,
			}
			txn.Rsp = httpResponse
		}

	case svcmsgtypes.ReleaseSmContext:
		if txn.Ctxt == nil {
			logger.PduSessLog.Warnw("PDUSessionSMContextRelease is not found", "pdu_session_sm_context_release", txn.CtxtKey)

			// 4xx/5xx Error not defined in spec 29502 for Release SM ctxt error
			// Send Not Found
			httpResponse := &httpwrapper.Response{
				Header: nil,
				Status: http.StatusNotFound,

				Body: &models.ProblemDetails{
					Type:   openapi.PtrString("Resource Not Found"),
					Title:  openapi.PtrString("SMContext Ref is not found"),
					Status: openapi.PtrInt32(http.StatusNotFound),
				},
			}
			txn.Rsp = httpResponse
		}
	}
	txn.Status <- false
	return transaction.TxnEventEnd, nil
}

func (SmfTxnFsm) TxnAbort(txn *transaction.Transaction) (transaction.TxnEvent, error) {
	return transaction.TxnEventEnd, nil
}

func (SmfTxnFsm) TxnSave(txn *transaction.Transaction) (transaction.TxnEvent, error) {
	if factory.SmfConfig.Configuration.EnableDbStore {
		smContext := txn.Ctxt.(*smf_context.SMContext)
		// Serialize while locked, write to MongoDB asynchronously. AsyncStoreSmContextInDB
		// itself skips the write under lock if RemoveSMContext has released this context, so
		// the check and the enqueue can't race with RemoveSMContext's own locked delete.
		// txn.Status was already sent in TxnSuccess, so the HTTP response has already
		// been returned; the DB write does not need to be on the critical path.
		smf_context.AsyncStoreSmContextInDB(smContext)
	}
	return transaction.TxnEventEnd, nil
}

func (SmfTxnFsm) TxnTimeout(txn *transaction.Transaction) (transaction.TxnEvent, error) {
	return transaction.TxnEventEnd, nil
}

func (SmfTxnFsm) TxnCollision(txn *transaction.Transaction) (transaction.TxnEvent, error) {
	return transaction.TxnEventEnd, nil
}

func (SmfTxnFsm) TxnEnd(txn *transaction.Transaction) (transaction.TxnEvent, error) {
	txn.TransactionEnd()

	smContext := txn.Ctxt.(*smf_context.SMContext)
	if smContext == nil {
		return transaction.TxnEventExit, nil
	}

	// Lock txnbus to access
	smContext.SMTxnBusLock.Lock()
	defer smContext.SMTxnBusLock.Unlock()

	// Reset Active Txn
	smContext.ActiveTxn = nil

	var nextTxn *transaction.Transaction
	// Active Txn is over, now Pull out head Txn and Run it
	if len(smContext.TxnBus) > 0 {
		nextTxn, smContext.TxnBus = smContext.TxnBus.PopTxn()
		txn.NextTxn = nextTxn
		return transaction.TxnEventRun, nil
	}

	return transaction.TxnEventExit, nil
}

/// Suggestions
//1. Global pipeline for txns
//2. Memory alloc pool for txns
