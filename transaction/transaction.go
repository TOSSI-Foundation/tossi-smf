// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
//
// SPDX-License-Identifier: Apache-2.0

package transaction

import (
	"fmt"
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"runtime/debug"
	"sync/atomic"
	"time"

	"github.com/TOSSI-Foundation/tossi-smf/logger"
	"github.com/TOSSI-Foundation/tossi-smf/msgtypes/svcmsgtypes"
	"go.uber.org/zap"
)

type Transaction struct {
	startTime, endTime time.Time
	Req                any
	Rsp                any
	Ctxt               any
	CtxtKey            string
	Err                error
	Status             chan bool
	NextTxn            *Transaction
	TxnFsmLog          *zap.SugaredLogger
	MsgType            svcmsgtypes.SmfMsgType
	TxnId              uint32
	Priority           uint32
}

func (t *Transaction) initLogTags() {
	t.TxnFsmLog = logger.TxnFsmLog.With("txnid", t.TxnId, "txntype", string(t.MsgType), "ctxtkey", t.CtxtKey)
}

type TxnEvent uint

const (
	TxnEventInit TxnEvent = iota
	TxnEventDecode
	TxnEventLoadCtxt
	TxnEventCtxtPost
	TxnEventRun
	TxnEventProcess
	TxnEventSuccess
	TxnEventFailure
	TxnEventTimeout
	TxnEventAbort
	TxnEventSave
	TxnEventCollision
	TxnEventQueue
	TxnEventEnd
	TxnEventExit
)

func (e TxnEvent) String() string {
	switch e {
	case TxnEventInit:
		return "TxnEventInit"
	case TxnEventDecode:
		return "TxnEventDecode"
	case TxnEventLoadCtxt:
		return "TxnEventLoadCtxt"
	case TxnEventCtxtPost:
		return "TxnEventPost"
	case TxnEventRun:
		return "TxnEventRun"
	case TxnEventProcess:
		return "TxnEventProcess"
	case TxnEventSuccess:
		return "TxnEventSuccess"
	case TxnEventFailure:
		return "TxnEventFailure"
	case TxnEventTimeout:
		return "TxnEventTimeout"
	case TxnEventAbort:
		return "TxnEventAbort"
	case TxnEventSave:
		return "TxnEventSave"
	case TxnEventCollision:
		return "TxnEventCollision"
	case TxnEventQueue:
		return "TxnEventQueue"
	case TxnEventEnd:
		return "TxnEventEnd"
	case TxnEventExit:
		return "TxnEventExit"
	default:
		return "TxnEventInvalid"
	}
}

var TxnId uint32

func getNewTxnId() uint32 {
	atomic.AddUint32(&TxnId, 1)
	return TxnId
}

func NewTransaction(req, rsp any, msgType svcmsgtypes.SmfMsgType) *Transaction {
	t := &Transaction{
		Req:       req,
		Rsp:       rsp,
		MsgType:   msgType,
		startTime: time.Now(),
		TxnId:     getNewTxnId(),
		Status:    make(chan bool, 1),
	}

	t.initLogTags()
	t.TxnFsmLog.Debugw("New txn created")
	return t
}

// StartTime returns when the transaction was created, which for a request from the AMF is when
// the request was received.
func (t *Transaction) StartTime() time.Time {
	return t.startTime
}

func (t *Transaction) TransactionEnd() {
	t.endTime = time.Now()
	t.TxnFsmLog.Infow("Txn ended, execution time", "end_time", tossilog.Text(t.endTime.Sub(t.startTime)))
}

type TxnBus []*Transaction

func (txnBus TxnBus) AddTxn(t *Transaction) TxnBus {
	// TODO: Keep Txn Bus Priority sorted
	txnBus = append(txnBus, t)
	return txnBus
}

func (txnBus TxnBus) PopTxn() (*Transaction, TxnBus) {
	if len(txnBus) != 0 {
		txn := txnBus[0]
		txnBus = txnBus[1:]
		return txn, txnBus
	}
	return nil, txnBus
}

type txnFsm interface {
	TxnInit(t *Transaction) (TxnEvent, error)
	TxnDecode(t *Transaction) (TxnEvent, error)
	TxnLoadCtxt(t *Transaction) (TxnEvent, error)
	TxnCtxtPost(t *Transaction) (TxnEvent, error)
	TxnCtxtRun(t *Transaction) (TxnEvent, error)
	TxnProcess(t *Transaction) (TxnEvent, error)
	TxnSuccess(t *Transaction) (TxnEvent, error)
	TxnFailure(t *Transaction) (TxnEvent, error)
	TxnAbort(t *Transaction) (TxnEvent, error)
	TxnSave(t *Transaction) (TxnEvent, error)
	TxnTimeout(t *Transaction) (TxnEvent, error)
	TxnCollision(t *Transaction) (TxnEvent, error)
	TxnEnd(t *Transaction) (TxnEvent, error)
}

type txnFsmHandler [TxnEventExit]func(t *Transaction) (TxnEvent, error)

var TxnFsmHandler txnFsmHandler

func InitTxnFsm(fsm txnFsm) {
	TxnFsmHandler[TxnEventInit] = fsm.TxnInit
	TxnFsmHandler[TxnEventDecode] = fsm.TxnDecode
	TxnFsmHandler[TxnEventLoadCtxt] = fsm.TxnLoadCtxt
	TxnFsmHandler[TxnEventCtxtPost] = fsm.TxnCtxtPost
	TxnFsmHandler[TxnEventRun] = fsm.TxnCtxtRun
	TxnFsmHandler[TxnEventProcess] = fsm.TxnProcess
	TxnFsmHandler[TxnEventSuccess] = fsm.TxnSuccess
	TxnFsmHandler[TxnEventFailure] = fsm.TxnFailure
	TxnFsmHandler[TxnEventTimeout] = fsm.TxnTimeout
	TxnFsmHandler[TxnEventAbort] = fsm.TxnAbort
	TxnFsmHandler[TxnEventSave] = fsm.TxnSave
	TxnFsmHandler[TxnEventEnd] = fsm.TxnEnd
}

func (t *Transaction) StartTxnLifeCycle(fsm txnFsm) {
	defer func() {
		if recovered := recover(); recovered != nil {
			t.Err = fmt.Errorf("panic in transaction lifecycle: %v", recovered)
			t.TxnFsmLog.Errorw("Panic in transaction lifecycle", "recovered", tossilog.Text(recovered), "stack", debug.Stack())
			select {
			case t.Status <- false:
			default:
			}
		}
	}()

	nextEvent := TxnEventInit
	var err error

	for {
		currEvent := nextEvent
		t.TxnFsmLog.Debugw("Processing event", "curr_event", currEvent.String())
		if nextEvent, err = TxnFsmHandler[currEvent](t); err != nil {
			t.TxnFsmLog.Errorw("TxnFsm Error, Stage failed", "curr_event", currEvent.String(), "error", err)
		}

		// Current active txn is over, Schedule Next Txn if available
		if currEvent == TxnEventEnd && nextEvent == TxnEventRun {
			if t.NextTxn != nil {
				t = t.NextTxn
			}
		} else

		// Finish FSM
		// Note- Pipelined Txn will not get chance to run immediately,
		// so they shall exit FSM and shall wait to run in TxnBus
		if nextEvent == TxnEventExit || nextEvent == TxnEventQueue {
			t.TxnFsmLog.Debugw("TxnFsm", "txn_fsm", nextEvent.String())
			return
		}
	}
}

func (t Transaction) String() string {
	return fmt.Sprintf(" txn-id [%v], txn-type [%v], txn-key [%v]", t.TxnId, t.MsgType, t.CtxtKey)
}
