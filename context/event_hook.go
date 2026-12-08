// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package context

import (
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/tossi-smf/metrics"
)

// SmEvent is what Nsmf_EventExposure reports about one PDU session event (TS 29.508 §4.2.2.2),
// taken when the event happens.
type SmEvent struct {
	Event models.SmfEvent
	// At is when the event happened; for an immediate report, when the session was established.
	At           time.Time
	Ref          string
	Supi, Gpsi   string
	Dnn          string
	Snssai       *models.Snssai
	PDUSessionID int32
	// PDUSessionType is the NAS value of the selected PDU session type.
	PDUSessionType uint8
	// IPv4 is the UE address as it was when the session was established, or nil.
	IPv4 net.IP
	// IPReleased marks a UE_IP_CH event for the address released (reIpv4Addr) rather than added
	// (adIpv4Addr).
	IPReleased bool
}

// SmEventHook is told of a PDU session event. It is called with the session's event state
// locked (eventExposureState.mu), so the events of one session reach it in order; it must not
// block and must not take SMLock.
type SmEventHook func(event SmEvent)

var smEventHook atomic.Pointer[SmEventHook]

// SetSmEventHook installs the hook; nil removes it. The producer installs it at start-up.
func SetSmEventHook(hook SmEventHook) {
	if hook == nil {
		smEventHook.Store(nil)
		return
	}
	smEventHook.Store(&hook)
}

// eventExposureState is what event exposure keeps about a session. It has a lock of its own:
// ChangeState runs both with and without SMLock (fsm.HandleEvent holds none), and SMLock is
// held across network calls, so neither can order the events or guard this state.
type eventExposureState struct {
	mu            sync.Mutex
	establishedAt time.Time // zero until PDU_SES_EST was raised
	ipv4          net.IP    // the address at establishment
	released      bool
}

// event builds the report of one event. smContext.ee.mu is held. The identifying fields are
// set when the session is created, before it can become active, and not changed after.
func (smContext *SMContext) event(event models.SmfEvent, at time.Time) SmEvent {
	return SmEvent{
		Event: event, At: at, Ref: smContext.Ref,
		Supi: smContext.Supi, Gpsi: smContext.Gpsi, Dnn: smContext.Dnn, Snssai: smContext.Snssai,
		PDUSessionID: smContext.PDUSessionID, PDUSessionType: smContext.SelectedPDUSessionType,
		IPv4: smContext.ee.ipv4,
	}
}

// reportStateEvent raises PDU_SES_EST the first time a session becomes active, and
// PDU_SES_REL when an established session is released. A session that never became active was
// never established, so its release is not reported. UE_IP_CH follows the address: added with
// the establishment, released with the release (TS 29.508 §4.2.2.2 item 3); the earlier SMF
// gives a session one IPv4 address for its lifetime and changes it at no other time.
//
// The address is the one the session had at establishment: the FSM re-enters Active after a
// UE-requested release has already given the address back, and the release state comes after
// ReleaseUeIpAddr. The state is not persisted: a session restored from the database after a
// restart is not reported released, and is reported established again if it re-enters Active.
func (smContext *SMContext) reportStateEvent(nextState SMContextState) {
	smContext.ee.mu.Lock()
	defer smContext.ee.mu.Unlock()
	hook := smEventHook.Load()
	switch {
	case nextState == SmStateActive && smContext.ee.establishedAt.IsZero():
		smContext.ee.establishedAt = time.Now().UTC()
		// Counted exactly where PDU_SES_EST is generated, with or without subscribers (the hook):
		// the NWDAF reconciles the events it received against it.
		metrics.IncPduSessEstablishedEvent(SMF_Self().NfInstanceID, smContext.Dnn)
		if smContext.PDUAddress != nil {
			if ipv4 := smContext.PDUAddress.Ip.To4(); ipv4 != nil && !ipv4.IsUnspecified() {
				smContext.ee.ipv4 = slices.Clone(ipv4)
			}
		}
		if hook != nil {
			(*hook)(smContext.event(models.SMFEVENT_PDU_SES_EST, smContext.ee.establishedAt))
			if smContext.ee.ipv4 != nil {
				(*hook)(smContext.event(models.SMFEVENT_UE_IP_CH, smContext.ee.establishedAt))
			}
		}
	case nextState == SmStateRelease && !smContext.ee.establishedAt.IsZero() && !smContext.ee.released:
		smContext.ee.released = true
		if hook != nil {
			at := time.Now().UTC()
			(*hook)(smContext.event(models.SMFEVENT_PDU_SES_REL, at))
			if smContext.ee.ipv4 != nil {
				released := smContext.event(models.SMFEVENT_UE_IP_CH, at)
				released.IPReleased = true
				(*hook)(released)
			}
		}
	}
}

// RangeEstablishedSessions calls fn for each session in the pool that is established and not
// released: what an immediate report of PDU_SES_EST covers (TS 29.508 §4.2.3.2). fn runs with
// the session's event state locked, so no event of that session is raised meanwhile. SMLock is
// not taken: it can be held across a network call, and a report must not wait for one.
func RangeEstablishedSessions(fn func(SmEvent)) {
	smContextPool.Range(func(_, value any) bool {
		smContext, ok := value.(*SMContext)
		if !ok || smContext == nil {
			return true
		}
		smContext.ee.mu.Lock()
		if !smContext.ee.establishedAt.IsZero() && !smContext.ee.released {
			fn(smContext.event(models.SMFEVENT_PDU_SES_EST, smContext.ee.establishedAt))
		}
		smContext.ee.mu.Unlock()
		return true
	})
}
