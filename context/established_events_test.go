// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package context

import (
	"sync"
	"testing"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/prometheus/client_golang/prometheus"
)

// TestEstablishedEventsCountedWherePduSesEstIsGenerated drives reportStateEvent, which ChangeState
// calls on every real transition (sm_context.go): smf_pdu_session_established_events_total
// moves exactly when PDU_SES_EST is generated (the first transition to Active), once per session,
// again for a session restored after a restart (as the event is), never on release, with and
// without an event subscriber; the standardised outcome counter is not touched.
func TestEstablishedEventsCountedWherePduSesEstIsGenerated(t *testing.T) {
	withSessionMetricsConfig(t)
	labels := prometheus.Labels{"id": SMF_Self().NfInstanceID, "dnn": "internet"}
	accept := prometheus.Labels{"snssai": "1-010203", "dnn": "internet", "result": "accept", "cause": "none"}
	var mu sync.Mutex
	events := 0
	SetSmEventHook(func(e SmEvent) {
		if e.Event == models.SMFEVENT_PDU_SES_EST {
			mu.Lock()
			events++
			mu.Unlock()
		}
	})
	t.Cleanup(func() { SetSmEventHook(nil) })
	got := func() (int, float64) {
		mu.Lock()
		defer mu.Unlock()
		return events, metricValue(t, "smf_pdu_session_established_events_total", labels)
	}
	ev0, c0 := got()
	accepts0 := metricValue(t, "smf_pdu_session_establishment_outcomes_total", accept)

	sm := NewSMContext("imsi-001019900000101", 5) // synthetic test range
	sm.Dnn = "internet"
	sm.reportStateEvent(SmStateActive)
	sm.reportStateEvent(SmStateModify)
	sm.reportStateEvent(SmStateActive) // back to Active: not a new establishment
	if ev, c := got(); ev-ev0 != 1 || c-c0 != 1 {
		t.Fatalf("first Active: events +%d counter +%v, want +1 and +1", ev-ev0, c-c0)
	}

	// A session restored after a restart has no event state and re-enters Active: the event is
	// generated again, and so is the count (the NWDAF withholds such windows: SMF instance change).
	restored := NewSMContext("imsi-001019900000102", 6)
	restored.Dnn = "internet"
	restored.reportStateEvent(SmStateActive)
	if ev, c := got(); ev-ev0 != 2 || c-c0 != 2 {
		t.Fatalf("restored session: events +%d counter +%v, want +2 and +2", ev-ev0, c-c0)
	}

	// Without a subscriber the event point is the same and is counted.
	SetSmEventHook(nil)
	quiet := NewSMContext("imsi-001019900000103", 7)
	quiet.Dnn = "internet"
	quiet.reportStateEvent(SmStateActive)
	if _, c := got(); c-c0 != 3 {
		t.Fatalf("no subscriber: counter +%v, want +3", c-c0)
	}

	// Release never counts; the standardised outcome counter is unchanged by all of this.
	sm.reportStateEvent(SmStateRelease)
	if _, c := got(); c-c0 != 3 {
		t.Errorf("release counted: +%v", c-c0)
	}
	if d := metricValue(t, "smf_pdu_session_establishment_outcomes_total", accept) - accepts0; d != 0 {
		t.Errorf("the outcome counter moved: %+v", d)
	}
	for _, s := range []*SMContext{restored, quiet} {
		RemoveSMContext(s.Ref)
	}
	RemoveSMContext(sm.Ref)
}
