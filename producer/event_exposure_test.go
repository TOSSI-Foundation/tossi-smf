// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package producer

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/nas/nasConvert"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/utils"
	"github.com/google/uuid"
	smf_context "github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/factory"
)

// The consumer is an httptest server; the sessions are SM contexts driven through ChangeState
// and RemoveSMContext, the calls the PDU session procedures make. SUPIs and addresses are
// synthetic (test PLMN 001/01, 10.250.0.0/16).

type eeSink struct {
	srv *httptest.Server

	mu       sync.Mutex
	status   int
	body     string        // answered as application/problem+json when set
	hold     chan struct{} // when set, each answer waits for it to be closed
	received []models.NsmfEventExposureNotification
	arrived  chan struct{}
}

// The SM contexts report to the producer as service/init.go wires it.
func init() { EnableEventExposure() }

func newEESink(t *testing.T) *eeSink {
	t.Helper()
	s := &eeSink{status: http.StatusNoContent, arrived: make(chan struct{}, 64)}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read notification: %v", err)
		}
		var n models.NsmfEventExposureNotification
		if err := json.Unmarshal(raw, &n); err != nil {
			t.Errorf("notification body %s: %v", raw, err)
		}
		s.mu.Lock()
		s.received = append(s.received, n)
		status, body, hold := s.status, s.body, s.hold
		s.mu.Unlock()
		s.arrived <- struct{}{}
		if hold != nil {
			<-hold
		}
		if body != "" {
			w.Header().Set("Content-Type", "application/problem+json")
		}
		w.WriteHeader(status)
		if _, err := io.WriteString(w, body); err != nil {
			t.Errorf("write answer: %v", err)
		}
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *eeSink) next(t *testing.T) models.EventNotificationSmf {
	t.Helper()
	select {
	case <-s.arrived:
	case <-time.After(5 * time.Second):
		t.Fatal("no notification arrived")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.received[len(s.received)-1]
	if len(n.EventNotifs) != 1 {
		t.Fatalf("notification %+v, want one event", n)
	}
	return n.EventNotifs[0]
}

func (s *eeSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.received)
}

// quiet waits long enough for a queued notification to have been delivered.
func (s *eeSink) quiet(t *testing.T, want int) {
	t.Helper()
	time.Sleep(200 * time.Millisecond)
	if got := s.count(); got != want {
		t.Fatalf("%d notifications, want %d", got, want)
	}
}

func disableKafka(t *testing.T) {
	t.Helper()
	if factory.SmfConfig.Configuration == nil {
		t.Skip("no SMF configuration")
	}
	previous := factory.SmfConfig.Configuration.KafkaInfo.EnableKafka
	disabled := false
	factory.SmfConfig.Configuration.KafkaInfo.EnableKafka = &disabled
	t.Cleanup(func() { factory.SmfConfig.Configuration.KafkaInfo.EnableKafka = previous })
}

func eeRequest(sink *eeSink, events ...models.SmfEvent) models.NsmfEventExposure {
	request := models.NsmfEventExposure{NotifId: "corr-1", NotifUri: sink.srv.URL + "/nnwdaf-callback/v1/smf-events/corr-1"}
	request.SetAnyUeInd(true)
	request.SetNfId("8ac0f7c0-0000-4000-8000-000000000002")
	notifMethod := models.NOTIFICATIONMETHOD_ON_EVENT_DETECTION
	request.NotifMethod = &notifMethod
	for _, e := range events {
		request.EventSubs = append(request.EventSubs, models.EventSubscriptionSmf{Event: e})
	}
	return request
}

func create(t *testing.T, request models.NsmfEventExposure) *models.NsmfEventExposure {
	t.Helper()
	created, uri, immediate, problem := CreateEventExposureSubscription(request)
	if problem != nil {
		t.Fatalf("create: %+v", problem)
	}
	immediate() // what the handler does once the 201 is written
	if !strings.HasSuffix(uri, "/nsmf-event-exposure/v1/subscriptions/"+created.GetSubId()) {
		t.Errorf("URI %s does not name subscription %s", uri, created.GetSubId())
	}
	t.Cleanup(func() { _ = DeleteEventExposureSubscription(created.GetSubId()) })
	return created
}

// session builds an SM context in the shape PDU session establishment leaves it before
// activation.
func session(t *testing.T, supi string, id int32, ip string) *smf_context.SMContext {
	t.Helper()
	smContext := smf_context.NewSMContext(supi, id)
	smContext.Supi = supi
	smContext.Dnn = testDnn
	smContext.Snssai = &models.Snssai{Sst: 1, Sd: strPtr("010203")}
	smContext.SelectedPDUSessionType = nasConvert.ModelsToPDUSessionType(models.PDUSESSIONTYPE_IPV4)
	// UPF-provided, so release does not go to an SMF address pool this test has not set up.
	smContext.PDUAddress = &smf_context.UeIpAddr{Ip: net.ParseIP(ip), UpfProvided: true}
	t.Cleanup(func() {
		if smf_context.GetSMContext(smContext.Ref) != nil {
			smf_context.RemoveSMContext(smContext.Ref)
		}
	})
	return smContext
}

func strPtr(s string) *string { return &s }

// activate and setState change the state as fsm.HandleEvent does: without SMLock.
func activate(smContext *smf_context.SMContext) {
	smContext.ChangeState(smf_context.SmStateActive)
}

func setState(smContext *smf_context.SMContext, state smf_context.SMContextState) {
	smContext.ChangeState(state)
}

// release does what the release procedure does: the address goes first, then the context.
func release(smContext *smf_context.SMContext) {
	smContext.PDUAddress.Ip = net.IPv4zero
	smf_context.RemoveSMContext(smContext.Ref)
}

// TS 29.500 §6.6.2: the answer carries the features both ends support. This SMF supports
// PduSessionStatus (3) only, so ServiceExperience (17) and DnPerformance (18) are dropped.
func TestEventExposureFeatureNegotiation(t *testing.T) {
	sink := newEESink(t)
	for _, tc := range []struct {
		requested *string
		want      *string
	}{
		{strPtr("30024"), strPtr("4")}, // what the NWDAF sends
		{strPtr("30004"), strPtr("4")},
		{strPtr("30000"), strPtr("0")},
		{strPtr("4"), strPtr("4")},
		{nil, nil},
	} {
		request := eeRequest(sink, models.SMFEVENT_PDU_SES_EST, models.SMFEVENT_UPF_INFO)
		request.SupportedFeatures = tc.requested
		created := create(t, request)
		got := created.SupportedFeatures
		if (got == nil) != (tc.want == nil) || (got != nil && *got != *tc.want) {
			t.Errorf("requested %v: supportedFeatures %v, want %v", deref(tc.requested), deref(got), deref(tc.want))
		}
	}
}

func deref(s *string) string {
	if s == nil {
		return "<absent>"
	}
	return *s
}

func TestEventExposureValidation(t *testing.T) {
	sink := newEESink(t)
	cases := []struct {
		name   string
		edit   func(*models.NsmfEventExposure)
		status int32
		cause  string
	}{
		{"no notifUri", func(r *models.NsmfEventExposure) { r.NotifUri = "" }, 400, utils.CauseMandatoryIeMissing},
		{"no notifId", func(r *models.NsmfEventExposure) { r.NotifId = "" }, 400, utils.CauseMandatoryIeMissing},
		{"no events", func(r *models.NsmfEventExposure) { r.EventSubs = nil }, 400, utils.CauseMandatoryIeMissing},
		{"two targets", func(r *models.NsmfEventExposure) { r.SetSupi("imsi-001010000000001") }, 400, "MANDATORY_IE_INCORRECT"},
		{"bad features", func(r *models.NsmfEventExposure) { r.SetSupportedFeatures("4G") }, 400, "MANDATORY_IE_INCORRECT"},
		{"group", func(r *models.NsmfEventExposure) {
			r.AnyUeInd = nil
			r.SetGroupId("12345678-001-01-00")
		}, 501, utils.CauseNotImplemented},
		{"periodic", func(r *models.NsmfEventExposure) {
			m := models.NOTIFICATIONMETHOD_PERIODIC
			r.NotifMethod = &m
		}, 501, utils.CauseNotImplemented},
		{"unsupported event", func(r *models.NsmfEventExposure) {
			r.EventSubs = append(r.EventSubs, models.EventSubscriptionSmf{Event: models.SMFEVENT_QOS_MON})
		}, 501, utils.CauseNotImplemented},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			request := eeRequest(sink, models.SMFEVENT_PDU_SES_EST)
			tc.edit(&request)
			_, _, _, problem := CreateEventExposureSubscription(request)
			if problem == nil {
				t.Fatal("accepted")
			}
			if problem.GetStatus() != tc.status || problem.GetCause() != tc.cause {
				t.Errorf("%d %s, want %d %s", problem.GetStatus(), problem.GetCause(), tc.status, tc.cause)
			}
			if tc.status == 400 && len(problem.InvalidParams) == 0 {
				t.Error("400 without invalidParams (TS 29.500 §5.2.7.2 NOTE 1)")
			}
		})
	}
}

// With PduSessionStatus negotiated: PDU_SES_EST once when the session becomes active, not again
// on later activations, and PDU_SES_REL with the address the session had.
func TestEventExposureSessionLifecycle(t *testing.T) {
	disableKafka(t)
	sink := newEESink(t)
	request := eeRequest(sink, models.SMFEVENT_PDU_SES_EST, models.SMFEVENT_PDU_SES_REL, models.SMFEVENT_UPF_INFO)
	request.SetSupportedFeatures("30004")
	create(t, request)

	supi := "imsi-001010000001001"
	smContext := session(t, supi, 5, "10.250.0.11")
	before := time.Now().UTC().Add(-time.Second)
	activate(smContext)
	est := sink.next(t)
	if est.Event != models.SMFEVENT_PDU_SES_EST || est.GetSupi() != supi || est.GetPduSeId() != 5 ||
		est.GetDnn() != testDnn || est.GetPduSessType() != models.PDUSESSIONTYPE_IPV4 || est.GetIpv4Addr() != "10.250.0.11" {
		t.Errorf("PDU_SES_EST %+v", est)
	}
	if est.TimeStamp.Before(before) {
		t.Errorf("timeStamp %v is not the time of the event", est.TimeStamp)
	}
	if est.Snssai != nil {
		t.Error("snssai reported without EneNA (TS 29.508 §4.2.2.2 item 13e)")
	}

	// A modification leaves and re-enters Active; the session was established once.
	setState(smContext, smf_context.SmStateModify)
	activate(smContext)
	release(smContext)
	rel := sink.next(t)
	if rel.Event != models.SMFEVENT_PDU_SES_REL || rel.GetPduSeId() != 5 || rel.GetIpv4Addr() != "10.250.0.11" ||
		rel.GetDnn() != testDnn {
		t.Errorf("PDU_SES_REL %+v", rel)
	}
	sink.quiet(t, 2)
}

// Without PduSessionStatus, PDU_SES_EST is not reported and PDU_SES_REL carries the session ID
// only (§4.2.2.2 item 6).
func TestEventExposureWithoutPduSessionStatus(t *testing.T) {
	disableKafka(t)
	sink := newEESink(t)
	create(t, eeRequest(sink, models.SMFEVENT_PDU_SES_EST, models.SMFEVENT_PDU_SES_REL))

	smContext := session(t, "imsi-001010000001002", 6, "10.250.0.12")
	activate(smContext)
	release(smContext)
	rel := sink.next(t)
	if rel.Event != models.SMFEVENT_PDU_SES_REL || rel.GetPduSeId() != 6 || rel.Dnn != nil || rel.Ipv4Addr != nil {
		t.Errorf("PDU_SES_REL %+v, want the session ID only", rel)
	}
	sink.quiet(t, 1)
}

// A session that never became active was not established; its release is not reported.
func TestEventExposureFailedEstablishment(t *testing.T) {
	disableKafka(t)
	sink := newEESink(t)
	request := eeRequest(sink, models.SMFEVENT_PDU_SES_EST, models.SMFEVENT_PDU_SES_REL)
	request.SetSupportedFeatures("4")
	create(t, request)
	smContext := session(t, "imsi-001010000001003", 7, "10.250.0.13")
	setState(smContext, smf_context.SmStatePfcpCreatePending)
	release(smContext)
	sink.quiet(t, 0)
}

// ImmeRep without ERIR: the sessions already established are notified after the subscription
// is created (§4.2.3.2).
func TestEventExposureImmediateReport(t *testing.T) {
	disableKafka(t)
	sink := newEESink(t)
	smContext := session(t, "imsi-001010000001004", 8, "10.250.0.14")
	activate(smContext)

	request := eeRequest(sink, models.SMFEVENT_PDU_SES_EST)
	request.SetSupportedFeatures("4")
	request.SetSupi("imsi-001010000001004")
	request.AnyUeInd = nil
	request.SetImmeRep(true)
	created := create(t, request)
	if len(created.EventNotifs) != 0 {
		t.Error("eventNotifs in the 201 without ERIR")
	}
	est := sink.next(t)
	if est.Event != models.SMFEVENT_PDU_SES_EST || est.GetPduSeId() != 8 {
		t.Errorf("immediate report %+v", est)
	}
	if est.Supi != nil {
		t.Error("supi reported for a single-UE subscription (§4.2.2.2 item 8)")
	}
}

// A subscription for one UE reports that UE's sessions only, within its DNN.
func TestEventExposureFilters(t *testing.T) {
	disableKafka(t)
	sink := newEESink(t)
	request := eeRequest(sink, models.SMFEVENT_PDU_SES_EST)
	request.SetSupportedFeatures("4")
	request.AnyUeInd = nil
	request.SetSupi("imsi-001010000001005")
	request.SetDnn(testDnn)
	create(t, request)

	other := session(t, "imsi-001010000001006", 5, "10.250.0.16")
	activate(other)
	otherDnn := session(t, "imsi-001010000001005", 6, "10.250.0.17")
	otherDnn.Dnn = "ims"
	activate(otherDnn)
	target := session(t, "imsi-001010000001005", 5, "10.250.0.15")
	activate(target)
	if est := sink.next(t); est.GetIpv4Addr() != "10.250.0.15" {
		t.Errorf("reported %+v, want the subscribed UE's session", est)
	}
	sink.quiet(t, 1)
}

// maxReportNbr ends the subscription after that many notifications; a 404 from the consumer
// ends it at once.
func TestEventExposureEnds(t *testing.T) {
	disableKafka(t)
	t.Run("maxReportNbr", func(t *testing.T) {
		sink := newEESink(t)
		request := eeRequest(sink, models.SMFEVENT_PDU_SES_EST)
		request.SetSupportedFeatures("4")
		request.SetMaxReportNbr(1)
		created := create(t, request)
		activate(session(t, "imsi-001010000001007", 5, "10.250.0.18"))
		sink.next(t)
		if _, problem := GetEventExposureSubscription(created.GetSubId()); problem == nil {
			t.Error("subscription outlived its last report")
		}
		activate(session(t, "imsi-001010000001008", 5, "10.250.0.19"))
		sink.quiet(t, 1)
	})
	t.Run("consumer 404 without the cause", func(t *testing.T) {
		// A 404 from something other than the consumer (a proxy, a wrong path) ends nothing.
		sink := newEESink(t)
		sink.status = http.StatusNotFound
		request := eeRequest(sink, models.SMFEVENT_PDU_SES_EST)
		request.SetSupportedFeatures("4")
		created := create(t, request)
		activate(session(t, "imsi-001010000001011", 5, "10.250.0.22"))
		sink.next(t)
		time.Sleep(200 * time.Millisecond)
		if _, problem := GetEventExposureSubscription(created.GetSubId()); problem != nil {
			t.Error("subscription terminated by a 404 without SUBSCRIPTION_NOT_FOUND")
		}
	})
	t.Run("consumer 404", func(t *testing.T) {
		sink := newEESink(t)
		sink.status = http.StatusNotFound
		sink.body = `{"status":404,"cause":"SUBSCRIPTION_NOT_FOUND"}`
		request := eeRequest(sink, models.SMFEVENT_PDU_SES_EST)
		request.SetSupportedFeatures("4")
		created := create(t, request)
		activate(session(t, "imsi-001010000001009", 5, "10.250.0.20"))
		sink.next(t)
		deadline := time.Now().Add(2 * time.Second)
		for {
			if _, problem := GetEventExposureSubscription(created.GetSubId()); problem != nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("subscription kept after the consumer answered 404")
			}
			time.Sleep(10 * time.Millisecond)
		}
	})
	t.Run("expiry", func(t *testing.T) {
		sink := newEESink(t)
		request := eeRequest(sink, models.SMFEVENT_PDU_SES_EST)
		request.SetSupportedFeatures("4")
		request.SetExpiry(time.Now().Add(-time.Second))
		created := create(t, request)
		activate(session(t, "imsi-001010000001010", 5, "10.250.0.21"))
		sink.quiet(t, 0)
		if _, problem := GetEventExposureSubscription(created.GetSubId()); problem == nil {
			t.Error("expired subscription kept")
		}
	})
}

func TestEventExposureReplaceGetDelete(t *testing.T) {
	sink := newEESink(t)
	created := create(t, eeRequest(sink, models.SMFEVENT_PDU_SES_REL))
	id := created.GetSubId()

	replacement := eeRequest(sink, models.SMFEVENT_PDU_SES_REL, models.SMFEVENT_PDU_SES_EST)
	replacement.SetSupportedFeatures("4")
	replaced, _, problem := ReplaceEventExposureSubscription(id, replacement)
	if problem != nil || replaced.GetSubId() != id || replaced.GetSupportedFeatures() != "4" {
		t.Fatalf("replace: %+v %+v", replaced, problem)
	}
	got, problem := GetEventExposureSubscription(id)
	if problem != nil || len(got.EventSubs) != 2 {
		t.Fatalf("get after replace: %+v %+v", got, problem)
	}
	if problem := DeleteEventExposureSubscription(id); problem != nil {
		t.Fatalf("delete: %+v", problem)
	}
	for name, problem := range map[string]*models.ProblemDetails{
		"get":     second(GetEventExposureSubscription(id)),
		"replace": third(ReplaceEventExposureSubscription(id, replacement)),
		"delete":  DeleteEventExposureSubscription(id),
	} {
		if problem == nil || problem.GetStatus() != http.StatusNotFound || problem.GetCause() != "SUBSCRIPTION_NOT_FOUND" {
			t.Errorf("%s of a deleted subscription: %+v, want 404 SUBSCRIPTION_NOT_FOUND", name, problem)
		}
	}
}

func second[T any](_ T, problem *models.ProblemDetails) *models.ProblemDetails { return problem }

func third[T, U any](_ T, _ U, problem *models.ProblemDetails) *models.ProblemDetails { return problem }

// The bodies the SMF sends carry no explicit nulls: the generated models write one for every
// unset nullable member, and TS 29.508 allows none of them.
func TestEventExposureEncodingHasNoNulls(t *testing.T) {
	notification := models.NsmfEventExposureNotification{NotifId: "corr-1", EventNotifs: []models.EventNotificationSmf{
		{Event: models.SMFEVENT_PDU_SES_REL, TimeStamp: time.Now().UTC()},
	}}
	request := eeRequest(newEESink(t), models.SMFEVENT_PDU_SES_REL)
	for name, body := range map[string]any{"notification": notification, "subscription": request} {
		plain, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(plain), "null") {
			t.Errorf("%s: the models no longer write nulls; EncodeEventExposure may be unnecessary", name)
		}
		encoded, err := EncodeEventExposure(body)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(encoded), "null") {
			t.Errorf("%s: %s", name, encoded)
		}
	}
}

// A UE-requested release gives the address back before the FSM re-enters Active and long
// before the release state; PDU_SES_REL still carries the address of the established session
// (TS 29.508 §4.2.2.2 item 6d).
func TestEventExposureReleaseKeepsEstablishedAddress(t *testing.T) {
	disableKafka(t)
	sink := newEESink(t)
	request := eeRequest(sink, models.SMFEVENT_PDU_SES_EST, models.SMFEVENT_PDU_SES_REL)
	request.SetSupportedFeatures("4")
	create(t, request)
	smContext := session(t, "imsi-001010000001101", 5, "10.250.1.101")
	activate(smContext)
	sink.next(t)
	// HandlePDUSessionReleaseRequest: ReleaseUeIpAddr, then the FSM returns to Active.
	smContext.PDUAddress.Ip = net.IPv4zero
	setState(smContext, smf_context.SmStatePfcpModify)
	activate(smContext)
	smf_context.RemoveSMContext(smContext.Ref)
	if rel := sink.next(t); rel.Event != models.SMFEVENT_PDU_SES_REL || rel.GetIpv4Addr() != "10.250.1.101" {
		t.Errorf("PDU_SES_REL %+v, want the established address", rel)
	}
}

// The immediate report does not wait for a session's SMLock, which the SMF holds across
// network calls (SessionsAnchoredOn has the same reason to use TryLock).
func TestEventExposureImmediateReportIgnoresSMLock(t *testing.T) {
	disableKafka(t)
	sink := newEESink(t)
	smContext := session(t, "imsi-001010000001102", 5, "10.250.1.102")
	activate(smContext)
	smContext.SMLock.Lock()
	defer smContext.SMLock.Unlock()

	request := eeRequest(sink, models.SMFEVENT_PDU_SES_EST)
	request.SetSupportedFeatures("4")
	request.AnyUeInd = nil
	request.SetSupi("imsi-001010000001102")
	request.SetImmeRep(true)
	done := make(chan struct{})
	go func() {
		create(t, request)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("subscribing with ImmeRep waited for a session's SMLock")
	}
	if est := sink.next(t); est.GetPduSeId() != 5 {
		t.Errorf("immediate report %+v", est)
	}
}

// A session that becomes active between the creation of a subscription and its immediate
// report is reported once.
func TestEventExposureNoDuplicateEstablishment(t *testing.T) {
	disableKafka(t)
	sink := newEESink(t)
	request := eeRequest(sink, models.SMFEVENT_PDU_SES_EST)
	request.SetSupportedFeatures("4")
	request.SetImmeRep(true)
	created, _, immediate, problem := CreateEventExposureSubscription(request)
	if problem != nil {
		t.Fatal(problem)
	}
	t.Cleanup(func() { _ = DeleteEventExposureSubscription(created.GetSubId()) })
	activate(session(t, "imsi-001010000001103", 5, "10.250.1.103"))
	sink.next(t)
	immediate()
	sink.quiet(t, 1)
}

// Each subscription has its own sender: a consumer that does not answer holds up only its own
// notifications.
func TestEventExposureSlowConsumerIsolated(t *testing.T) {
	disableKafka(t)
	stuck, healthy := newEESink(t), newEESink(t)
	stuck.hold = make(chan struct{})
	t.Cleanup(func() { close(stuck.hold) })
	for _, sink := range []*eeSink{stuck, healthy} {
		request := eeRequest(sink, models.SMFEVENT_PDU_SES_EST)
		request.SetSupportedFeatures("4")
		create(t, request)
	}
	activate(session(t, "imsi-001010000001104", 5, "10.250.1.104"))
	activate(session(t, "imsi-001010000001105", 5, "10.250.1.105"))
	healthy.next(t)
	healthy.next(t)
}

// An expired subscription is gone at its expiry, whether or not an event comes.
func TestEventExposureExpiresWithoutEvents(t *testing.T) {
	sink := newEESink(t)
	request := eeRequest(sink, models.SMFEVENT_PDU_SES_REL)
	request.SetExpiry(time.Now().Add(300 * time.Millisecond))
	created := create(t, request)
	if _, err := uuid.Parse(created.GetSubId()); err != nil {
		t.Errorf("subId %q is not a UUID: a restarted SMF would hand out the same IDs again", created.GetSubId())
	}
	time.Sleep(600 * time.Millisecond)
	for name, problem := range map[string]*models.ProblemDetails{
		"get": second(GetEventExposureSubscription(created.GetSubId())),
		"put": third(ReplaceEventExposureSubscription(created.GetSubId(), request)),
	} {
		if problem == nil || problem.GetStatus() != http.StatusNotFound {
			t.Errorf("%s after expiry: %+v, want 404", name, problem)
		}
	}
}

// Sessions change state from the FSM without SMLock while a subscription takes its immediate
// report. Run with -race.
func TestEventExposureConcurrentStateChanges(t *testing.T) {
	disableKafka(t)
	sink := newEESink(t)
	sessions := make([]*smf_context.SMContext, 20)
	for i := range sessions {
		sessions[i] = session(t, fmt.Sprintf("imsi-0010100000012%02d", i), 5, fmt.Sprintf("10.250.2.%d", i+1))
	}
	request := eeRequest(sink, models.SMFEVENT_PDU_SES_EST)
	request.SetSupportedFeatures("4")
	request.SetImmeRep(true)
	var wg sync.WaitGroup
	for _, smContext := range sessions {
		wg.Add(1)
		go func() {
			defer wg.Done()
			activate(smContext)
		}()
	}
	create(t, request)
	wg.Wait()
	for range sessions {
		sink.next(t)
	}
	sink.quiet(t, len(sessions))
}

// drain consumes the sink's arrival signals, for tests that do not wait for each notification.
func (s *eeSink) drain(t *testing.T) {
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		for {
			select {
			case <-s.arrived:
			case <-done:
				return
			}
		}
	}()
}

// Subscribe, replace, read and unsubscribe run concurrently with session events (run with
// -race): every create gets its own ID, every later operation finds its subscription, nothing is
// left afterwards, and an event after the deletions is reported to nobody.
func TestEventExposureConcurrentLifecycle(t *testing.T) {
	disableKafka(t)
	sink := newEESink(t)
	sink.drain(t)
	sessions := make([]*smf_context.SMContext, 10)
	for i := range sessions {
		sessions[i] = session(t, fmt.Sprintf("imsi-0010100000013%02d", i), 5, fmt.Sprintf("10.250.3.%d", i+1))
	}
	request := eeRequest(sink, models.SMFEVENT_PDU_SES_EST, models.SMFEVENT_PDU_SES_REL)
	request.SetSupportedFeatures("4")
	request.SetImmeRep(true)
	var (
		mu  sync.Mutex
		ids = map[string]bool{}
		wg  sync.WaitGroup
	)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 25 {
				created, _, immediate, problem := CreateEventExposureSubscription(request)
				if problem != nil {
					t.Errorf("create: %+v", problem)
					return
				}
				immediate()
				id := created.GetSubId()
				mu.Lock()
				if ids[id] {
					t.Errorf("subscription ID %s given twice", id)
				}
				ids[id] = true
				mu.Unlock()
				if _, replaced, problem := ReplaceEventExposureSubscription(id, request); problem != nil {
					t.Errorf("replace %s: %+v", id, problem)
				} else {
					replaced()
				}
				if _, problem := GetEventExposureSubscription(id); problem != nil {
					t.Errorf("get %s: %+v", id, problem)
				}
				if problem := DeleteEventExposureSubscription(id); problem != nil {
					t.Errorf("delete %s: %+v", id, problem)
				}
			}
		}()
	}
	for _, smContext := range sessions {
		wg.Add(1)
		go func() {
			defer wg.Done()
			activate(smContext)
			release(smContext)
		}()
	}
	wg.Wait()
	for id := range ids {
		if _, problem := GetEventExposureSubscription(id); problem == nil {
			t.Errorf("subscription %s left after its delete", id)
		}
	}
	// Notifications queued before the deletes are still sent (the queue is drained), so a later
	// one is told apart by its UE: one that had no session before.
	activate(session(t, "imsi-001010000001399", 5, "10.250.3.99"))
	time.Sleep(500 * time.Millisecond)
	if n := sink.eventsFor("imsi-001010000001399"); n != 0 {
		t.Errorf("%d notifications of an event after every subscription was deleted", n)
	}
}

// eventsFor counts the received event notifications about supi.
func (s *eeSink) eventsFor(supi string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, notification := range s.received {
		for _, event := range notification.EventNotifs {
			if event.GetSupi() == supi {
				n++
			}
		}
	}
	return n
}
