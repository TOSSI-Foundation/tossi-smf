// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package context

// smf_pdu_sessions_active across SMF restarts with the database store: the gauge is rebuilt from
// the persisted contexts, a reloaded session is taken out exactly once, and repeated restarts do
// not drift. The contexts go through the real persistence (ToBsonM) and the real lazy load
// (GetSMContext -> GetSMContextByRefInDB -> unmarshal) against an in-memory MongoDB fake.

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/Tossi-libs/util/mongoapi"
	"github.com/TOSSI-Foundation/tossi-smf/factory"
	"github.com/TOSSI-Foundation/tossi-smf/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// fakeSmDB holds SM context documents by ref.
type fakeSmDB struct {
	mongoapi.DBInterface
	mu   sync.Mutex
	docs map[string]map[string]any
}

func (f *fakeSmDB) RestfulAPIGetOne(_ string, filter bson.M) (map[string]any, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ref, _ := filter[refFilterKey].(string)
	if d, ok := f.docs[ref]; ok {
		return d, nil
	}
	return nil, nil
}

// RestfulAPIGetMany answers the rehydration query ({metricsActive: {$type: object}}).
func (f *fakeSmDB) RestfulAPIGetMany(_ string, filter bson.M) ([]map[string]any, error) {
	if _, ok := filter[MetricsActiveKey]; !ok {
		return nil, fmt.Errorf("unexpected filter %v", filter)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []map[string]any
	for _, d := range f.docs {
		switch d[MetricsActiveKey].(type) {
		case map[string]any, bson.M, bson.D:
			out = append(out, d)
		}
	}
	return out, nil
}

func (f *fakeSmDB) RestfulAPIDeleteOne(_ string, filter bson.M) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	ref, _ := filter[refFilterKey].(string)
	delete(f.docs, ref)
	return nil
}

func (f *fakeSmDB) RestfulAPIPost(_ string, filter bson.M, doc map[string]any) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ref, _ := filter[refFilterKey].(string)
	f.docs[ref] = doc
	return true, nil
}

// save writes a context the way TxnSave does (serialised by ToBsonM).
func (f *fakeSmDB) save(t *testing.T, c *SMContext) {
	t.Helper()
	doc := ToBsonM(c)
	if doc == nil {
		t.Fatal("ToBsonM returned nil")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.docs[c.Ref] = doc
}

// Labels and requested values the rehydration tests repeat.
const (
	rhSnssaiA, rhDnnA, rhSdA = "1-010203", "internet", "010203"
	rhSnssaiB, rhDnnB, rhSdB = "2-0a0b0c", "ims", "0A0B0C"
)

var (
	slA = prometheus.Labels{lblSnssai: rhSnssaiA, lblDnn: rhDnnA}
	slB = prometheus.Labels{lblSnssai: rhSnssaiB, lblDnn: rhDnnB}
)

const (
	lblDnn    = "dnn"
	lblSnssai = "snssai"
)

func active(t *testing.T, l prometheus.Labels) float64 {
	t.Helper()
	return metricValue(t, "smf_pdu_sessions_active", l)
}

// restart simulates a new SMF process: the in-memory pool and the gauge start empty, and the
// rehydration may run again. counted are the series values this test put in the gauge.
func restart(t *testing.T, counted map[*prometheus.Labels]float64) {
	t.Helper()
	smContextPool.Range(func(k, _ any) bool { smContextPool.Delete(k); return true })
	for l, v := range counted {
		for i := 0; i < int(v); i++ {
			decActive(*l)
		}
		counted[l] = 0
	}
	rehydrated.Store(false)
}

// decActive undoes this test's own increments when it simulates a fresh process.
func decActive(l prometheus.Labels) { metrics.DecPduSessActive(l[lblSnssai], l[lblDnn]) }

func newSession(t *testing.T, sst int32, sd, dnn string, accept bool) *SMContext {
	t.Helper()
	c := NewSMContext(fmt.Sprintf("imsi-00101999999%04d", time.Now().UnixNano()%10000), 5)
	realistic(c)
	c.RecordEstablishmentAttempt(&models.Snssai{Sst: sst, Sd: openapi.PtrString(sd)}, dnn, time.Now())
	if accept {
		c.RecordEstablishmentAccept()
		c.SMContextState = SmStateActive
	}
	return c
}

func TestActiveGaugeAcrossRestarts(t *testing.T) {
	withSessionMetricsConfig(t)
	factory.SmfConfig.Configuration.EnableDbStore = true
	db := &fakeSmDB{docs: map[string]map[string]any{}}
	prevClient, prevQueues := mongoapi.CommonDBClient, smContextWriteQueues
	mongoapi.CommonDBClient = db
	startSmContextWriteWorkers() // deletes are written asynchronously, as in production
	t.Cleanup(func() {
		mongoapi.CommonDBClient, smContextWriteQueues = prevClient, prevQueues
		rehydrated.Store(false)
	})

	a0, b0 := active(t, slA), active(t, slB)
	counted := map[*prometheus.Labels]float64{&slA: 0, &slB: 0}
	check := func(step string, wantA, wantB float64) {
		t.Helper()
		if got := active(t, slA) - a0; got != wantA {
			t.Errorf("%s: slice A active %v, want %v", step, got, wantA)
		}
		if got := active(t, slB) - b0; got != wantB {
			t.Errorf("%s: slice B active %v, want %v", step, got, wantB)
		}
		counted[&slA], counted[&slB] = active(t, slA)-a0, active(t, slB)-b0
	}

	// Process 1: three established sessions on two slices, one pending, one legacy document
	// (written by an SMF without the persisted record: state Active, no metricsActive).
	a1, a2 := newSession(t, 1, rhSdA, rhDnnA, true), newSession(t, 1, rhSdA, rhDnnA, true)
	b1 := newSession(t, 2, rhSdB, rhDnnB, true)
	pending := newSession(t, 1, rhSdA, rhDnnA, false)
	legacy := NewSMContext("imsi-001019999999999", 6)
	realistic(legacy)
	legacy.SMContextState = SmStateActive
	for _, c := range []*SMContext{a1, a2, b1, pending, legacy} {
		db.save(t, c)
	}
	check("process 1", 2, 1)
	if a1.MetricsActive == nil || a1.MetricsActive.Snssai != rhSnssaiA || pending.MetricsActive != nil {
		t.Fatalf("persisted record: a1 %+v pending %+v", a1.MetricsActive, pending.MetricsActive)
	}

	// Restart: the gauge is rebuilt from the documents, once.
	restart(t, counted)
	if n, err := RehydrateActiveSessionMetrics(); err != nil || n != 3 {
		t.Fatalf("rehydration counted %d (%v), want 3", n, err)
	}
	if n, err := RehydrateActiveSessionMetrics(); err != nil || n != 0 {
		t.Errorf("a second rehydration counted %d", n)
	}
	check("after restart", 2, 1)

	// Concurrent lazy loads share one context.
	var wg sync.WaitGroup
	got := make([]*SMContext, 16)
	for i := range got {
		wg.Add(1)
		go func(i int) { defer wg.Done(); got[i] = GetSMContext(a1.Ref) }(i)
	}
	wg.Wait()
	for i, c := range got {
		if c == nil || c != got[0] {
			t.Fatalf("concurrent loads of one ref: result %d is %p, result 0 is %p", i, c, got[0])
		}
	}

	// A reloaded active session released right after recovery: out of the gauge exactly once.
	RemoveSMContext(a1.Ref)
	RemoveSMContextLocked(got[0])
	db.waitGone(t, a1.Ref)
	check("after releasing a reloaded session", 1, 1)

	// Releasing the pending and the legacy sessions does not move the gauge (never counted).
	for _, ref := range []string{pending.Ref, legacy.Ref} {
		if c := GetSMContext(ref); c == nil {
			t.Fatalf("%s not loaded", ref)
		}
		RemoveSMContext(ref)
		db.waitGone(t, ref)
	}
	check("after releasing uncounted sessions", 1, 1)

	// A new session after recovery is counted and persisted.
	b2 := newSession(t, 2, rhSdB, rhDnnB, true)
	db.save(t, b2)
	check("new session after recovery", 1, 2)

	// Repeated restarts: no drift.
	for i := 0; i < 3; i++ {
		restart(t, counted)
		if n, err := RehydrateActiveSessionMetrics(); err != nil || n != 3 {
			t.Fatalf("restart %d: counted %d (%v), want 3", i, n, err)
		}
		check(fmt.Sprintf("restart %d", i), 1, 2)
	}

	// Release every remaining session from the last process: back to the starting values.
	for _, ref := range []string{a2.Ref, b1.Ref, b2.Ref} {
		if GetSMContext(ref) == nil {
			t.Fatalf("%s not loaded", ref)
		}
		RemoveSMContext(ref)
		db.waitGone(t, ref)
	}
	check("all released", 0, 0)
	restart(t, counted)
	if n, err := RehydrateActiveSessionMetrics(); err != nil || n != 0 {
		t.Errorf("after releasing everything, a restart counted %d", n)
	}
}

func TestRehydrationIgnoresCorruptedRecords(t *testing.T) {
	withSessionMetricsConfig(t)
	db := &fakeSmDB{docs: map[string]map[string]any{
		"r1": {refFilterKey: "r1", MetricsActiveKey: map[string]any{lblSnssai: rhSnssaiA, lblDnn: rhDnnA}},
		"r2": {refFilterKey: "r2", MetricsActiveKey: bson.D{{Key: lblSnssai, Value: rhSnssaiB}, {Key: lblDnn, Value: rhDnnB}}},
		"r3": {refFilterKey: "r3", MetricsActiveKey: map[string]any{lblSnssai: "imsi-001019999999998", lblDnn: "x y"}},
		"r4": {refFilterKey: "r4", MetricsActiveKey: map[string]any{lblSnssai: rhSnssaiA}},
	}}
	prevClient := mongoapi.CommonDBClient
	mongoapi.CommonDBClient = db
	t.Cleanup(func() { mongoapi.CommonDBClient = prevClient; rehydrated.Store(false) })
	rehydrated.Store(false)
	a0, b0 := active(t, slA), active(t, slB)
	if n, err := RehydrateActiveSessionMetrics(); err != nil || n != 2 {
		t.Fatalf("counted %d (%v), want 2 (the two valid records)", n, err)
	}
	if active(t, slA)-a0 != 1 || active(t, slB)-b0 != 1 {
		t.Errorf("gauge A %v B %v", active(t, slA)-a0, active(t, slB)-b0)
	}
	decActive(slA)
	decActive(slB)
}

// realistic fills the fields every real SM context has, so that the document round trip runs as
// in production (an empty access type does not unmarshal).
func realistic(c *SMContext) {
	c.AnType = models.ACCESSTYPE__3_GPP_ACCESS
	c.RatType = models.RATTYPE_NR
	c.UpCnxState = models.UPCNXSTATE_ACTIVATED
	c.AMFProfile.NfType = models.NFTYPE_AMF
	c.AMFProfile.NfStatus = models.NFSTATUS_REGISTERED
	c.SelectedPCFProfile.NfType = models.NFTYPE_PCF
	c.SelectedPCFProfile.NfStatus = models.NFSTATUS_REGISTERED
	c.HoState = models.HOSTATE_NONE
	c.PresenceInLadn = models.PRESENCESTATE_UNKNOWN
	c.DnnConfiguration.SscModes.DefaultSscMode = models.SSCMODE_SSC_MODE_1
	c.DnnConfiguration.PduSessionTypes.DefaultSessionType = models.PDUSESSIONTYPE_IPV4.Ptr()
}

// waitGone waits for the asynchronous delete of a document.
func (f *fakeSmDB) waitGone(t *testing.T, ref string) {
	t.Helper()
	for i := 0; i < 500; i++ {
		f.mu.Lock()
		_, ok := f.docs[ref]
		f.mu.Unlock()
		if !ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("document %s not deleted", ref)
}
