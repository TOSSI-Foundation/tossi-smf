// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

//go:build mongo

package context

// The active-session gauge across a restart against a REAL MongoDB (SMF_TEST_MONGO_URL, a
// throw-away mongod): the production setup (SetupSmfCollection), synchronous and asynchronous
// writes, the rehydration query ($type: object) and the driver's decoding of the nested record.
// Run: go test -c -tags mongo ./context/ and execute the binary next to a mongod.

import (
	"os"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/util/mongoapi"
	"github.com/TOSSI-Foundation/tossi-smf/factory"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestActiveGaugeRestartWithMongo(t *testing.T) {
	url := os.Getenv("SMF_TEST_MONGO_URL")
	if url == "" {
		t.Skip("SMF_TEST_MONGO_URL not set")
	}
	withSessionMetricsConfig(t)
	factory.SmfConfig.Configuration.EnableDbStore = true
	factory.SmfConfig.Configuration.Mongodb = &factory.Mongodb{Url: url}
	factory.SmfConfig.Configuration.SmfDbName = "smf_rehydration_test"
	SetupSmfCollection()
	t.Cleanup(func() { rehydrated.Store(false) })

	a0, b0 := active(t, slA), active(t, slB)
	a1, a2 := newSession(t, 1, rhSdA, rhDnnA, true), newSession(t, 1, rhSdA, rhDnnA, true)
	b1 := newSession(t, 2, rhSdB, rhDnnB, true)
	pending := newSession(t, 1, rhSdA, rhDnnA, false)
	for _, c := range []*SMContext{a1, a2, b1, pending} {
		StoreSmContextInDB(c)
	}
	// The record as stored and read back by the driver.
	doc, err := mongoapi.CommonDBClient.RestfulAPIGetOne(SmContextDataColl, bson.M{refFilterKey: a1.Ref})
	if err != nil || doc == nil {
		t.Fatalf("stored document: %v", err)
	}
	if s, d, ok := persistedLabels(doc[MetricsActiveKey]); !ok || s != rhSnssaiA || d != rhDnnA {
		t.Fatalf("metricsActive read back as %T %v", doc[MetricsActiveKey], doc[MetricsActiveKey])
	}

	// Restart.
	smContextPool.Range(func(k, _ any) bool { smContextPool.Delete(k); return true })
	for i := 0; i < 2; i++ {
		decActive(slA)
	}
	decActive(slB)
	rehydrated.Store(false)
	n, err := RehydrateActiveSessionMetrics()
	if err != nil || n != 3 {
		t.Fatalf("rehydration against MongoDB counted %d (%v), want 3 (the pending session is not counted)", n, err)
	}
	if active(t, slA)-a0 != 2 || active(t, slB)-b0 != 1 {
		t.Fatalf("after restart: A %v B %v", active(t, slA)-a0, active(t, slB)-b0)
	}

	// Lazy load and release: out of the gauge once; the document is deleted.
	if GetSMContext(a1.Ref) == nil {
		t.Fatal("lazy load from MongoDB failed")
	}
	RemoveSMContext(a1.Ref)
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if d, gerr := mongoapi.CommonDBClient.RestfulAPIGetOne(SmContextDataColl, bson.M{refFilterKey: a1.Ref}); gerr == nil && d == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if active(t, slA)-a0 != 1 {
		t.Fatalf("after release: A %v, want 1", active(t, slA)-a0)
	}

	// A second restart counts exactly the remaining active sessions.
	smContextPool.Range(func(k, _ any) bool { smContextPool.Delete(k); return true })
	decActive(slA)
	decActive(slB)
	rehydrated.Store(false)
	if n, err := RehydrateActiveSessionMetrics(); err != nil || n != 2 {
		t.Fatalf("second restart counted %d (%v), want 2", n, err)
	}
	if active(t, slA)-a0 != 1 || active(t, slB)-b0 != 1 {
		t.Fatalf("after second restart: A %v B %v", active(t, slA)-a0, active(t, slB)-b0)
	}
}
