// SPDX-FileCopyrightText: 2026 Open Networking Foundation <info@opennetworking.org>
//
// SPDX-License-Identifier: Apache-2.0

package context

import (
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/nas/nasType"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/Tossi-libs/util/mongoapi"
	"github.com/TOSSI-Foundation/tossi-smf/metrics"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// sessionMetrics is the per-session bookkeeping behind the aggregate PDU session metrics. It is
// in-memory; the part needed after a restart (is the session counted as active, under which
// labels) is persisted with the SM context as MetricsActive.
//
// The labels are resolved once, when the request arrives, and reused for every later series of
// the same session. A gauge incremented under one label set and decremented under another would
// drift forever, and configuration can change while a session is up.
type sessionMetrics struct {
	snssai string
	dnn    string
	start  time.Time

	// outcomeRecorded makes the establishment outcome counted at most once, however many of the
	// failure paths a single establishment runs through (they can run on different goroutines).
	outcomeRecorded atomic.Bool
	// active is set when the session is counted in smf_pdu_sessions_active, and cleared by the
	// one removal allowed to decrement it.
	active atomic.Bool

	// The first release trigger seen for the session; written under SMLock.
	releaseInitiator string
	releaseCause     string
}

// sessionMetricLabels returns the snssai and dnn label values for a requested S-NSSAI and DNN.
//
// Only configured values are ever returned, so the label cardinality is bounded by the
// configuration whatever a UE asks for. The S-NSSAI is matched the way RetrieveDnnInformation
// matches it, including its SST-only fallback for a request without an SD.
func sessionMetricLabels(snssai *models.Snssai, dnn string) (snssaiLabel, dnnLabel string) {
	snssaiLabel, dnnLabel = metrics.LabelUnknown, metrics.LabelUnknown
	if snssai == nil {
		return
	}
	smfContext.RLock()
	defer smfContext.RUnlock()

	lookup := SNssai{Sst: snssai.GetSst(), Sd: snssai.GetSd()}
	for _, snssaiInfo := range SMF_Self().SnssaiInfos {
		exact := snssaiInfo.Snssai.Equal(&lookup)
		sstOnly := lookup.Sd == "" && lookup.Sst == snssaiInfo.Snssai.Sst
		if !exact && !sstOnly {
			continue
		}
		if exact {
			snssaiLabel = snssaiLabelValue(snssaiInfo.Snssai)
		} else if snssaiLabel == metrics.LabelUnknown {
			snssaiLabel = snssaiLabelValue(SNssai{Sst: lookup.Sst})
		}
		if _, ok := snssaiInfo.DnnInfos[dnn]; ok {
			dnnLabel = dnn
		}
	}
	return
}

// snssaiLabelValue formats an S-NSSAI as "SST", or "SST-SD" with the SD as lowercase hex.
func snssaiLabelValue(s SNssai) string {
	sst := strconv.Itoa(int(s.Sst))
	sd := strings.TrimPrefix(strings.ToLower(s.Sd), "0x")
	if sd == "" {
		return sst
	}
	return sst + "-" + sd
}

// RecordEstablishmentAttempt counts a PDU session establishment request and starts the setup
// clock at receivedAt, the time the CreateSmContext request was received.
func (smContext *SMContext) RecordEstablishmentAttempt(snssai *models.Snssai, dnn string, receivedAt time.Time) {
	m := &smContext.sessMetrics
	m.snssai, m.dnn = sessionMetricLabels(snssai, dnn)
	m.start = receivedAt
	metrics.IncPduSessEstablishmentAttempt(m.snssai, m.dnn)
}

// metricLabels returns the labels resolved for this session, resolving them now for a session
// that never went through RecordEstablishmentAttempt.
func (smContext *SMContext) metricLabels() (string, string) {
	m := &smContext.sessMetrics
	if m.snssai == "" {
		m.snssai, m.dnn = sessionMetricLabels(smContext.Snssai, smContext.Dnn)
	}
	return m.snssai, m.dnn
}

// RecordEstablishmentReject counts a rejected establishment. cause is a 5GSM cause name
// (metrics.Gsm5GSMCauseName) or one of the internal causes in package metrics. Only the first
// outcome of a session is counted.
func (smContext *SMContext) RecordEstablishmentReject(cause string) {
	if !smContext.sessMetrics.outcomeRecorded.CompareAndSwap(false, true) {
		return
	}
	snssai, dnn := smContext.metricLabels()
	metrics.IncPduSessEstablishmentOutcome(snssai, dnn, metrics.ResultReject, cause)
}

// RecordEstablishmentAccept counts an accepted establishment and marks the session active: it is
// called once the AMF has taken the N1N2 transfer carrying the PDU Session Establishment Accept,
// which is the point at which this SMF moves the session to SmStateActive. The caller holds
// SMLock, which orders this against RemoveSMContextLocked.
func (smContext *SMContext) RecordEstablishmentAccept() {
	m := &smContext.sessMetrics
	if !m.outcomeRecorded.CompareAndSwap(false, true) {
		return
	}
	snssai, dnn := smContext.metricLabels()
	metrics.IncPduSessEstablishmentOutcome(snssai, dnn, metrics.ResultAccept, metrics.CauseNone)
	if !m.start.IsZero() {
		metrics.ObservePduSessSetupDuration(snssai, dnn, time.Since(m.start))
	}
	// A session removed while the transfer was in flight is not active, and nothing would ever
	// take it back out of the gauge.
	if smContext.SMContextState != SmStateRelease && m.active.CompareAndSwap(false, true) {
		metrics.IncPduSessActive(snssai, dnn)
		smContext.MetricsActive = &PersistedSessionMetrics{Snssai: snssai, Dnn: dnn}
	}
}

// SetReleaseTrigger records who started the release of this session and the 5GSM cause, if any,
// for smf_pdu_session_releases_total. The first trigger wins: a release the UE asked for stays a
// UE release when the AMF follows up with its own request. The caller holds SMLock.
func (smContext *SMContext) SetReleaseTrigger(initiator, cause string) {
	m := &smContext.sessMetrics
	if m.releaseInitiator != "" {
		return
	}
	m.releaseInitiator, m.releaseCause = initiator, cause
}

// gsmCauseLabel names an optional 5GSM cause IE, or metrics.CauseNone when it is absent.
func gsmCauseLabel(cause *nasType.Cause5GSM) string {
	if cause == nil {
		return metrics.CauseNone
	}
	return metrics.Gsm5GSMCauseName(cause.GetCauseValue())
}

// recordSessionRemoved counts the release of an active session and takes it out of the active
// gauge. Called from RemoveSMContextLocked; a session that never became active is not a release,
// its failed establishment having been counted as an outcome instead. A removal with no recorded
// trigger was decided inside the core network (context replacement, restoration, rollback).
func (smContext *SMContext) recordSessionRemoved() {
	m := &smContext.sessMetrics
	if !m.active.CompareAndSwap(true, false) {
		return
	}
	snssai, dnn := smContext.metricLabels()
	initiator, cause := m.releaseInitiator, m.releaseCause
	if initiator == "" {
		initiator, cause = metrics.InitiatorNetwork, metrics.CauseNone
	}
	metrics.DecPduSessActive(snssai, dnn)
	metrics.IncPduSessRelease(snssai, dnn, initiator, cause)
	smContext.MetricsActive = nil
}

// PersistedSessionMetrics is what the SM context document records about the session's place in
// smf_pdu_sessions_active: the label values it was counted under (resolved once, at the request;
// a configuration change between restarts must not move its decrement to another series).
type PersistedSessionMetrics struct {
	Snssai string `json:"snssai" bson:"snssai"`
	Dnn    string `json:"dnn" bson:"dnn"`
}

// adoptPersistedMetrics marks a context reloaded from the database as counted in the active
// gauge when its document says so. It does NOT increment the gauge: the sessions the database
// held as active were counted once, by RehydrateActiveSessionMetrics, before this SMF served
// requests; a later release takes the session out exactly once (recordSessionRemoved).
func (smContext *SMContext) adoptPersistedMetrics() {
	p := smContext.MetricsActive
	if p == nil || !validLabel(p.Snssai) || !validLabel(p.Dnn) {
		smContext.MetricsActive = nil
		return
	}
	m := &smContext.sessMetrics
	m.snssai, m.dnn = p.Snssai, p.Dnn
	m.outcomeRecorded.Store(true) // its establishment outcome was counted before the restart
	m.active.Store(true)
}

// labelPattern bounds label values read back from the database: configured S-NSSAI ("1",
// "1-010203") and DNN values, or the metrics package's fixed values. A document whose labels do
// not match is not counted, so a corrupted document cannot create new series.
var labelPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{0,62}$`)

func validLabel(v string) bool { return labelPattern.MatchString(v) }

// MetricsActiveKey is the document field of SMContext.MetricsActive.
const MetricsActiveKey = "metricsActive"

// rehydrated makes RehydrateActiveSessionMetrics run once per process.
var rehydrated atomic.Bool

// RehydrateActiveSessionMetrics counts in smf_pdu_sessions_active the sessions the database holds
// as counted (a MetricsActive record), once per process. It must run before the SMF serves PFCP
// and SBI requests: a session loaded and released before it ran would otherwise be taken out of
// the gauge without having been counted. Documents written by an SMF without this record are
// not counted (and are not taken out when released): their state alone does not say whether the
// session was established. Returns the number of sessions counted.
func RehydrateActiveSessionMetrics() (int, error) {
	if !rehydrated.CompareAndSwap(false, true) {
		return 0, nil
	}
	docs, err := mongoapi.CommonDBClient.RestfulAPIGetMany(SmContextDataColl,
		bson.M{MetricsActiveKey: bson.M{"$type": "object"}})
	if err != nil {
		rehydrated.Store(false)
		return 0, err
	}
	n := 0
	for _, doc := range docs {
		snssai, dnn, ok := persistedLabels(doc[MetricsActiveKey])
		if !ok {
			continue
		}
		metrics.IncPduSessActive(snssai, dnn)
		n++
	}
	return n, nil
}

// persistedLabels reads a MetricsActive record from a document as the driver returns it.
func persistedLabels(v any) (snssai, dnn string, ok bool) {
	var m map[string]any
	switch x := v.(type) {
	case map[string]any:
		m = x
	case bson.M:
		m = x
	case bson.D:
		m = make(map[string]any, len(x))
		for _, e := range x {
			m[e.Key] = e.Value
		}
	default:
		return "", "", false
	}
	snssai, _ = m["snssai"].(string)
	dnn, _ = m["dnn"].(string)
	return snssai, dnn, validLabel(snssai) && validLabel(dnn)
}
