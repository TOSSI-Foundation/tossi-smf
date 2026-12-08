// SPDX-FileCopyrightText: 2026 Open Networking Foundation <info@opennetworking.org>
//
// SPDX-License-Identifier: Apache-2.0

package context

import (
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/nas/nasMessage"
	"github.com/TOSSI-Foundation/Tossi-libs/nas/nasType"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/tossi-smf/factory"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// withSessionMetricsConfig installs a slice/DNN configuration and a Kafka-disabled SMF config for
// the duration of a test.
func withSessionMetricsConfig(t *testing.T) {
	t.Helper()
	prevInfos := smfContext.SnssaiInfos
	prevConfig := factory.SmfConfig
	t.Cleanup(func() {
		smfContext.SnssaiInfos = prevInfos
		factory.SmfConfig = prevConfig
	})
	disabled := false
	factory.SmfConfig = factory.Config{
		Configuration: &factory.Configuration{
			KafkaInfo: factory.KafkaInfo{EnableKafka: &disabled},
		},
	}
	smfContext.SnssaiInfos = []SnssaiSmfInfo{
		{
			Snssai:   SNssai{Sst: 1, Sd: "010203"},
			DnnInfos: map[string]*SnssaiSmfDnnInfo{"internet": {}},
		},
		{
			Snssai:   SNssai{Sst: 2, Sd: "0A0B0C"},
			DnnInfos: map[string]*SnssaiSmfDnnInfo{"ims": {}},
		},
		{
			Snssai:   SNssai{Sst: 3},
			DnnInfos: map[string]*SnssaiSmfDnnInfo{"iot": {}},
		},
	}
}

// metricValue returns the value of the series of family with exactly the given labels: the counter
// or gauge value, or the sample count of a histogram. A missing series is 0.
func metricValue(t *testing.T, family string, labels prometheus.Labels) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gathering metrics: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() != family {
			continue
		}
		for _, m := range mf.GetMetric() {
			if !labelsEqual(m.GetLabel(), labels) {
				continue
			}
			switch {
			case m.Counter != nil:
				return m.GetCounter().GetValue()
			case m.Gauge != nil:
				return m.GetGauge().GetValue()
			case m.Histogram != nil:
				return float64(m.GetHistogram().GetSampleCount())
			}
		}
	}
	return 0
}

func labelsEqual(got []*dto.LabelPair, want prometheus.Labels) bool {
	if len(got) != len(want) {
		return false
	}
	for _, l := range got {
		if want[l.GetName()] != l.GetValue() {
			return false
		}
	}
	return true
}

func TestSessionMetricLabelsOnlyReturnConfiguredValues(t *testing.T) {
	withSessionMetricsConfig(t)

	cases := []struct {
		name       string
		snssai     *models.Snssai
		dnn        string
		wantSnssai string
		wantDnn    string
	}{
		{"configured slice and DNN", &models.Snssai{Sst: 1, Sd: openapi.PtrString("010203")}, "internet", "1-010203", "internet"},
		{"SD rendered as lowercase hex", &models.Snssai{Sst: 2, Sd: openapi.PtrString("0A0B0C")}, "ims", "2-0a0b0c", "ims"},
		{"slice without SD", &models.Snssai{Sst: 3}, "iot", "3", "iot"},
		{"SST-only fallback for a request without SD", &models.Snssai{Sst: 1}, "internet", "1", "internet"},
		{"DNN not configured in the slice", &models.Snssai{Sst: 1, Sd: openapi.PtrString("010203")}, "ims", "1-010203", "unknown"},
		{"slice not configured", &models.Snssai{Sst: 9, Sd: openapi.PtrString("ffffff")}, "internet", "unknown", "unknown"},
		{"SD not configured", &models.Snssai{Sst: 1, Sd: openapi.PtrString("999999")}, "internet", "unknown", "unknown"},
		{"no S-NSSAI", nil, "internet", "unknown", "unknown"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotSnssai, gotDnn := sessionMetricLabels(tc.snssai, tc.dnn)
			if gotSnssai != tc.wantSnssai || gotDnn != tc.wantDnn {
				t.Errorf("got (%q, %q), want (%q, %q)", gotSnssai, gotDnn, tc.wantSnssai, tc.wantDnn)
			}
		})
	}
}

func TestEstablishmentAcceptActivationAndRelease(t *testing.T) {
	withSessionMetricsConfig(t)
	sl := prometheus.Labels{"snssai": "1-010203", "dnn": "internet"}
	accept := prometheus.Labels{"snssai": "1-010203", "dnn": "internet", "result": "accept", "cause": "none"}
	released := prometheus.Labels{"snssai": "1-010203", "dnn": "internet", "initiator": "ue", "cause": "Cause5GSMRegularDeactivation"}

	attempts0 := metricValue(t, "smf_pdu_session_establishment_attempts_total", sl)
	accepts0 := metricValue(t, "smf_pdu_session_establishment_outcomes_total", accept)
	active0 := metricValue(t, "smf_pdu_sessions_active", sl)
	setups0 := metricValue(t, "smf_pdu_session_setup_duration_seconds", sl)
	releases0 := metricValue(t, "smf_pdu_session_releases_total", released)

	smContext := NewSMContext("imsi-208930000077001", 5)
	smContext.RecordEstablishmentAttempt(&models.Snssai{Sst: 1, Sd: openapi.PtrString("010203")}, "internet",
		time.Now().Add(-50*time.Millisecond))
	smContext.RecordEstablishmentAccept()
	smContext.RecordEstablishmentAccept() // a second accept for the same session is not a second outcome

	if got := metricValue(t, "smf_pdu_session_establishment_attempts_total", sl) - attempts0; got != 1 {
		t.Errorf("attempts: got +%v, want +1", got)
	}
	if got := metricValue(t, "smf_pdu_session_establishment_outcomes_total", accept) - accepts0; got != 1 {
		t.Errorf("accepts: got +%v, want +1", got)
	}
	if got := metricValue(t, "smf_pdu_sessions_active", sl) - active0; got != 1 {
		t.Errorf("active: got %+v, want +1", got)
	}
	if got := metricValue(t, "smf_pdu_session_setup_duration_seconds", sl) - setups0; got != 1 {
		t.Errorf("setup duration observations: got +%v, want +1", got)
	}

	// The UE asks for the release; the AMF's follow-up must not relabel it.
	if got := gsmCauseLabel(nil); got != "none" {
		t.Errorf("absent 5GSM cause IE: got %q, want none", got)
	}
	cause := nasType.NewCause5GSM(nasMessage.PDUSessionReleaseRequestCause5GSMType)
	cause.SetCauseValue(nasMessage.Cause5GSMRegularDeactivation)
	smContext.SetReleaseTrigger("ue", gsmCauseLabel(cause))
	smContext.SetReleaseTrigger("network", "none")

	RemoveSMContext(smContext.Ref)
	RemoveSMContextLocked(smContext) // a repeated removal must not count twice

	if got := metricValue(t, "smf_pdu_sessions_active", sl) - active0; got != 0 {
		t.Errorf("active after release: got %+v, want back to the starting value", got)
	}
	if got := metricValue(t, "smf_pdu_session_releases_total", released) - releases0; got != 1 {
		t.Errorf("releases (ue, RegularDeactivation): got +%v, want +1", got)
	}
}

func TestEstablishmentRejectIsTheOnlyOutcomeAndNeverActivates(t *testing.T) {
	withSessionMetricsConfig(t)
	sl := prometheus.Labels{"snssai": "unknown", "dnn": "unknown"}
	reject := prometheus.Labels{"snssai": "unknown", "dnn": "unknown", "result": "reject", "cause": "Cause5GSMMissingOrUnknownDNNInASlice"}
	accept := prometheus.Labels{"snssai": "unknown", "dnn": "unknown", "result": "accept", "cause": "none"}
	anyRelease := prometheus.Labels{"snssai": "unknown", "dnn": "unknown", "initiator": "network", "cause": "none"}

	rejects0 := metricValue(t, "smf_pdu_session_establishment_outcomes_total", reject)
	accepts0 := metricValue(t, "smf_pdu_session_establishment_outcomes_total", accept)
	active0 := metricValue(t, "smf_pdu_sessions_active", sl)
	releases0 := metricValue(t, "smf_pdu_session_releases_total", anyRelease)

	smContext := NewSMContext("imsi-208930000077002", 6)
	smContext.RecordEstablishmentAttempt(&models.Snssai{Sst: 7}, "not-configured", time.Now())
	// The real reject builder, with a key the create handler uses: the cause must be the one it
	// puts in the NAS message.
	smContext.GeneratePDUSessionEstablishmentReject("DnnNotSupported")
	smContext.RecordEstablishmentAccept() // too late: the outcome is already counted

	if got := metricValue(t, "smf_pdu_session_establishment_outcomes_total", reject) - rejects0; got != 1 {
		t.Errorf("rejects: got +%v, want +1", got)
	}
	if got := metricValue(t, "smf_pdu_session_establishment_outcomes_total", accept) - accepts0; got != 0 {
		t.Errorf("accepts: got +%v, want 0", got)
	}

	RemoveSMContext(smContext.Ref)
	if got := metricValue(t, "smf_pdu_sessions_active", sl) - active0; got != 0 {
		t.Errorf("active: got %+v, want unchanged", got)
	}
	if got := metricValue(t, "smf_pdu_session_releases_total", anyRelease) - releases0; got != 0 {
		t.Errorf("a session that never became active was counted as released: +%v", got)
	}
}

func TestAcceptAfterRemovalDoesNotLeakIntoActiveGauge(t *testing.T) {
	withSessionMetricsConfig(t)
	sl := prometheus.Labels{"snssai": "3", "dnn": "iot"}
	active0 := metricValue(t, "smf_pdu_sessions_active", sl)

	smContext := NewSMContext("imsi-208930000077003", 7)
	smContext.RecordEstablishmentAttempt(&models.Snssai{Sst: 3}, "iot", time.Now())
	RemoveSMContext(smContext.Ref) // e.g. replaced while the N1N2 transfer was in flight
	smContext.RecordEstablishmentAccept()

	if got := metricValue(t, "smf_pdu_sessions_active", sl) - active0; got != 0 {
		t.Errorf("active: got %+v, want unchanged", got)
	}
}

func TestReleaseWithoutTriggerIsNetworkInitiated(t *testing.T) {
	withSessionMetricsConfig(t)
	released := prometheus.Labels{"snssai": "2-0a0b0c", "dnn": "ims", "initiator": "network", "cause": "none"}
	releases0 := metricValue(t, "smf_pdu_session_releases_total", released)

	smContext := NewSMContext("imsi-208930000077004", 8)
	smContext.RecordEstablishmentAttempt(&models.Snssai{Sst: 2, Sd: openapi.PtrString("0A0B0C")}, "ims", time.Now())
	smContext.RecordEstablishmentAccept()
	RemoveSMContext(smContext.Ref)

	if got := metricValue(t, "smf_pdu_session_releases_total", released) - releases0; got != 1 {
		t.Errorf("releases (network, none): got +%v, want +1", got)
	}
}

// TestSessionMetricsCarryNoPerUeValues checks that after a full session lifecycle no label value
// of the new families is a subscriber identity, UE address, PDU session ID or SM context ref.
func TestSessionMetricsCarryNoPerUeValues(t *testing.T) {
	withSessionMetricsConfig(t)
	const supi = "imsi-208930000077005"
	smContext := NewSMContext(supi, 9)
	smContext.Supi = supi
	smContext.Gpsi = "msisdn-0900000005"
	smContext.RecordEstablishmentAttempt(&models.Snssai{Sst: 1, Sd: openapi.PtrString("010203")}, "internet", time.Now())
	smContext.RecordEstablishmentAccept()
	RemoveSMContext(smContext.Ref)

	forbidden := []string{supi, smContext.Gpsi, smContext.Ref, "9"}
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gathering metrics: %v", err)
	}
	for _, mf := range families {
		if !strings.HasPrefix(mf.GetName(), "smf_pdu_session_establishment_") &&
			mf.GetName() != "smf_pdu_sessions_active" &&
			mf.GetName() != "smf_pdu_session_releases_total" &&
			mf.GetName() != "smf_pdu_session_setup_duration_seconds" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				for _, f := range forbidden {
					if l.GetValue() == f {
						t.Errorf("%s has label %s=%q, a per-UE value", mf.GetName(), l.GetName(), l.GetValue())
					}
				}
			}
		}
	}
}
