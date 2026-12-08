// SPDX-FileCopyrightText: 2026 Open Networking Foundation <info@opennetworking.org>
//
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"strings"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/nas/nasMessage"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

// read returns the current value of a single counter, gauge or histogram (its sample count).
func read(t *testing.T, c prometheus.Metric) float64 {
	t.Helper()
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		t.Fatalf("reading metric: %v", err)
	}
	switch {
	case m.Counter != nil:
		return m.GetCounter().GetValue()
	case m.Gauge != nil:
		return m.GetGauge().GetValue()
	case m.Histogram != nil:
		return float64(m.GetHistogram().GetSampleCount())
	}
	return 0
}

func TestGsm5GSMCauseName(t *testing.T) {
	cases := map[uint8]string{
		nasMessage.Cause5GSMInsufficientResources:                       "Cause5GSMInsufficientResources",
		nasMessage.Cause5GSMMissingOrUnknownDNNInASlice:                 "Cause5GSMMissingOrUnknownDNNInASlice",
		nasMessage.Cause5GSMRequestRejectedUnspecified:                  "Cause5GSMRequestRejectedUnspecified",
		nasMessage.Cause5GSMInsufficientResourcesForSpecificSliceAndDNN: "Cause5GSMInsufficientResourcesForSpecificSliceAndDNN",
		nasMessage.Cause5GSMPDUSessionTypeIPv4OnlyAllowed:               "Cause5GSMPDUSessionTypeIPv4OnlyAllowed",
		nasMessage.Cause5GSMRegularDeactivation:                         "Cause5GSMRegularDeactivation",
		0x00:                                                            LabelUnknown,
		0xfe:                                                            LabelUnknown,
	}
	for value, want := range cases {
		if got := Gsm5GSMCauseName(value); got != want {
			t.Errorf("Gsm5GSMCauseName(0x%02x) = %q, want %q", value, got, want)
		}
	}
}

// Every name must be a distinct constant name, so no two cause values share a series.
func TestGsm5GSMCauseNamesAreDistinct(t *testing.T) {
	seen := make(map[string]uint8)
	for value, name := range gsm5GSMCauseNames {
		if !strings.HasPrefix(name, "Cause5GSM") {
			t.Errorf("0x%02x: %q is not a nasMessage constant name", value, name)
		}
		if other, dup := seen[name]; dup {
			t.Errorf("%q names both 0x%02x and 0x%02x", name, other, value)
		}
		seen[name] = value
	}
}

func TestPduSessionMetricHelpers(t *testing.T) {
	const snssai, dnn = "1-010203", "metrics-test"

	IncPduSessEstablishmentAttempt(snssai, dnn)
	if got := read(t, smfStats.pduSessEstAttempts.WithLabelValues(snssai, dnn)); got != 1 {
		t.Errorf("attempts = %v, want 1", got)
	}

	IncPduSessEstablishmentOutcome(snssai, dnn, ResultReject, Gsm5GSMCauseName(nasMessage.Cause5GSMInsufficientResources))
	if got := read(t, smfStats.pduSessEstOutcomes.WithLabelValues(snssai, dnn, ResultReject,
		"Cause5GSMInsufficientResources")); got != 1 {
		t.Errorf("reject outcomes = %v, want 1", got)
	}

	IncPduSessActive(snssai, dnn)
	IncPduSessActive(snssai, dnn)
	DecPduSessActive(snssai, dnn)
	if got := read(t, smfStats.pduSessActive.WithLabelValues(snssai, dnn)); got != 1 {
		t.Errorf("active = %v, want 1", got)
	}

	IncPduSessRelease(snssai, dnn, InitiatorUE, CauseNone)
	if got := read(t, smfStats.pduSessReleases.WithLabelValues(snssai, dnn, InitiatorUE, CauseNone)); got != 1 {
		t.Errorf("releases = %v, want 1", got)
	}

	ObservePduSessSetupDuration(snssai, dnn, 120*time.Millisecond)
	if got := read(t, smfStats.pduSessSetupTime.WithLabelValues(snssai, dnn).(prometheus.Metric)); got != 1 {
		t.Errorf("setup duration observations = %v, want 1", got)
	}
}
