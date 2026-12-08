// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package producer

import (
	"testing"

	"github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/prometheus/client_golang/prometheus"
)

// restorationNode is the UPF address of the test.
const restorationNode = "10.99.0.1"

func restorationOutcome(t *testing.T, outcome string) float64 {
	t.Helper()
	fams, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fams {
		if f.GetName() != "smf_upf_restoration_sessions_total" {
			continue
		}
		for _, m := range f.GetMetric() {
			l := map[string]string{}
			for _, p := range m.GetLabel() {
				l[p.GetName()] = p.GetValue()
			}
			if l["upf"] == restorationNode && l["outcome"] == outcome {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

// TestRefusedSessionsAreAllCounted: every session the UPF refused is counted once, as released
// or as release_failed, so restored / (restored + released + release_failed) has the whole
// population of attempted re-installs in its denominator.
func TestRefusedSessionsAreAllCounted(t *testing.T) {
	unrestored := []*context.SMContext{
		sessionOn(t, "imsi-208930000000791", 1, restarted),
		sessionOn(t, "imsi-208930000000792", 2, restarted),
		sessionOn(t, "imsi-208930000000793", 3, restarted),
	}
	r0, f0 := restorationOutcome(t, "released"), restorationOutcome(t, "release_failed")
	notReleased := resolveUnrestorable(unrestored, restorationNode)
	released := restorationOutcome(t, "released") - r0
	failed := restorationOutcome(t, "release_failed") - f0
	if released+failed != float64(len(unrestored)) || failed != float64(notReleased) {
		t.Errorf("released %v + release_failed %v, want %d in all and release_failed = %d not released",
			released, failed, len(unrestored), notReleased)
	}
}
