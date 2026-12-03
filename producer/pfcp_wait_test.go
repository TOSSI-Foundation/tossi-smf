// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package producer

import (
	"testing"
	"time"

	smf_context "github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
)

func waitTestContext() *smf_context.SMContext {
	return &smf_context.SMContext{
		SBIPFCPCommunicationChan: make(chan smf_context.PFCPSessionResponseStatus, 1),
		PendingUPF:               smf_context.PendingUPF{"10.0.0.1": true},
		SubPfcpLog:               logger.PfcpLog,
	}
}

// A release to a UPF that never answers ends with the timeout status instead of holding the session's lock for good.
func TestAwaitPfcpResponseEndsWhenNoAnswerComes(t *testing.T) {
	old := pfcpResponseWait
	pfcpResponseWait = 50 * time.Millisecond
	defer func() { pfcpResponseWait = old }()
	ctx := waitTestContext()
	start := time.Now()
	if got := awaitPfcpResponse(ctx, smf_context.SessionReleaseTimeout); got != smf_context.SessionReleaseTimeout {
		t.Fatalf("got %v, want SessionReleaseTimeout", got)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("waited %v", time.Since(start))
	}
	if len(ctx.PendingUPF) != 0 {
		t.Fatalf("PendingUPF not cleared: %v", ctx.PendingUPF)
	}
}

func TestAwaitPfcpResponseReturnsTheAnswer(t *testing.T) {
	ctx := waitTestContext()
	ctx.SBIPFCPCommunicationChan <- smf_context.SessionReleaseSuccess
	if got := awaitPfcpResponse(ctx, smf_context.SessionReleaseTimeout); got != smf_context.SessionReleaseSuccess {
		t.Fatalf("got %v, want SessionReleaseSuccess", got)
	}
}

// A late answer, left after a wait timed out, is not taken by the next request as its own.
func TestDrainDiscardsALateAnswer(t *testing.T) {
	ctx := waitTestContext()
	ctx.SBIPFCPCommunicationChan <- smf_context.SessionReleaseSuccess
	drainPfcpResponse(ctx)
	select {
	case v := <-ctx.SBIPFCPCommunicationChan:
		t.Fatalf("stale answer still there: %v", v)
	default:
	}
	drainPfcpResponse(ctx) // empty: does not block
}
