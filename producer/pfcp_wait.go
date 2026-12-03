// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package producer

import (
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"os"
	"time"

	smf_context "github.com/TOSSI-Foundation/tossi-smf/context"
)

// pfcpResponseWait bounds every wait for the answer to a PFCP request a session sent. It is above the PFCP
// transport's own retry cycle (3 resends 3 s apart, 15 s for an answer), so the transport's timeout answer still
// arrives first when it fires, and below the AMF's 30 s limit for a session request, so a request that had to wait for
// a stuck one is still answered. SMF_PFCP_RESPONSE_WAIT (a Go duration) overrides it.
var pfcpResponseWait = func() time.Duration {
	if d, err := time.ParseDuration(os.Getenv("SMF_PFCP_RESPONSE_WAIT")); err == nil && d > 0 {
		return d
	}
	return 20 * time.Second
}()

// awaitPfcpResponse returns the answer to the PFCP request this session just sent, or onTimeout when none comes within
// pfcpResponseWait.
//
// Unbounded, a request whose answer is never signalled -- to a UPF that is gone, or one the response handlers do not
// signal for (a state gate, a PendingUPF entry nobody answers) -- left its handler parked here for good, holding
// SMLock; every later request for that session waited behind it, and a UE's new PDU session purges its old context
// under that very lock: the UE registered and got no PDU session again (live 2026-10-30, after the UPF was replaced
// while a release was in flight). Callers hold SMLock, as the response handlers do, so PendingUPF is cleared safely.
func awaitPfcpResponse(smContext *smf_context.SMContext, onTimeout smf_context.PFCPSessionResponseStatus) smf_context.PFCPSessionResponseStatus {
	timer := time.NewTimer(pfcpResponseWait)
	defer timer.Stop()
	select {
	case status := <-smContext.SBIPFCPCommunicationChan:
		return status
	case <-timer.C:
		smContext.SubPfcpLog.Errorw("No PFCP answer within: handled as", "pfcp_response_wait", tossilog.Text(pfcpResponseWait), "on_timeout", tossilog.Text(onTimeout))
		// answers nobody will give no longer hold back the signal for the next request of this session
		smContext.PendingUPF = make(smf_context.PendingUPF)
		return onTimeout
	}
}

// drainPfcpResponse discards an answer left in the session's channel by a request whose wait already ended (a late
// answer after awaitPfcpResponse timed out), so the next request does not take it for its own. Non-blocking.
func drainPfcpResponse(smContext *smf_context.SMContext) {
	select {
	case stale := <-smContext.SBIPFCPCommunicationChan:
		smContext.SubPfcpLog.Warnw("Discarded a late PFCP answer from an earlier request", "stale", tossilog.Text(stale))
	default:
	}
}
