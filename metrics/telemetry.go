// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
//
// SPDX-License-Identifier: Apache-2.0

/*
* Handles statistics for SMF
*
 */

package metrics

import (
	"net/http"

	"github.com/TOSSI-Foundation/tossi-smf/logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// SmfStats captures SMF level stats
type SmfStats struct {
	n11Msg    *prometheus.CounterVec
	n4Msg     *prometheus.CounterVec
	svcNrfMsg *prometheus.CounterVec
	svcPcfMsg *prometheus.CounterVec
	svcUdmMsg *prometheus.CounterVec
	sessions  *prometheus.GaugeVec

	// upfRestoration counts what happened to each session after a UPF restarted, and
	// upfUnrestored is how many of that UPF's sessions are currently not carrying traffic.
	//
	// These exist because the failure they describe is silent by construction. Before this,
	// every signal an operator could read reported health after a UPF restart: the association
	// reached its established state, heartbeats continued, and no error was logged, while every
	// session on that UPF forwarded nothing. A restoration that partially succeeds reproduces
	// exactly that ambiguity unless its outcome is counted.
	//
	// Labelled by UPF, never by subscriber. A per-session label here would put a SUPI in a
	// metrics endpoint.
	upfRestoration *prometheus.CounterVec
	upfUnrestored  *prometheus.GaugeVec

	// PDU session aggregates, labelled by configured S-NSSAI and DNN only (see pdu_session.go).
	// None of these carries a per-UE value: no SUPI, GPSI, PEI, UE IP, PDU session ID or SM
	// context ref.
	pduSessEstAttempts *prometheus.CounterVec
	pduSessEstOutcomes *prometheus.CounterVec
	pduSessActive      *prometheus.GaugeVec
	pduSessReleases    *prometheus.CounterVec
	pduSessSetupTime   *prometheus.HistogramVec

	// pduSessEstEvents counts the PDU_SES_EST events this SMF generates (TS 29.508 Nsmf_EventExposure)
	// at the point it generates them: an internal counter for the NWDAF's delivery reconciliation,
	// not a TS 28.552 measurement, and independent of pduSessEstOutcomes (whose definition is
	// unchanged). Labels: this SMF's NF instance ID (a new process has a new ID, and starts from 0)
	// and the DNN; nothing per UE or per session.
	pduSessEstEvents *prometheus.CounterVec
}

var smfStats *SmfStats

// msgCounterLabels is the shared label set for the per-interface message counters below.
var msgCounterLabels = []string{"smf_id", "msg_type", "direction", "result", "reason"}

// labelUpf is the user-plane label shared by the counters below.
const labelUpf = "upf"

func initSmfStats() *SmfStats {
	return &SmfStats{
		n11Msg: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "n11_messages_total",
			Help: "N11 interface counters",
		}, msgCounterLabels),

		n4Msg: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "n4_messages_total",
			Help: "N4 interface counters",
		}, msgCounterLabels),

		svcNrfMsg: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nrf_messages_total",
			Help: "NRF service counters",
		}, msgCounterLabels),

		svcPcfMsg: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pcf_messages_total",
			Help: "PCF service counters",
		}, msgCounterLabels),

		svcUdmMsg: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "udm_messages_total",
			Help: "UDM service counters",
		}, msgCounterLabels),

		sessions: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "smf_pdu_sessions",
			Help: "Number of SMF PDU sessions currently in the SMF",
		}, []string{"node_id"}),

		upfRestoration: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "smf_upf_restoration_sessions_total",
			Help: "Sessions handled after a UPF restart, by outcome",
		}, []string{"id", labelUpf, "outcome"}),

		upfUnrestored: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "smf_upf_unrestored_sessions",
			Help: "Sessions on a UPF that are not carrying traffic after a restart",
		}, []string{"id", labelUpf}),

		pduSessEstAttempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "smf_pdu_session_establishment_attempts_total",
			Help: "PDU session establishment requests (CreateSmContext) received",
		}, []string{labelSnssai, labelDnn}),

		pduSessEstOutcomes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "smf_pdu_session_establishment_outcomes_total",
			Help: "PDU session establishment outcomes, by result and 5GSM cause",
		}, []string{labelSnssai, labelDnn, "result", "cause"}),

		pduSessActive: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "smf_pdu_sessions_active",
			Help: "PDU sessions that completed establishment and have not been released",
		}, []string{labelSnssai, labelDnn}),

		pduSessReleases: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "smf_pdu_session_releases_total",
			Help: "Established PDU sessions released, by initiator and 5GSM cause",
		}, []string{labelSnssai, labelDnn, "initiator", "cause"}),

		pduSessSetupTime: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "smf_pdu_session_setup_duration_seconds",
			Help:    "Time from CreateSmContext receipt to the session becoming active",
			Buckets: pduSessSetupBuckets,
		}, []string{labelSnssai, labelDnn}),

		pduSessEstEvents: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "smf_pdu_session_established_events_total",
			Help: "PDU_SES_EST events generated (a session's first transition to the active state, " +
				"counted whether or not any subscription is notified); internal, not a TS 28.552 measurement",
		}, []string{"id", labelDnn}),
	}
}

func (ps *SmfStats) register() error {
	if err := prometheus.Register(ps.n11Msg); err != nil {
		return err
	}
	if err := prometheus.Register(ps.n4Msg); err != nil {
		return err
	}
	if err := prometheus.Register(ps.svcNrfMsg); err != nil {
		return err
	}
	if err := prometheus.Register(ps.svcPcfMsg); err != nil {
		return err
	}
	if err := prometheus.Register(ps.svcUdmMsg); err != nil {
		return err
	}
	if err := prometheus.Register(ps.sessions); err != nil {
		return err
	}
	if err := prometheus.Register(ps.upfRestoration); err != nil {
		return err
	}
	if err := prometheus.Register(ps.upfUnrestored); err != nil {
		return err
	}
	if err := prometheus.Register(ps.pduSessEstAttempts); err != nil {
		return err
	}
	if err := prometheus.Register(ps.pduSessEstOutcomes); err != nil {
		return err
	}
	if err := prometheus.Register(ps.pduSessActive); err != nil {
		return err
	}
	if err := prometheus.Register(ps.pduSessReleases); err != nil {
		return err
	}
	if err := prometheus.Register(ps.pduSessSetupTime); err != nil {
		return err
	}
	if err := prometheus.Register(ps.pduSessEstEvents); err != nil {
		return err
	}
	return nil
}

func init() {
	smfStats = initSmfStats()

	if err := smfStats.register(); err != nil {
		logger.KafkaLog.Panicw("SMF Stats register failed")
	}
}

// InitMetrics initialises SMF stats
func InitMetrics() {
	http.Handle("/metrics", promhttp.Handler())
	err := http.ListenAndServe(":9089", nil)
	if err != nil {
		logger.KafkaLog.Fatalw("Failed to start metrics server", "error", err)
	}
}

// IncrementN11MsgStats increments message level stats
func IncrementN11MsgStats(smfID, msgType, direction, result, reason string) {
	smfStats.n11Msg.WithLabelValues(smfID, msgType, direction, result, reason).Inc()
}

// IncrementN4MsgStats increments message level stats
func IncrementN4MsgStats(smfID, msgType, direction, result, reason string) {
	smfStats.n4Msg.WithLabelValues(smfID, msgType, direction, result, reason).Inc()
}

// IncrementSvcNrfMsgStats increments message level stats
func IncrementSvcNrfMsgStats(smfID, msgType, direction, result, reason string) {
	smfStats.svcNrfMsg.WithLabelValues(smfID, msgType, direction, result, reason).Inc()
}

// IncrementSvcPcfMsgStats increments message level stats
func IncrementSvcPcfMsgStats(smfID, msgType, direction, result, reason string) {
	smfStats.svcPcfMsg.WithLabelValues(smfID, msgType, direction, result, reason).Inc()
}

// IncrementSvcUdmMsgStats increments message level stats
func IncrementSvcUdmMsgStats(smfID, msgType, direction, result, reason string) {
	smfStats.svcUdmMsg.WithLabelValues(smfID, msgType, direction, result, reason).Inc()
}

// SetSessStats maintains Session level stats
func SetSessStats(nodeId string, count uint64) {
	smfStats.sessions.WithLabelValues(nodeId).Set(float64(count))
}

// smf_pdu_session_profile (one series per active session, labelled with the SUPI and the UE
// address) was removed: no subscriber identifier on /metrics (privacy). The number of active
// sessions per S-NSSAI and DNN is smf_pdu_sessions_active (restart-safe).

// AddUpfRestorationStats records the outcome for sessions handled after a UPF restart. The counts
// are kept apart on purpose: a restoration that restored some sessions and released the rest must
// not be reportable as simply having completed.
//
// The outcome is one of six, and a dashboard should expect all of them:
//
//	restored       - re-installed on the node and carrying traffic again
//	released       - torn down because the node would not accept it back
//	release_failed - refused by the node, and its release failed too (still without service)
//	skipped      - not attempted: busy, purged, or no longer live
//	unexaminable - nothing could be learned about it, so it is not known to be healthy
//	gone         - no longer anchored on this node when the wave reached it
func AddUpfRestorationStats(smfID, upf, outcome string, count int) {
	if count <= 0 {
		return
	}
	smfStats.upfRestoration.WithLabelValues(smfID, upf, outcome).Add(float64(count))
}

// SetUpfUnrestoredSessions records how many of a UPF's sessions are not carrying traffic. It is set
// to zero on a restoration that leaves none behind, so a UPF that has recovered stops reporting a
// backlog it no longer has.
func SetUpfUnrestoredSessions(smfID, upf string, count int) {
	smfStats.upfUnrestored.WithLabelValues(smfID, upf).Set(float64(count))
}
