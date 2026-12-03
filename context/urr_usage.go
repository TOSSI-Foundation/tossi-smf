// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

// Per-subscriber (SUPI) persistent volume accounting.
//
// The URR the SMF installs on the UPF enforces a quota per *PDU session* — its
// counter starts at 0 every time a session is created. On its own that lets a
// subscriber reset their data cap simply by re-attaching (e.g. airplane mode
// off/on), because a new session = a fresh URR = a fresh 0.
//
// To close that loophole we keep a running total of the bytes each SUPI has
// consumed across sessions, updated from the URR Usage Reports the UPF sends
// (threshold / quota / final-on-deletion), and at session establishment we
// install quota = cap - alreadyUsed instead of the full cap. Identity is the
// SUPI (cryptographically authenticated via the SIM), so a new UE IP on
// re-attach is irrelevant.

package context

import (
	"sync"

	"github.com/TOSSI-Foundation/Tossi-libs/util/mongoapi"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// SubUsageColl stores { supi, usedBytes } in the SMF's DB (tossi_smf).
const SubUsageColl = "smf.data.subUsage"

// sessionCredited maps a session's local SEID -> the cumulative session volume
// already credited to its subscriber. UPF Usage Reports carry the *cumulative*
// session volume, so we credit only the delta since the last report to avoid
// double-counting across threshold -> quota -> final reports.
var sessionCredited sync.Map // seid(uint64) -> uint64

// memUsage is an in-memory fallback/cache used when the DB store is unavailable.
var memUsage sync.Map // supi(string) -> uint64

func dbAvailable() bool { return mongoapi.CommonDBClient != nil }

func toUint64(v interface{}) uint64 {
	switch n := v.(type) {
	case int64:
		if n > 0 {
			return uint64(n)
		}
	case int32:
		if n > 0 {
			return uint64(n)
		}
	case float64:
		if n > 0 {
			return uint64(n)
		}
	case uint64:
		return n
	}
	return 0
}

// GetSubUsedBytes returns the bytes this subscriber has already consumed across
// past (and the current) session(s).
func GetSubUsedBytes(supi string) uint64 {
	if supi == "" {
		return 0
	}
	if dbAvailable() {
		res, err := mongoapi.CommonDBClient.RestfulAPIGetOne(SubUsageColl, bson.M{"supi": supi})
		if err == nil && res != nil {
			return toUint64(res["usedBytes"])
		}
		return 0
	}
	if v, ok := memUsage.Load(supi); ok {
		return v.(uint64)
	}
	return 0
}

func setSubUsedBytes(supi string, used uint64) {
	memUsage.Store(supi, used)
	if dbAvailable() {
		filter := bson.M{"supi": supi}
		doc := bson.M{"supi": supi, "usedBytes": int64(used)}
		if _, err := mongoapi.CommonDBClient.RestfulAPIPost(SubUsageColl, filter, doc); err != nil {
			logger.PfcpLog.Warnw("SubUsage persist error", "error", err)
		}
	}
}

// CreditSessionUsage credits the delta between the newly-reported cumulative
// session volume and what was already credited for this SEID to the subscriber's
// persistent total.
func CreditSessionUsage(supi string, seid, reportedTotal uint64) {
	if supi == "" || reportedTotal == 0 {
		return
	}
	var prev uint64
	if v, ok := sessionCredited.Load(seid); ok {
		prev = v.(uint64)
	}
	if reportedTotal <= prev {
		return // no new volume since the last report (or a counter reset we ignore)
	}
	delta := reportedTotal - prev
	sessionCredited.Store(seid, reportedTotal)
	used := GetSubUsedBytes(supi) + delta
	setSubUsedBytes(supi, used)
	logger.PfcpLog.Infow("URR accounting seid + bytes (session cumulative, subscriber total)", "supi", supi, "seid", seid, "delta", delta, "reported_total", reportedTotal, "used", used)
}

// ClearSessionCredit drops the per-SEID tracking once a session is gone.
func ClearSessionCredit(seid uint64) {
	sessionCredited.Delete(seid)
}
