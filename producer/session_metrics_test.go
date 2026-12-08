// SPDX-FileCopyrightText: 2026 Open Networking Foundation <info@opennetworking.org>
//
// SPDX-License-Identifier: Apache-2.0

package producer

import (
	"errors"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	smf_context "github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/factory"
	"github.com/TOSSI-Foundation/tossi-smf/msgtypes/svcmsgtypes"
	"github.com/TOSSI-Foundation/tossi-smf/transaction"
	"github.com/prometheus/client_golang/prometheus"
)

// outcomeCount returns smf_pdu_session_establishment_outcomes_total for the given labels.
func outcomeCount(t *testing.T, snssai, dnn, result, cause string) float64 {
	t.Helper()
	return gatheredValue(t, "smf_pdu_session_establishment_outcomes_total",
		prometheus.Labels{"snssai": snssai, "dnn": dnn, "result": result, "cause": cause})
}

func gatheredValue(t *testing.T, family string, labels prometheus.Labels) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gathering metrics: %v", err)
	}
	for _, mf := range families {
		if mf.GetName() != family {
			continue
		}
	next:
		for _, m := range mf.GetMetric() {
			if len(m.GetLabel()) != len(labels) {
				continue
			}
			for _, l := range m.GetLabel() {
				if labels[l.GetName()] != l.GetValue() {
					continue next
				}
			}
			if m.Counter != nil {
				return m.GetCounter().GetValue()
			}
			return m.GetGauge().GetValue()
		}
	}
	return 0
}

// withNoSlicesConfigured runs a test against an SMF that serves no slice, so every requested
// S-NSSAI and DNN must be labelled "unknown".
func withNoSlicesConfigured(t *testing.T) {
	t.Helper()
	self := smf_context.SMF_Self()
	prevInfos := self.SnssaiInfos
	prevConfig := factory.SmfConfig
	t.Cleanup(func() {
		self.SnssaiInfos = prevInfos
		factory.SmfConfig = prevConfig
	})
	self.SnssaiInfos = nil
	disabled := false
	factory.SmfConfig = factory.Config{
		Configuration: &factory.Configuration{
			KafkaInfo: factory.KafkaInfo{EnableKafka: &disabled},
		},
	}
}

// An establishment refused by the create handler is one attempt and one reject, with the 5GSM
// cause the reject carries, and the UE-requested S-NSSAI/DNN does not reach a label.
func TestCreateRejectCountsAttemptAndCause(t *testing.T) {
	withNoSlicesConfigured(t)
	const pduSessionID = 11
	attempt := prometheus.Labels{"snssai": "unknown", "dnn": "unknown"}
	attempts0 := gatheredValue(t, "smf_pdu_session_establishment_attempts_total", attempt)
	rejects0 := outcomeCount(t, "unknown", "unknown", "reject", "Cause5GSMMissingOrUnknownDNNInASlice")

	smContext := smf_context.NewSMContext("imsi-208930100007601", pduSessionID)
	t.Cleanup(func() { smf_context.RemoveSMContext(smContext.Ref) })
	request := models.NewPostSmContextsRequest()
	request.SetJsonData(models.SmContextCreateData{
		Supi:         openapi.PtrString("imsi-208930100007601"),
		PduSessionId: openapi.PtrInt32(pduSessionID),
		Dnn:          openapi.PtrString(unservedDnn),
		SNssai:       &models.Snssai{Sst: 1, Sd: openapi.PtrString("010203")},
	})
	request.SetBinaryDataN1SmMessage(n1SmMessageFile(t, encodeEstablishmentRequest(t, pduSessionID, requestPti)))
	txn := transaction.NewTransaction(*request, nil, svcmsgtypes.CreateSmContext)
	txn.Ctxt = smContext

	if err := HandlePDUSessionSMContextCreate(txn); err == nil {
		t.Fatal("expected the unserved DNN to be refused")
	}

	if got := gatheredValue(t, "smf_pdu_session_establishment_attempts_total", attempt) - attempts0; got != 1 {
		t.Errorf("attempts: got +%v, want +1", got)
	}
	if got := outcomeCount(t, "unknown", "unknown", "reject", "Cause5GSMMissingOrUnknownDNNInASlice") - rejects0; got != 1 {
		t.Errorf("rejects: got +%v, want +1", got)
	}
}

// A create refused before any 5GSM cause is chosen is counted under the internal cause.
func TestCreateWithoutN1CountsInternalCause(t *testing.T) {
	withNoSlicesConfigured(t)
	before := outcomeCount(t, "unknown", "unknown", "reject", "n1_sm_error")

	smContext := smf_context.NewSMContext("imsi-208930100007602", 12)
	t.Cleanup(func() { smf_context.RemoveSMContext(smContext.Ref) })
	request := models.NewPostSmContextsRequest()
	request.SetJsonData(models.SmContextCreateData{
		Dnn:    openapi.PtrString("internet"),
		SNssai: &models.Snssai{Sst: 1},
	})
	txn := transaction.NewTransaction(*request, nil, svcmsgtypes.CreateSmContext)
	txn.Ctxt = smContext

	if err := HandlePDUSessionSMContextCreate(txn); err == nil {
		t.Fatal("expected a create without an N1 SM message to be refused")
	}
	if got := outcomeCount(t, "unknown", "unknown", "reject", "n1_sm_error") - before; got != 1 {
		t.Errorf("n1_sm_error rejects: got +%v, want +1", got)
	}
}

func TestRecordEstablishmentTransferOutcome(t *testing.T) {
	withNoSlicesConfigured(t)
	notTransferred := models.NewN1N2MessageTransferRspData(models.N1N2MESSAGETRANSFERCAUSE_N1_MSG_NOT_TRANSFERRED)
	transferred := models.NewN1N2MessageTransferRspData(models.N1N2MESSAGETRANSFERCAUSE_N1_N2_TRANSFER_INITIATED)

	cases := []struct {
		name    string
		success bool
		rsp     *models.N1N2MessageTransferRspData
		err     error
		result  string
		cause   string
	}{
		{"accept taken by the AMF", true, transferred, nil, "accept", "none"},
		{"accept, transfer error", true, nil, errors.New("amf unreachable"), "reject", "n1n2_transfer_failed"},
		{"accept, N1 not transferred", true, notTransferred, nil, "reject", "n1n2_transfer_failed"},
		{"reject after PFCP failure", false, transferred, nil, "reject", "Cause5GSMRequestRejectedUnspecified"},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := outcomeCount(t, "unknown", "unknown", tc.result, tc.cause)
			smContext := smf_context.NewSMContext("imsi-20893010000770"+string(rune('a'+i)), 13)
			t.Cleanup(func() { smf_context.RemoveSMContext(smContext.Ref) })
			smContext.RecordEstablishmentAttempt(&models.Snssai{Sst: 1}, "internet", time.Now())

			recordEstablishmentTransferOutcome(smContext, tc.success, tc.rsp, tc.err)
			recordEstablishmentTransferOutcome(smContext, tc.success, tc.rsp, tc.err)

			if got := outcomeCount(t, "unknown", "unknown", tc.result, tc.cause) - before; got != 1 {
				t.Errorf("%s/%s: got +%v, want +1", tc.result, tc.cause, got)
			}
		})
	}
}
