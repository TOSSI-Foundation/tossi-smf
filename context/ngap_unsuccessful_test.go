// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package context

import (
	"testing"

	"github.com/TOSSI-Foundation/Tossi-libs/ngap/aper"
	"github.com/TOSSI-Foundation/Tossi-libs/ngap/ngapType"
)

// A gNB that cannot set up the PDU session resource sends PDUSessionResourceSetupUnsuccessfulTransfer; the
// response decoder fails on it ("get bits overflow"), this one returns the cause.
func TestHandlePDUSessionResourceSetupUnsuccessfulTransfer(t *testing.T) {
	transfer := ngapType.PDUSessionResourceSetupUnsuccessfulTransfer{
		Cause: ngapType.Cause{
			Present:      ngapType.CausePresentRadioNetwork,
			RadioNetwork: &ngapType.CauseRadioNetwork{Value: ngapType.CauseRadioNetworkPresentRadioResourcesNotAvailable},
		},
	}
	b, err := aper.MarshalWithParams(transfer, "valueExt")
	if err != nil {
		t.Fatal(err)
	}
	if err := HandlePDUSessionResourceSetupResponseTransfer(b, &SMContext{}); err == nil {
		t.Fatal("the response decoder accepted an unsuccessful transfer")
	}
	cause, err := HandlePDUSessionResourceSetupUnsuccessfulTransfer(b)
	if err != nil {
		t.Fatal(err)
	}
	want := "radioNetwork/" + itoa(int(ngapType.CauseRadioNetworkPresentRadioResourcesNotAvailable))
	if cause != want {
		t.Fatalf("cause %q, want %q", cause, want)
	}
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	s := ""
	for ; i > 0; i /= 10 {
		s = string(rune('0'+i%10)) + s
	}
	return s
}
