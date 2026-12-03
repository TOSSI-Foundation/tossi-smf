// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package context

import (
	"bytes"
	"testing"

	"github.com/TOSSI-Foundation/Tossi-libs/nas"
	"github.com/TOSSI-Foundation/Tossi-libs/nas/nasMessage"
)

func decodeGsm(t *testing.T, b []byte) *nas.Message {
	t.Helper()
	m := nas.NewMessage()
	if err := m.GsmMessageDecode(&b); err != nil {
		t.Fatalf("decode: %v", err)
	}
	return m
}

// The answer to a UE asking for rule 11 to be deleted carries the UE's PTI and deletes rule 11.
func TestModificationCommandDeletingQosRules(t *testing.T) {
	smContext := &SMContext{PDUSessionID: 1}

	b, err := BuildGSMPDUSessionModificationCommandDeletingQosRules(smContext, 0xd8, []uint8{11})
	if err != nil {
		t.Fatal(err)
	}
	m := decodeGsm(t, b)
	if m.GsmHeader.GetMessageType() != nas.MsgTypePDUSessionModificationCommand {
		t.Fatalf("message type %d", m.GsmHeader.GetMessageType())
	}
	command := m.PDUSessionModificationCommand
	if command.GetPTI() != 0xd8 || command.GetPDUSessionID() != 1 {
		t.Errorf("PTI %#x, PDU session %d; want 0xd8 and 1", command.GetPTI(), command.GetPDUSessionID())
	}
	if command.AuthorizedQosRules == nil {
		t.Fatal("no Authorized QoS rules")
	}
	if got, want := command.GetQosRule(), []byte{0x0b, 0x00, 0x01, 0x40}; !bytes.Equal(got, want) {
		t.Errorf("QoS rules % x, want % x", got, want)
	}
}

// A refused request is answered with a reject carrying the UE's PTI and the cause.
func TestModificationRejectCarriesTheUEsPTI(t *testing.T) {
	smContext := &SMContext{PDUSessionID: 1}

	b, err := BuildGSMPDUSessionModificationReject(smContext, 0xd9, nasMessage.Cause5GSM5GSQoSNotAccepted)
	if err != nil {
		t.Fatal(err)
	}
	m := decodeGsm(t, b)
	reject := m.PDUSessionModificationReject
	if reject == nil {
		t.Fatalf("message type %d, want a modification reject", m.GsmHeader.GetMessageType())
	}
	if reject.GetPTI() != 0xd9 || reject.GetCauseValue() != nasMessage.Cause5GSM5GSQoSNotAccepted {
		t.Errorf("PTI %#x, cause %d; want 0xd9 and %d", reject.GetPTI(), reject.GetCauseValue(),
			nasMessage.Cause5GSM5GSQoSNotAccepted)
	}
}
