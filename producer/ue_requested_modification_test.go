// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package producer

import (
	"bytes"
	"io"
	"os"
	"testing"

	"github.com/TOSSI-Foundation/Tossi-libs/nas"
	"github.com/TOSSI-Foundation/Tossi-libs/nas/nasMessage"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	smf_context "github.com/TOSSI-Foundation/tossi-smf/context"
	"go.uber.org/zap"
)

// answer feeds a 5GSM message from the UE to the handler and decodes what goes back to it.
func answer(t *testing.T, fromUE []byte) *nas.Message {
	t.Helper()
	m := nas.NewMessage()
	if err := m.GsmMessageDecode(&fromUE); err != nil {
		t.Fatalf("decode request: %v", err)
	}
	smContext := &smf_context.SMContext{PDUSessionID: 1, SubPduSessLog: zap.NewNop().Sugar()}
	response := models.NewUpdateSmContext200Response()
	response.SetJsonData(models.SmContextUpdatedData{})

	answerUERequestedModification(smContext, m.PDUSessionModificationRequest, response)

	file := response.GetBinaryDataN1SmMessage()
	if file == nil {
		t.Fatal("no N1 message for the UE")
	}
	defer os.Remove(file.Name())
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(file)
	if err != nil {
		t.Fatal(err)
	}
	reply := nas.NewMessage()
	if err := reply.GsmMessageDecode(&b); err != nil {
		t.Fatalf("decode reply: %v", err)
	}
	return reply
}

// The request a handset repeated every 16 s on 17 October 2026: PDU session 1, PTI 0xd8, 5GSM cause
// #83, delete QoS rule 11. It is now answered with a command deleting rule 11 under the same PTI.
func TestHandsetRequestToDeleteAQosRuleIsAccepted(t *testing.T) {
	reply := answer(t, []byte{0x2e, 0x01, 0xd8, 0xc9, 0x59, 0x53, 0x7a, 0x00, 0x04, 0x0b, 0x00, 0x01, 0x40})

	command := reply.PDUSessionModificationCommand
	if command == nil {
		t.Fatalf("message type %d, want a modification command", reply.GsmHeader.GetMessageType())
	}
	if command.GetPTI() != 0xd8 {
		t.Errorf("PTI %#x, want 0xd8", command.GetPTI())
	}
	if got, want := command.GetQosRule(), []byte{0x0b, 0x00, 0x01, 0x40}; !bytes.Equal(got, want) {
		t.Errorf("QoS rules % x, want % x", got, want)
	}
}

// A request for a new QoS rule needs a policy decision and is refused with 5GS QoS not accepted.
func TestRequestForNewQosIsRejected(t *testing.T) {
	// Requested QoS rules: rule 11, create (operation 1), no filters, precedence 0x80, QFI 5.
	reply := answer(t, []byte{0x2e, 0x01, 0x22, 0xc9, 0x7a, 0x00, 0x06, 0x0b, 0x00, 0x03, 0x20, 0x80, 0x05})

	reject := reply.PDUSessionModificationReject
	if reject == nil {
		t.Fatalf("message type %d, want a modification reject", reply.GsmHeader.GetMessageType())
	}
	if reject.GetPTI() != 0x22 || reject.GetCauseValue() != nasMessage.Cause5GSM5GSQoSNotAccepted {
		t.Errorf("PTI %#x, cause %d; want 0x22 and %d", reject.GetPTI(), reject.GetCauseValue(),
			nasMessage.Cause5GSM5GSQoSNotAccepted)
	}
}
