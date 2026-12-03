// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package producer

import (
	"testing"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	smf_context "github.com/TOSSI-Foundation/tossi-smf/context"
)

// TestEventExposureUeIpChange (stage 4): UE_IP_CH reports the UE address added when the session is
// established (adIpv4Addr) and the address released when it is released (reIpv4Addr), TS 29.508
// §4.2.2.2 item 3. Only the subscribed events are sent; a modification is no change of address.
func TestEventExposureUeIpChange(t *testing.T) {
	disableKafka(t)
	sink := newEESink(t)
	create(t, eeRequest(sink, models.SMFEVENT_UE_IP_CH))

	supi := "imsi-001010000001101"
	smContext := session(t, supi, 6, "10.250.0.21")
	activate(smContext)
	added := sink.next(t)
	if added.Event != models.SMFEVENT_UE_IP_CH || added.GetAdIpv4Addr() != "10.250.0.21" || added.ReIpv4Addr != nil ||
		added.GetPduSeId() != 6 || added.GetSupi() != supi {
		t.Errorf("address added: %+v", added)
	}
	setState(smContext, smf_context.SmStateModify)
	activate(smContext)
	release(smContext)
	removed := sink.next(t)
	if removed.Event != models.SMFEVENT_UE_IP_CH || removed.GetReIpv4Addr() != "10.250.0.21" || removed.AdIpv4Addr != nil ||
		removed.GetPduSeId() != 6 {
		t.Errorf("address released: %+v", removed)
	}
	sink.quiet(t, 2)
}
