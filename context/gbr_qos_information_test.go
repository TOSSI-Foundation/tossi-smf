// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package context

import (
	"testing"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
)

// A voice flow's rates reach the gNB in bits per second, as the PCF writes them. With only maximum
// rates given, the guaranteed rates take the same values.
func TestGBRQosInformationForAVoiceFlow(t *testing.T) {
	flow := &models.QosData{QosId: "3", Var5qi: openapi.PtrInt32(1)}
	flow.SetMaxbrUl("84.000000 Kbps")
	flow.SetMaxbrDl("82.000000 Kbps")

	info := buildGBRQosInformation(flow)
	if info == nil {
		t.Fatal("no GBR QoS information for a 5QI 1 flow")
	}
	if info.MaximumFlowBitRateDL.Value != 82000 || info.MaximumFlowBitRateUL.Value != 84000 {
		t.Errorf("maximum rates DL %d UL %d, want 82000 and 84000",
			info.MaximumFlowBitRateDL.Value, info.MaximumFlowBitRateUL.Value)
	}
	if info.GuaranteedFlowBitRateDL.Value != 82000 || info.GuaranteedFlowBitRateUL.Value != 84000 {
		t.Errorf("guaranteed rates DL %d UL %d, want 82000 and 84000",
			info.GuaranteedFlowBitRateDL.Value, info.GuaranteedFlowBitRateUL.Value)
	}
}

// A non-GBR flow carries no GBR QoS information, whatever rates it names.
func TestGBRQosInformationIsLeftOutForANonGBRFlow(t *testing.T) {
	flow := &models.QosData{QosId: "1", Var5qi: openapi.PtrInt32(9)}
	flow.SetMaxbrUl("1 Mbps")
	flow.SetMaxbrDl("1 Mbps")

	if info := buildGBRQosInformation(flow); info != nil {
		t.Fatalf("got GBR QoS information %+v for a 5QI 9 flow", info)
	}
}
