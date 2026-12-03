// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package qos_test

import (
	"reflect"
	"testing"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/tossi-smf/qos"
)

func voiceFlow(desc string, dir models.FlowDirectionRm) models.FlowInformation {
	return models.FlowInformation{FlowDescription: openapi.PtrString(desc), FlowDirection: dir.Ptr()}
}

var (
	rtpDown  = voiceFlow("permit out 17 from 192.168.1.113 30034 to 192.168.111.89 50044", models.FLOWDIRECTIONRM_DOWNLINK)
	rtpUp    = voiceFlow("permit out 17 from 192.168.111.89 50044 to 192.168.1.113 30034", models.FLOWDIRECTIONRM_UPLINK)
	rtcpDown = voiceFlow("permit out 17 from 192.168.1.113 30035 to 192.168.111.89 50045", models.FLOWDIRECTIONRM_DOWNLINK)
	rtcpUp   = voiceFlow("permit out 17 from 192.168.111.89 50045 to 192.168.1.113 30035", models.FLOWDIRECTIONRM_UPLINK)
)

// An IMS voice rule describes each media flow once per direction. The UE gets one bidirectional
// filter per media flow, numbered from 1: two filters with the same components draw 5GSM cause #44,
// and filters that all carry identifier 0 draw cause #45.
func TestVoiceFlowsBecomeOneBidirectionalFilterPerMediaFlow(t *testing.T) {
	rule := qos.QosRule{}
	rule.BuildPacketFilterListFromPccRule(&models.PccRule{
		FlowInfos: []models.FlowInformation{rtpDown, rtpUp, rtcpDown, rtcpUp},
	})

	if got := len(rule.PacketFilterList); got != 2 {
		t.Fatalf("got %d packet filters, want 2 (RTP and RTCP)", got)
	}
	for i, pf := range rule.PacketFilterList {
		if pf.Identifier != uint8(i+1) {
			t.Errorf("filter %d has identifier %d, want %d", i, pf.Identifier, i+1)
		}
		if pf.Direction != qos.PacketFilterDirectionBidirectional {
			t.Errorf("filter %d has direction %d, want bidirectional", i, pf.Direction)
		}
	}
}

// An uplink description names the UE as the source. The filter still puts the UE on the local
// side, so it matches the filter built from the same flow described downlink.
func TestUplinkFlowKeepsTheUEOnTheLocalSide(t *testing.T) {
	up := qos.GetPacketFilterFromFlowInfo(&rtpUp)
	down := qos.GetPacketFilterFromFlowInfo(&rtpDown)

	if !reflect.DeepEqual(up.Content, down.Content) {
		t.Fatalf("uplink filter components %v differ from downlink %v", up.Content, down.Content)
	}
}

// The local side of a UE's filter is the UE's own address, and stating it draws cause #44.
func TestPacketFilterOmitsTheLocalAddress(t *testing.T) {
	pf := qos.GetPacketFilterFromFlowInfo(&rtpDown)
	for _, c := range pf.Content {
		if c.ComponentType == qos.PFComponentTypeIPv4LocalAddress {
			t.Fatalf("filter carries a local address: %v", c)
		}
	}
}
