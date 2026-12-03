// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package consumer

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/Npcf_SMPolicyControl"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	smf_context "github.com/TOSSI-Foundation/tossi-smf/context"
)

// TB-004: when the UPF assigns the UE address, the SMF must report it to the
// PCF with UE_IP_CH, otherwise AF requests addressed by UE IP cannot be bound.
func TestSendSMPolicyUeIpChange(t *testing.T) {
	var gotPath string
	var got models.SmPolicyUpdateContextData
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decode body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	cfg := Npcf_SMPolicyControl.NewConfiguration()
	apiRoot := cfg.Servers[0].Variables["apiRoot"]
	apiRoot.DefaultValue = srv.URL
	cfg.Servers[0].Variables["apiRoot"] = apiRoot
	sm := &smf_context.SMContext{
		Supi:           "imsi-001010100007550",
		PDUSessionID:   1,
		SMPolicyClient: Npcf_SMPolicyControl.NewAPIClient(cfg),
	}

	if err := SendSMPolicyUeIpChange(sm, net.ParseIP("192.168.158.239"), net.ParseIP("192.168.100.66")); err != nil {
		t.Fatalf("SendSMPolicyUeIpChange: %v", err)
	}
	if !strings.HasSuffix(gotPath, "/sm-policies/imsi-001010100007550-1/update") {
		t.Errorf("path = %q, want .../sm-policies/imsi-001010100007550-1/update", gotPath)
	}
	if len(got.RepPolicyCtrlReqTriggers) != 1 || got.RepPolicyCtrlReqTriggers[0] != models.POLICYCONTROLREQUESTTRIGGER_UE_IP_CH {
		t.Errorf("triggers = %v, want [UE_IP_CH]", got.RepPolicyCtrlReqTriggers)
	}
	if got.GetIpv4Address() != "192.168.100.66" || got.GetRelIpv4Address() != "192.168.158.239" {
		t.Errorf("ipv4Address=%q relIpv4Address=%q, want new 192.168.100.66 and released 192.168.158.239",
			got.GetIpv4Address(), got.GetRelIpv4Address())
	}
}

func TestSendSMPolicyUeIpChangeWithoutPCFIsANoOp(t *testing.T) {
	if err := SendSMPolicyUeIpChange(&smf_context.SMContext{}, nil, net.ParseIP("192.168.100.66")); err != nil {
		t.Fatalf("got %v, want nil", err)
	}
}
