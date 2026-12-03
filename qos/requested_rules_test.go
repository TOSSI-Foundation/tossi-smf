// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package qos_test

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/TOSSI-Foundation/tossi-smf/qos"
)

// The Requested QoS rules a handset sent on 17 October 2026 with 5GSM cause #83: delete rule 11.
func TestRequestedRuleDeletionsReadsAHandsetRequest(t *testing.T) {
	ids, only := qos.RequestedRuleDeletions([]byte{0x0b, 0x00, 0x01, 0x40})
	if !only || !reflect.DeepEqual(ids, []uint8{11}) {
		t.Fatalf("got ids %v, only deletions %v; want [11], true", ids, only)
	}

	ids, only = qos.RequestedRuleDeletions([]byte{0x0b, 0x00, 0x01, 0x40, 0x0d, 0x00, 0x01, 0x40})
	if !only || !reflect.DeepEqual(ids, []uint8{11, 13}) {
		t.Fatalf("got ids %v, only deletions %v; want [11 13], true", ids, only)
	}
}

func TestRequestedRuleDeletionsRefusesOtherRequests(t *testing.T) {
	cases := map[string][]byte{
		"empty":            nil,
		"create operation": {0x0b, 0x00, 0x01, 0x20},
		"short header":     {0x0b, 0x00},
		"length too long":  {0x0b, 0x00, 0x05, 0x40},
		"zero length":      {0x0b, 0x00, 0x00},
	}
	for name, rules := range cases {
		if _, only := qos.RequestedRuleDeletions(rules); only {
			t.Errorf("%s: read as deletions only", name)
		}
	}
}

// A deleted rule is sent as identifier, length 1 and the operation octet with the DQR bit clear,
// the same form the UE uses to ask for a deletion.
func TestDeletedQosRuleEncoding(t *testing.T) {
	rule := qos.BuildDeleteQosRuleFromPccRule("13")
	got, err := rule.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if want := []byte{0x0d, 0x00, 0x01, 0x40}; !bytes.Equal(got, want) {
		t.Fatalf("got % x, want % x", got, want)
	}
}
