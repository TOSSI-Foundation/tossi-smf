// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package qos

// RequestedRuleDeletions reads the Requested QoS rules a UE sends in a PDU Session Modification
// Request (TS 24.501 clause 9.11.4.13). It returns the identifiers of the rules the UE asks to
// delete, and whether deletion is all it asks for. A malformed list is reported as not only
// deletions, so the request is refused rather than half read.
func RequestedRuleDeletions(rules []byte) (ids []uint8, onlyDeletions bool) {
	if len(rules) == 0 {
		return nil, false
	}
	for i := 0; i < len(rules); {
		if i+3 > len(rules) {
			return nil, false
		}
		id := rules[i]
		length := int(rules[i+1])<<8 | int(rules[i+2])
		if length < 1 || i+3+length > len(rules) {
			return nil, false
		}
		if rules[i+3]>>5 != OperationCodeDeleteExistingQoSRule {
			return nil, false
		}
		ids = append(ids, id)
		i += 3 + length
	}
	return ids, true
}
