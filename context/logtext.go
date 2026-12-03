// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package context

import (
	"fmt"
	"strings"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
)

// SnssaiText writes a slice as TossiCore log lines do: "1-010203" (SST-SD), or "1" when it has no SD; "-" for none.
func SnssaiText(s *models.Snssai) string {
	if s == nil {
		return "-"
	}
	if s.Sd == nil || *s.Sd == "" {
		return fmt.Sprint(s.Sst)
	}
	return fmt.Sprintf("%d-%s", s.Sst, strings.ToLower(*s.Sd))
}

// LogFacts returns what TossiCore lines say about a PDU session besides the fields its loggers already carry
// (sm_context, supi, pdu_session_id): its DNN, slice and the UE's address once it has one, followed by more.
func (smContext *SMContext) LogFacts(more ...interface{}) []interface{} {
	f := []interface{}{"dnn", smContext.Dnn, "slice", SnssaiText(smContext.Snssai)}
	if smContext.PDUAddress != nil && smContext.PDUAddress.Ip != nil {
		f = append(f, "ue_ip", smContext.PDUAddress.Ip.String())
	}
	return append(f, more...)
}
