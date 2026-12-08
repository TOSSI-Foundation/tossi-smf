// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package logger

// Redacting zap core (identical file in every TossiCore NF of this project): defence in depth
// for privacy P1. Every logger of the NF derives from the base logger wrapped with it, so no log
// line or field carries a subscriber identifier, whatever a call site passes: values under
// identifier keys are replaced, and identifier patterns are replaced in the message and in
// string, error and stringer fields. IP addresses: a UE address cannot be told from an
// infrastructure address by its form, so EVERY IPv4 and IPv6 address is replaced, except those in
// AllowedIPs (loopback and unspecified by default; an NF may add an explicitly justified
// infrastructure address).

import (
	"fmt"
	"net"
	"regexp"
	"strings"
	"sync"

	"go.uber.org/zap/zapcore"
)

// Redacted replaces an identifier.
const Redacted = "<redacted>"

// identifierText matches SUPI/SUCI/GPSI/PEI forms and bare IMSIs, IMEIs and 5G-GUTIs.
var identifierText = regexp.MustCompile(`(?i)\b(?:imsi|nai|suci|msisdn|gli|gci|imei|imeisv|mac)-[^\s/"'?&,;)\]}]+` +
	`|\b5g-guti-[0-9a-f]+|\b[0-9]{15,16}\b`)

// identifierKeys are field keys whose value is always replaced.
var identifierKeys = map[string]bool{
	"supi": true, "suci": true, "gpsi": true, "imsi": true, "msisdn": true, "pei": true, "imei": true,
	"guti": true, "5g_guti": true, "tmsi": true, "5g_s_tmsi": true, "ue_ip": true, "ueip": true, "ip_addr": true,
	"amf_ue_ngap_id": true, "ran_ue_ngap_id": true, "ue_id": true, "ueid": true, "supiorsuci": true,
}

// RedactedIP replaces an IP address.
const RedactedIP = "<ip>"

// ipCandidate matches text that may be an IPv4 or IPv6 address; net.ParseIP decides.
var ipCandidate = regexp.MustCompile(`\b(?:[0-9]{1,3}\.){3}[0-9]{1,3}\b|[0-9A-Fa-f]{0,4}(?::[0-9A-Fa-f]{0,4}){2,7}(?:%[0-9A-Za-z]+)?`)

var (
	allowedMu sync.RWMutex
	// allowedIPs are kept visible: non-identifying bind and loopback addresses.
	allowedIPs = map[string]bool{"127.0.0.1": true, "0.0.0.0": true, "::1": true, "::": true}
)

// AllowIP keeps one infrastructure address visible in logs. Each call must be justified where it
// is made (a fixed, non-subscriber address an operator needs to see); never a UE pool address.
func AllowIP(ip string) {
	if p := net.ParseIP(ip); p != nil {
		allowedMu.Lock()
		allowedIPs[p.String()] = true
		allowedMu.Unlock()
	}
}

func redactIPs(s string) string {
	return ipCandidate.ReplaceAllStringFunc(s, func(m string) string {
		bare := m
		if i := strings.IndexByte(bare, '%'); i >= 0 {
			bare = bare[:i]
		}
		ip := net.ParseIP(bare)
		if ip == nil {
			return m
		}
		allowedMu.RLock()
		ok := allowedIPs[ip.String()]
		allowedMu.RUnlock()
		if ok {
			return m
		}
		return RedactedIP
	})
}

// RedactText replaces the subscriber identifiers and IP addresses in a text.
func RedactText(s string) string { return redactIPs(identifierText.ReplaceAllString(s, Redacted)) }

// NewRedactingCore wraps a core (use with zap.WrapCore).
func NewRedactingCore(c zapcore.Core) zapcore.Core { return &redactingCore{Core: c} }

type redactingCore struct{ zapcore.Core }

func (r *redactingCore) With(fs []zapcore.Field) zapcore.Core {
	return &redactingCore{Core: r.Core.With(redactFields(fs))}
}

func (r *redactingCore) Check(e zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if r.Enabled(e.Level) {
		return ce.AddCore(e, r)
	}
	return ce
}

func (r *redactingCore) Write(e zapcore.Entry, fs []zapcore.Field) error {
	e.Message = RedactText(e.Message)
	return r.Core.Write(e, redactFields(fs))
}

func redactFields(fs []zapcore.Field) []zapcore.Field {
	out := make([]zapcore.Field, len(fs))
	for i, f := range fs {
		out[i] = redactField(f)
	}
	return out
}

func redactField(f zapcore.Field) zapcore.Field {
	str := func(v string) zapcore.Field { return zapcore.Field{Key: f.Key, Type: zapcore.StringType, String: v} }
	if identifierKeys[strings.ToLower(f.Key)] {
		return str(Redacted)
	}
	switch f.Type {
	case zapcore.StringType:
		return str(RedactText(f.String))
	case zapcore.ErrorType:
		if err, ok := f.Interface.(error); ok && err != nil {
			return str(RedactText(err.Error()))
		}
	case zapcore.StringerType:
		if s, ok := f.Interface.(fmt.Stringer); ok && s != nil {
			return str(RedactText(s.String()))
		}
	case zapcore.ReflectType, zapcore.ByteStringType:
		return str(RedactText(fmt.Sprintf("%+v", f.Interface)))
	}
	return f
}
