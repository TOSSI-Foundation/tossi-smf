// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package logger

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

type stringerID struct{}

func (stringerID) String() string { return "ue " + "imsi-001019999999941" }

// TestRedactingCore: identifiers never reach an entry (synthetic sentinels), other content stays.
func TestRedactingCore(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	l := zap.New(NewRedactingCore(core)).Sugar()
	supi, suci, guti := "imsi-001019999999941", "suci-0-001-01-0000-0-0-9999999942", "5g-guti-00101cafe019999999943"
	ue := l.With("supi", supi, "amf_ue_ngap_id", 4711, "ran_id", "gnb1")
	ue.Infof("registration of %s (%s) accepted, guti %s, bare imsi 001019999999944", supi, suci, guti)
	l.Errorw("UDM call failed", "error", &url.Error{Op: "Get", URL: "http://udm/nudm-sdm/v2/" + supi + "/am-data", Err: errors.New("refused")})
	l.Warnw("context", "who", stringerID{}, "obj", map[string]string{"gpsi": "msisdn-919999999945"}, "count", 3)
	text := ""
	for _, e := range logs.All() {
		text += e.Message + "\n"
		for _, f := range e.Context {
			text += fmt.Sprintf("%s=%s%v%d\n", f.Key, f.String, f.Interface, f.Integer)
		}
	}
	for _, s := range []string{"9999999941", "9999999942", "9999999943", "9999999944", "9999999945", "4711"} {
		if strings.Contains(text, s) {
			t.Errorf("sentinel %s in:\n%s", s, text)
		}
	}
	for _, keep := range []string{"registration of", "accepted", "ran_id=gnb1", "UDM call failed", "refused", "count=", "nudm-sdm/v2/"} {
		if !strings.Contains(text, keep) {
			t.Errorf("lost %q in:\n%s", keep, text)
		}
	}
}

// TestBaseLoggerRedacts: the NF's base logger, from which every package logger derives, is wrapped.
func TestBaseLoggerRedacts(t *testing.T) {
	if _, ok := log.Core().(*redactingCore); !ok {
		t.Fatalf("base logger core is %T, not the redacting core", log.Core())
	}
}

// TestRedactsIPAddresses: every IPv4 and IPv6 address is replaced (UE and infrastructure alike),
// in messages and fields, whatever the key; allow-listed addresses and non-addresses stay.
func TestRedactsIPAddresses(t *testing.T) {
	core, logs := observer.New(zapcore.DebugLevel)
	l := zap.New(NewRedactingCore(core)).Sugar()
	l.Infof("pdu session for 198.51.100.234 via upf 192.0.2.25:8805, v6 2001:db8::1234 and [fe80::1%%eth0]:8000, peer 2001:0db8:0000:0000:0000:ff00:0042:8329")
	l.Infow("ctx", "addr", "192.0.2.7", "err", fmt.Errorf("dial tcp 198.51.100.9:29510: refused"), "dst", "2001:db8::77")
	l.Infof("bind 0.0.0.0:29518 and 127.0.0.1, ::1; at 10:00:05, version 1.2.3, mac aa:bb, uuid 4088fb8b-b91c-4612-ad01-94d6ee1c663e")
	text := ""
	for _, e := range logs.All() {
		text += e.Message + "\n"
		for _, f := range e.Context {
			text += fmt.Sprintf("%s=%s\n", f.Key, f.String)
		}
	}
	for _, leak := range []string{"198.51.100.234", "192.0.2.25", "2001:db8::1234", "fe80::1", "2001:0db8", "192.0.2.7", "198.51.100.9", "2001:db8::77"} {
		if strings.Contains(text, leak) {
			t.Errorf("address %s in:\n%s", leak, text)
		}
	}
	for _, keep := range []string{"0.0.0.0:29518", "127.0.0.1", "::1", "10:00:05", "1.2.3", "aa:bb", "4088fb8b-b91c-4612-ad01-94d6ee1c663e", ":8805", "refused", RedactedIP} {
		if !strings.Contains(text, keep) {
			t.Errorf("lost %q in:\n%s", keep, text)
		}
	}
}

func TestAllowIP(t *testing.T) {
	AllowIP("203.0.113.5")
	if got := RedactText("nrf at 203.0.113.5, ue at 203.0.113.6"); got != "nrf at 203.0.113.5, ue at "+RedactedIP {
		t.Errorf("allow-list: %q", got)
	}
}
