// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package context_test

import (
	"net"
	"testing"

	smf_context "github.com/TOSSI-Foundation/tossi-smf/context"
)

// TB-005: SMF_COUNT grows on every SMF start. Addresses must still come from
// the configured pool, and release must free the same slot.
func TestIPPoolStaysInsidePoolWithInstanceShift(t *testing.T) {
	t.Setenv("SMF_COUNT", "5")
	_, pool, _ := net.ParseCIDR("192.168.100.0/24")
	allocator, err := smf_context.NewIPAllocator("192.168.100.0/24")
	if err != nil {
		t.Fatal(err)
	}

	seen := map[string]bool{}
	var first net.IP
	for i := 0; i < 254; i++ {
		ip, err := allocator.Allocate("")
		if err != nil {
			t.Fatalf("allocation %d: %v", i, err)
		}
		if !pool.Contains(ip) || ip.Equal(pool.IP) || ip.Equal(net.IPv4(192, 168, 100, 255)) {
			t.Fatalf("allocated %s, outside the host range of %s", ip, pool)
		}
		if seen[ip.String()] {
			t.Fatalf("allocated %s twice", ip)
		}
		seen[ip.String()] = true
		if i == 0 {
			first = ip
		}
	}
	if _, err := allocator.Allocate(""); err == nil {
		t.Fatal("expected the pool to be exhausted")
	}

	allocator.Release("", first)
	ip, err := allocator.Allocate("")
	if err != nil || !ip.Equal(first) {
		t.Fatalf("after releasing %s got %s, %v", first, ip, err)
	}
}

func TestIPPoolBlockIpWithInstanceShift(t *testing.T) {
	t.Setenv("SMF_COUNT", "3")
	allocator, err := smf_context.NewIPAllocator("10.250.0.0/29")
	if err != nil {
		t.Fatal(err)
	}
	blocked := net.ParseIP("10.250.0.3").To4()
	allocator.BlockIp(blocked)
	for i := 0; i < 5; i++ {
		ip, err := allocator.Allocate("")
		if err != nil {
			t.Fatalf("allocation %d: %v", i, err)
		}
		if ip.Equal(blocked) {
			t.Fatalf("allocated the blocked address %s", ip)
		}
	}
}
