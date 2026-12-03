// SPDX-FileCopyrightText: 2022-present Intel Corporation
// Copyright 2019 free5GC.org
// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package context

import (
	"errors"
	"net"
	"os"
	"strconv"
	"sync"

	"github.com/TOSSI-Foundation/tossi-smf/logger"
)

type IPAllocator struct {
	ipNetwork *net.IPNet
	g         *_IDPool
}

func NewIPAllocator(cidr string) (*IPAllocator, error) {
	allocator := &IPAllocator{}

	if _, ipnet, err := net.ParseCIDR(cidr); err != nil {
		return nil, err
	} else {
		allocator.ipNetwork = ipnet
	}
	allocator.g = newIDPool(1, 1<<int64(32-maskBits(allocator.ipNetwork.Mask))-2)

	return allocator, nil
}

func maskBits(mask net.IPMask) int {
	var cnt int
	for _, b := range mask {
		for b != 0 {
			cnt += int(b & 1)
			b >>= 1
		}
	}
	return cnt
}

// IPAddrWithOffset add offset on base ip
func IPAddrWithOffset(ip net.IP, offset int) net.IP {
	retIP := make(net.IP, len(ip))
	copy(retIP, ip)

	var carry int
	for i := len(retIP) - 1; i >= 0; i-- {
		if offset == 0 {
			break
		}

		val := int(retIP[i]) + carry + offset%256
		retIP[i] = byte(val % 256)
		carry = val / 256

		offset /= 256
	}

	return retIP
}

// IPAddrOffset calculate the input ip with base ip offset
func IPAddrOffset(in, base net.IP) int {
	offset := 0
	exp := 1
	for i := len(base) - 1; i >= 0; i-- {
		offset += int(in[i]-base[i]) * exp
		exp *= 256
	}
	return offset
}

// Allocate will allocate the IP address and returns it
func (a *IPAllocator) Allocate(imsi string) (net.IP, error) {
	// check if static IP already reserved for this IMSI
	if a.g.staticIps != nil {
		staticIps := *a.g.staticIps
		if ipStr := staticIps[imsi]; ipStr != "" {
			return net.ParseIP(ipStr).To4(), nil
		}
	}

	if id, err := a.g.allocate(); err != nil {
		return nil, errors.New("ip allocation failed" + err.Error())
	} else {
		ip := IPAddrWithOffset(a.ipNetwork.IP, int(a.idToOffset(id)))
		logger.CtxLog.Infow("UE address picked", "ue_ip", ip)
		logger.CtxLog.Infow("UE address picked from the pool", "offset", id, "instance_shift", a.instanceShift())
		return ip, nil
	}
}

// instanceShift spreads SMF instances over the pool, 5000 addresses apart.
// SMF_COUNT is set at startup from a counter in the database.
func (a *IPAllocator) instanceShift() int64 {
	smfCountStr := os.Getenv("SMF_COUNT")
	if smfCountStr == "" {
		return 0
	}
	smfCount, err := strconv.Atoi(smfCountStr)
	if err != nil || smfCount < 1 {
		logger.CtxLog.Errorw("Invalid SMF_COUNT", "smf_count", smfCountStr)
		return 0
	}
	return int64(smfCount-1) * 5000
}

// idToOffset maps a pool id (1..maxValue) to an address offset inside the
// pool, shifted per SMF instance and wrapped so it never leaves the pool.
func (a *IPAllocator) idToOffset(id int64) int64 {
	n := a.g.maxValue
	if n <= 0 {
		return id
	}
	return (id-1+a.instanceShift())%n + 1
}

// offsetToId is the inverse of idToOffset.
func (a *IPAllocator) offsetToId(offset int64) int64 {
	n := a.g.maxValue
	if n <= 0 {
		return offset
	}
	return ((offset-1-a.instanceShift()%n)%n+n)%n + 1
}

func (a *IPAllocator) ReserveStaticIps(ips *map[string]string) {
	a.g.staticIps = ips
	for _, ipStr := range *ips {
		if ip := net.ParseIP(ipStr).To4(); ip != nil {
			// block static IPs in pool to avoid dynamic allocation
			a.BlockIp(ip)
		}
	}
}

func (a *IPAllocator) BlockIp(ip net.IP) {
	offset := IPAddrOffset(ip, a.ipNetwork.IP)
	a.g.block(a.offsetToId(int64(offset)))
}

func (a *IPAllocator) Release(imsi string, ip net.IP) {
	// Don't release static IPs
	if a.g.staticIps != nil {
		staticIps := *a.g.staticIps
		if ipStr := staticIps[imsi]; ipStr != "" {
			return
		}
	}

	offset := IPAddrOffset(ip, a.ipNetwork.IP)
	a.g.release(a.offsetToId(int64(offset)))
}

type _IDPool struct {
	staticIps *map[string]string // map of [imsi]ip
	isUsed    map[int64]bool
	minValue  int64
	maxValue  int64
	index     int64
	lock      sync.Mutex
}

func newIDPool(minValue int64, maxValue int64) (idPool *_IDPool) {
	idPool = new(_IDPool)
	idPool.minValue = minValue
	idPool.maxValue = maxValue
	idPool.isUsed = make(map[int64]bool)
	idPool.index = 1
	return
}

func (i *_IDPool) allocate() (id int64, err error) {
	i.lock.Lock()
	defer i.lock.Unlock()

	for id = i.index; id <= i.maxValue; id++ {
		if _, exist := i.isUsed[id]; !exist {
			i.isUsed[id] = true
			i.index = (id % i.maxValue) + 1
			return id, nil
		}
	}

	for id = 1; id < i.index; id++ {
		if _, exist := i.isUsed[id]; !exist {
			i.isUsed[id] = true
			i.index = id + 1
			return id, nil
		}
	}

	return 0, errors.New("no available value range to allocate id")
}

func (i *_IDPool) block(id int64) {
	i.lock.Lock()
	defer i.lock.Unlock()
	i.isUsed[id] = true
}

func (i *_IDPool) release(id int64) {
	i.lock.Lock()
	defer i.lock.Unlock()
	delete(i.isUsed, id)
}
