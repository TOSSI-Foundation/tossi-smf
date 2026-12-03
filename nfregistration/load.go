// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package nfregistration

import (
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
)

// NF load in the heart-beat (TS 29.510 §5.2.2.3.2: the NF "may also provide the load
// information of the NF"). NFProfile.load is "the current load percentage of the NF",
// 0 to 100; how it is measured is left to the NF. Here it is the SMF process's CPU use
// since the previous heart-beat, as a percentage of the CPUs configured in nfLoadCpus,
// else of the CPU the container may use (its cgroup quota, or every CPU when there is
// none).
//
// The value is clamped to 0..100: an older NRF stores an out-of-range load
// and then can neither discover, update nor deregister the profile. loadTimeStamp is always
// sent with it, because that NRF keeps an older timestamp when an NF sends load alone.

var (
	loadMu     sync.Mutex
	loadReport *loadMeter // nil: load is not reported (the default)
)

// EnableLoadReport makes every later heart-beat carry load and loadTimeStamp, and returns
// the CPUs the load is a percentage of. cpus is the configured value; when it is not
// positive, the container's CPU limit is used, or every CPU when there is none. The first
// heart-beat after it only starts the measurement.
func EnableLoadReport(cpus float64) float64 {
	if cpus <= 0 {
		cpus = cgroupCPUs(cgroupFS)
	}
	m := newLoadMeter(cpus, time.Now, processCPUTime)
	loadMu.Lock()
	defer loadMu.Unlock()
	loadReport = m
	return m.capacity
}

// loadPatch returns the patch operations that report the load, or nil.
func loadPatch() []models.PatchItem {
	loadMu.Lock()
	m := loadReport
	loadMu.Unlock()
	if m == nil {
		return nil
	}
	load, at, ok := m.sample()
	if !ok {
		return nil
	}
	return []models.PatchItem{
		{Op: models.PATCHOPERATION_ADD, Path: "/load", Value: load},
		{Op: models.PATCHOPERATION_ADD, Path: "/loadTimeStamp", Value: at.UTC().Format(time.RFC3339)},
	}
}

type loadMeter struct {
	mu       sync.Mutex
	capacity float64 // CPUs the process may use
	now      func() time.Time
	cpuTime  func() (time.Duration, error)
	lastWall time.Time
	lastCPU  time.Duration
	primed   bool
}

func newLoadMeter(capacity float64, now func() time.Time, cpuTime func() (time.Duration, error)) *loadMeter {
	if capacity <= 0 {
		capacity = float64(runtime.NumCPU())
	}
	return &loadMeter{capacity: capacity, now: now, cpuTime: cpuTime}
}

// sample returns the load since the previous call. ok is false on the first call, when the
// CPU time cannot be read, or when no time has passed.
func (m *loadMeter) sample() (load int32, at time.Time, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cpu, err := m.cpuTime()
	at = m.now()
	if err != nil {
		m.primed = false
		return 0, at, false
	}
	wall := at.Sub(m.lastWall)
	used := cpu - m.lastCPU
	prev := m.primed
	m.lastWall, m.lastCPU, m.primed = at, cpu, true
	if !prev || wall <= 0 {
		return 0, at, false
	}
	pct := 100 * used.Seconds() / (wall.Seconds() * m.capacity)
	return int32(math.Round(math.Min(100, math.Max(0, pct)))), at, true
}

// processCPUTime is the user and system CPU time of this process.
func processCPUTime() (time.Duration, error) {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0, err
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano()), nil
}

const cgroupFS = "/sys/fs/cgroup"

// cgroupCPUs returns the CPU limit of the container (cgroup v2 cpu.max, else cgroup v1 CFS
// quota), capped by the CPUs present; 0 when there is no limit or it cannot be read.
func cgroupCPUs(root string) float64 {
	limit := 0.0
	if b, err := os.ReadFile(root + "/cpu.max"); err == nil {
		f := strings.Fields(string(b))
		if len(f) == 2 && f[0] != "max" {
			limit = ratio(f[0], f[1])
		}
	} else if q, err := os.ReadFile(root + "/cpu/cpu.cfs_quota_us"); err == nil {
		if p, err := os.ReadFile(root + "/cpu/cpu.cfs_period_us"); err == nil {
			limit = ratio(strings.TrimSpace(string(q)), strings.TrimSpace(string(p)))
		}
	}
	if n := float64(runtime.NumCPU()); limit <= 0 || limit > n {
		return 0
	}
	return limit
}

func ratio(quota, period string) float64 {
	q, err1 := strconv.ParseFloat(quota, 64)
	p, err2 := strconv.ParseFloat(period, 64)
	if err1 != nil || err2 != nil || q <= 0 || p <= 0 {
		return 0
	}
	return q / p
}
