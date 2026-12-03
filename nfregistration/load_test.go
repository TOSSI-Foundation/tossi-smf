// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
// SPDX-License-Identifier: Apache-2.0

package nfregistration

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/TOSSI-Foundation/Tossi-libs/openapi/models"
	"github.com/TOSSI-Foundation/Tossi-libs/openapi/nfConfigApi"
	"github.com/TOSSI-Foundation/tossi-smf/consumer"
)

type fakeCPU struct {
	wall time.Time
	cpu  time.Duration
	err  error
}

func (f *fakeCPU) now() time.Time                  { return f.wall }
func (f *fakeCPU) cpuTime() (time.Duration, error) { return f.cpu, f.err }
func (f *fakeCPU) advance(wall, cpu time.Duration) { f.wall = f.wall.Add(wall); f.cpu += cpu }
func newFakeCPU() *fakeCPU                         { return &fakeCPU{wall: time.Date(2026, 10, 24, 9, 0, 0, 0, time.UTC)} }

func (f *fakeCPU) meter(capacity float64) *loadMeter   { return newLoadMeter(capacity, f.now, f.cpuTime) }
func sampleLoad(m *loadMeter) (int32, time.Time, bool) { return m.sample() }

func TestLoadMeter(t *testing.T) {
	f := newFakeCPU()
	m := f.meter(2)
	if _, _, ok := sampleLoad(m); ok {
		t.Fatal("the first sample reported a load: there is no interval yet")
	}
	for _, c := range []struct {
		name      string
		wall, cpu time.Duration
		want      int32
		ok        bool
	}{
		{"half a CPU of two", 10 * time.Second, 5 * time.Second, 25, true},
		{"idle", 10 * time.Second, 0, 0, true},
		{"rounding", 10 * time.Second, 1234 * time.Millisecond, 6, true},              // 6.17 %
		{"above the limit is clamped", 10 * time.Second, 30 * time.Second, 100, true}, // 150 %
		{"no time passed", 0, time.Second, 0, false},
	} {
		f.advance(c.wall, c.cpu)
		got, at, ok := sampleLoad(m)
		if ok != c.ok || (ok && got != c.want) {
			t.Errorf("%s: load %d ok %t, want %d %t", c.name, got, ok, c.want, c.ok)
		}
		if ok && !at.Equal(f.wall) {
			t.Errorf("%s: time %v, want %v", c.name, at, f.wall)
		}
	}

	// CPU time going backwards (it cannot, but a clamp keeps the value valid for the NRF).
	f.advance(10*time.Second, -5*time.Second)
	if got, _, ok := sampleLoad(m); !ok || got != 0 {
		t.Errorf("negative CPU delta: %d %t, want 0 true", got, ok)
	}

	// A read failure reports nothing and restarts the measurement.
	f.err = errors.New("getrusage")
	f.advance(10*time.Second, time.Second)
	if _, _, ok := sampleLoad(m); ok {
		t.Error("a failed CPU read reported a load")
	}
	f.err = nil
	f.advance(10*time.Second, time.Second)
	if _, _, ok := sampleLoad(m); ok {
		t.Error("the sample after a failure reported a load before re-priming")
	}
	f.advance(10*time.Second, 2*time.Second)
	if got, _, ok := sampleLoad(m); !ok || got != 10 {
		t.Errorf("after re-priming: %d %t, want 10 true", got, ok)
	}

	if c := newLoadMeter(0, f.now, f.cpuTime).capacity; c != float64(runtime.NumCPU()) {
		t.Errorf("default capacity %v, want NumCPU", c)
	}
}

func TestProcessCPUTime(t *testing.T) {
	a, err := processCPUTime()
	if err != nil {
		t.Fatal(err)
	}
	for start := time.Now(); time.Since(start) < 20*time.Millisecond; {
	}
	b, err := processCPUTime()
	if err != nil || b < a {
		t.Errorf("process CPU time %v then %v (%v)", a, b, err)
	}
}

func TestCgroupCPUs(t *testing.T) {
	write := func(t *testing.T, files map[string]string) string {
		root := t.TempDir()
		for name, content := range files {
			p := filepath.Join(root, name)
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return root
	}
	const cgroupV2Max = "cpu.max"
	n := float64(runtime.NumCPU())
	half := 0.5
	for _, c := range []struct {
		name  string
		files map[string]string
		want  float64
	}{
		{"v2 half a CPU", map[string]string{cgroupV2Max: "50000 100000\n"}, half},
		{"v2 no limit", map[string]string{cgroupV2Max: "max 100000\n"}, 0},
		{"v2 more than the host", map[string]string{cgroupV2Max: "100000000 100000\n"}, 0},
		{"v2 garbage", map[string]string{cgroupV2Max: "lots\n"}, 0},
		{"v1 half a CPU", map[string]string{"cpu/cpu.cfs_quota_us": "50000\n", "cpu/cpu.cfs_period_us": "100000\n"}, half},
		{"v1 no limit", map[string]string{"cpu/cpu.cfs_quota_us": "-1\n", "cpu/cpu.cfs_period_us": "100000\n"}, 0},
		{"none", nil, 0},
	} {
		if got := cgroupCPUs(write(t, c.files)); got != c.want && !(c.want == half && n < half) {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// heartbeatOps runs heartbeatNF once and returns the patch operations it sent.
func heartbeatOps(t *testing.T) []models.PatchItem {
	t.Helper()
	withKeepAliveTimerLock(func() {
		stopKeepAliveTimer()
		keepAliveTimer = time.NewTimer(60 * time.Second)
	})
	originalRegister, originalUpdate := consumer.SendRegisterNFInstance, consumer.SendUpdateNFInstance
	t.Cleanup(func() {
		consumer.SendRegisterNFInstance, consumer.SendUpdateNFInstance = originalRegister, originalUpdate
		withKeepAliveTimerLock(stopKeepAliveTimer)
	})
	var mu sync.Mutex
	var sent []models.PatchItem
	consumer.SendUpdateNFInstance = func(patchItem []models.PatchItem) (*models.NFProfile, *models.ProblemDetails, error) {
		mu.Lock()
		sent = patchItem
		mu.Unlock()
		return models.NewNFProfileWithDefaults(), nil, nil
	}
	consumer.SendRegisterNFInstance = func(c []nfConfigApi.SessionManagement) (*models.NFProfile, string, error) {
		t.Error("NFRegister called after a successful heart-beat")
		profile := models.NewNFProfileWithDefaults()
		profile.SetHeartBeatTimer(60)
		return profile, "", nil
	}
	heartbeatNF(nil)
	mu.Lock()
	defer mu.Unlock()
	return sent
}

func setLoadReport(t *testing.T, m *loadMeter) {
	t.Helper()
	loadMu.Lock()
	previous := loadReport
	loadReport = m
	loadMu.Unlock()
	t.Cleanup(func() { loadMu.Lock(); loadReport = previous; loadMu.Unlock() })
}

func TestHeartbeatWithoutLoadReportIsUnchanged(t *testing.T) {
	setLoadReport(t, nil)
	ops := heartbeatOps(t)
	if len(ops) != 1 || ops[0].Op != models.PATCHOPERATION_REPLACE || ops[0].Path != "/nfStatus" || ops[0].Value != models.NFSTATUS_REGISTERED {
		t.Errorf("heart-beat %+v, want only replace /nfStatus REGISTERED", ops)
	}
}

func TestHeartbeatReportsLoad(t *testing.T) {
	f := newFakeCPU()
	setLoadReport(t, f.meter(1))

	// The first heart-beat starts the measurement and sends no load.
	if ops := heartbeatOps(t); len(ops) != 1 {
		t.Fatalf("first heart-beat %+v, want nfStatus only", ops)
	}

	f.advance(60*time.Second, 0) // an idle minute: load 0 must still be sent
	ops := heartbeatOps(t)
	if len(ops) != 3 || ops[0].Path != "/nfStatus" ||
		ops[1].Op != models.PATCHOPERATION_ADD || ops[1].Path != "/load" || ops[1].Value != int32(0) ||
		ops[2].Op != models.PATCHOPERATION_ADD || ops[2].Path != "/loadTimeStamp" || ops[2].Value != "2026-10-24T09:01:00Z" {
		t.Fatalf("heart-beat %+v", ops)
	}
	// "value" is omitempty on an interface: a zero load must still be on the wire, or the
	// NRF would get an "add" without a value.
	b, err := json.Marshal(ops[1])
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"value":0`) {
		t.Errorf("load 0 encoded as %s", b)
	}

	f.advance(60*time.Second, 15*time.Second)
	if ops := heartbeatOps(t); len(ops) != 3 || ops[1].Value != int32(25) {
		t.Errorf("heart-beat %+v, want load 25", ops)
	}
}

func TestEnableLoadReportCPUs(t *testing.T) {
	fallback := cgroupCPUs(cgroupFS)
	if fallback <= 0 {
		fallback = float64(runtime.NumCPU())
	}
	for _, c := range []struct {
		name string
		cpus float64
		want float64
	}{
		{"configured", 2.5, 2.5},
		{"configured above the host", 4096, 4096},
		{"not configured", 0, fallback},
		{"negative is not configured", -1, fallback},
	} {
		setLoadReport(t, nil)
		if got := EnableLoadReport(c.cpus); got != c.want {
			t.Errorf("%s: EnableLoadReport(%v) = %v, want %v", c.name, c.cpus, got, c.want)
		}
		loadMu.Lock()
		m := loadReport
		loadMu.Unlock()
		if m == nil || m.capacity != c.want {
			t.Errorf("%s: load meter %+v, want capacity %v", c.name, m, c.want)
		}
	}
}

func TestEnableLoadReport(t *testing.T) {
	setLoadReport(t, nil)
	EnableLoadReport(0)
	loadMu.Lock()
	m := loadReport
	loadMu.Unlock()
	if m == nil || m.capacity <= 0 {
		t.Fatalf("load meter %+v", m)
	}
	if ops := loadPatch(); ops != nil {
		t.Errorf("first loadPatch %+v, want nil", ops)
	}
	time.Sleep(10 * time.Millisecond)
	ops := loadPatch()
	if len(ops) != 2 {
		t.Fatalf("second loadPatch %+v", ops)
	}
	if v, ok := ops[1].Value.(string); !ok {
		t.Errorf("loadTimeStamp %v", ops[1].Value)
	} else if _, err := time.Parse(time.RFC3339, v); err != nil {
		t.Errorf("loadTimeStamp %q: %v", v, err)
	}
	if v := ops[0].Value.(int32); v < 0 || v > 100 {
		t.Errorf("load %d out of range", v)
	}
}
