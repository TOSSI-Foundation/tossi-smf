# SMF URR (Usage Reporting) support — feature add-on

This document describes the addition of **URR (Usage Reporting Rule)** support to the SD-Core SMF
(`omec-project/smf`), enabling the SMF to instruct the UPF (over PFCP/N4) to **meter** per-session
traffic and **enforce volume quotas**.

- **Base:** `omec-project/smf` @ tag **`v4.1.0`** (the commit behind the deployed `rel-4.1.0` image).
- **Reference implementation:** `free5gc/smf` @ **`v1.4.5`** (which has full URR support).
- **Commit:** `e0787fe` — *"feat: implement URR (usage reporting) support in the SMF"*.
- **Author:** Shiva-Marshall.

---

## 1. Why this was needed

Before this change, the SD-Core SMF had URR as a **bare stub** — across the entire codebase URR
appeared in exactly two places:

```go
// context/pfcp_rules.go (before)
type PDR struct { ... URR *URR ... }   // a field on the PDR
type URR struct{}                       // an EMPTY struct — no fields
```

There was **no** `CreateURR` IE builder, nothing that populated the `URR` field, and no charging /
usage-reporting logic. So the SMF **never installed a URR on any UPF**. Consequently a URR-capable
UPF (e.g. **eUPF**) could not be exercised end-to-end — every PDR the SMF installed carried
`Urr1Id = 0`.

This is a *stripped* stub: SD-Core's SMF is forked from free5gc's SMF, which **does** implement URR;
omec-project replaced it with `type URR struct{}`. This change restores functional URR, translated to
the PFCP library SD-Core uses (`github.com/wmnsk/go-pfcp v0.0.24`, the same one eUPF parses with;
free5gc uses its own `github.com/free5gc/pfcp`, so it is a *structural* reference, not copy-paste).

---

## 2. What it does (behaviour)

For every PDU session, the SMF now:

1. **Allocates a URR** (from the UPF's existing `urrIDGenerator`) and attaches it to the session's
   **downlink PDR**.
2. Gives that URR a **Volume Threshold** (default **1 MiB**) and a **Volume Quota** (default
   **5 MiB**), with **Measurement Method = Volume** and **Reporting Triggers = Volume Threshold +
   Volume Quota**.
3. Emits a **`CreateURR`** IE in the **PFCP Session Establishment Request**, and references the URR id
   from the **`CreatePDR`** (so the UPF meters that PDR's traffic against the URR).

The UPF (eUPF) then meters the downlink flow into the URR, raises the threshold/quota flags, and
enforces the quota by dropping traffic once the quota is exceeded.

```
UE ── DL data ──▶ eUPF ──(meter into URR)──▶ compare vs threshold/quota
                              │
                              └─ quota exceeded ▶ XDP_DROP (enforced at the UPF)
```

> **Scope:** this add-on covers URR **creation + installation + quota enforcement at the UPF**
> (the part needed to exercise a URR-capable UPF). The default limits are constants
> (`UrrDefaultVolumeThreshold` / `UrrDefaultVolumeQuota`); making them configurable via `smfcfg.yaml`,
> attaching URRs to uplink PDRs, and consuming the UPF's Usage Reports back at the SMF are documented
> follow-ups.

---

## 3. Files changed / added — exact code

Five files. Each snippet below is the exact change.

### 3.1 `context/pfcp_rules.go` — flesh out the URR struct + defaults

Replaced the empty stub with real fields and added the default limits.

```go
// Usage Report Rule
type URR struct {
	URRID           uint32
	VolumeThreshold uint64
	VolumeQuota     uint64
	State           RuleState
}

// Default URR volume limits (bytes), used when the SMF attaches a URR to a PDR
// so a URR-capable UPF (e.g. eUPF) meters the flow and enforces a volume quota.
// TODO: make configurable via smfcfg.
const (
	UrrDefaultVolumeThreshold uint64 = 1 << 20 // 1 MiB
	UrrDefaultVolumeQuota     uint64 = 5 << 20 // 5 MiB
)
```

The existing `PDR` struct already had a `URR *URR` field (line 30) — now it points to a populated
struct instead of an empty one.

### 3.2 `context/upf.go` — URR id allocation + constructor

The `UPF` struct already had an (unused) `urrIDGenerator` (initialised in `RetrieveUPFNodeByNodeID`
as `idgenerator.NewGenerator(1, math.MaxUint32)`). Added a `urrID()` helper and an `AddURR()`
constructor, mirroring the existing `qerID()` / `AddQER()`.

```go
func (upf *UPF) urrID() (uint32, error) {
	if upf.UPFStatus != AssociatedSetUpSuccess {
		return 0, fmt.Errorf("this upf not associate with smf")
	}
	tmpID, err := upf.urrIDGenerator.Allocate()
	if err != nil {
		return 0, err
	}
	return uint32(tmpID), nil
}

func (upf *UPF) AddURR() (*URR, error) {
	if upf.UPFStatus != AssociatedSetUpSuccess {
		return nil, fmt.Errorf("this upf do not associate with smf")
	}

	urr := new(URR)
	URRID, err := upf.urrID()
	if err != nil {
		return nil, err
	}
	urr.URRID = URRID
	return urr, nil
}
```

### 3.3 `context/datapath.go` — attach a URR to each downlink PDR

In `ActivateDlLinkPdr()`, right after the default QER is attached
(`DLPDR.QER = append(DLPDR.QER, defQER)`), attach a new URR with the default limits.

```go
// Attach a Usage Reporting Rule (URR) so a URR-capable UPF (e.g. eUPF)
// meters this downlink flow and enforces a volume quota.
if newURR, err := dpNode.UPF.AddURR(); err != nil {
	logger.CtxLog.Errorln("failed to add URR to downlink PDR:", err)
} else {
	newURR.VolumeThreshold = UrrDefaultVolumeThreshold
	newURR.VolumeQuota = UrrDefaultVolumeQuota
	newURR.State = RULE_INITIAL
	DLPDR.URR = newURR
	logger.CtxLog.Infof("attached URR[%d] (threshold=%d quota=%d) to downlink PDR[%d]",
		newURR.URRID, newURR.VolumeThreshold, newURR.VolumeQuota, DLPDR.PDRID)
}
```

### 3.4 `pfcp/message/build.go` — build & emit the PFCP `CreateURR`

Three edits in this file.

**(a)** In `pdrToCreatePDR()`, reference the URR id from the CreatePDR (after the QER loop):

```go
if pdr.URR != nil {
	ies = append(ies, ie.NewURRID(pdr.URR.URRID))
}
```

**(b)** New `urrToCreateURR()` that builds the `CreateURR` IE from the URR (go-pfcp constructors):

```go
// urrToCreateURR builds a CreateURR IE (volume measurement + threshold/quota
// reporting triggers) so the UPF meters the flow and enforces the quota.
func urrToCreateURR(urr *context.URR) *ie.IE {
	ies := make([]*ie.IE, 0)
	ies = append(ies, ie.NewURRID(urr.URRID))
	ies = append(ies, ie.NewMeasurementMethod(0, 1, 0)) // VOLUM
	// Reporting Triggers: Volume Threshold (octet5 bit2) + Volume Quota (octet6 bit1)
	ies = append(ies, ie.NewReportingTriggers(0x02, 0x01))
	if urr.VolumeThreshold != 0 {
		ies = append(ies, ie.NewVolumeThreshold(0x07, urr.VolumeThreshold, urr.VolumeThreshold, urr.VolumeThreshold))
	}
	if urr.VolumeQuota != 0 {
		ies = append(ies, ie.NewVolumeQuota(0x07, urr.VolumeQuota, urr.VolumeQuota, urr.VolumeQuota))
	}
	return ie.NewCreateURR(ies...)
}
```

**(c)** In `BuildPfcpSessionEstablishmentRequest()`, gather the URRs referenced by the initial PDRs
(dedup by id) and append a `CreateURR` for each (placed right after the QER block, before
`NewPDNType`):

```go
// Emit a CreateURR for each URR referenced by an initial PDR (dedup by ID).
urrMap := make(map[uint32]*context.URR)
for _, pdr := range pdrList {
	if pdr.State == context.RULE_INITIAL && pdr.URR != nil {
		urrMap[pdr.URR.URRID] = pdr.URR
	}
}
for _, urr := range urrMap {
	ies = append(ies, urrToCreateURR(urr))
}
```

### 3.5 `.dockerignore` (new)

```
.git
```

Excludes `.git` from the Docker build context so `go build .` inside the builder container does not
attempt VCS stamping (which fails on a repo owned by a different user → *"error obtaining VCS status:
exit status 128"*). The Dockerfile takes `VERSION`/`VCS_REF` via build-args, not from git, so this is
safe.

---

## 4. Resulting PFCP Session Establishment Request

With the change, the Session Establishment Request the SMF sends now contains (per session):

```
NodeID, F-SEID
CreatePDR   (uplink)        → PDR-ID, Precedence, PDI, FAR-ID, [QER-ID]
CreatePDR   (downlink)      → PDR-ID, Precedence, PDI(UE-IP + SDF), FAR-ID, QER-ID, URR-ID  ◀── new
CreateFAR   × N
CreateQER   × N
CreateURR                  → URR-ID, MeasurementMethod(VOLUM),                              ◀── new
                             ReportingTriggers(VOLTH|VOLQU),
                             VolumeThreshold(1 MiB), VolumeQuota(5 MiB)
PDNType
```

These IEs pass **unchanged** through the `upf-adapter` (it parses the message into go-pfcp's typed
struct — which has a `CreateURR []*ie.IE` field — replaces only NodeID/F-SEID, and re-marshals), so
they reach eUPF intact.

---

## 5. Build

The Dockerfile uses a `golang:1.26.5-bookworm` builder (`make all`) → `alpine` runtime.

```bash
cd sdcore-smf
docker build -t sdcore-smf:urr .
```

Compile check (whole module) used during development:

```bash
docker run --rm -v "$PWD":/app -w /app golang:1.26.5-bookworm \
  sh -c 'go build -buildvcs=false ./...'      # → exit 0
```

---

## 6. Deploy (replace the running SMF)

Same loop used for eUPF — import into the RKE2 cluster's containerd and swap the deployment image:

```bash
docker save sdcore-smf:urr | sudo /var/lib/rancher/rke2/bin/ctr -n k8s.io images import -
kubectl -n aether-5gc set image deploy/smf smf=docker.io/library/sdcore-smf:urr
kubectl -n aether-5gc patch deploy smf --type=json \
  -p='[{"op":"replace","path":"/spec/template/spec/containers/0/imagePullPolicy","value":"Never"}]'
kubectl -n aether-5gc rollout status deploy/smf
# then re-associate (adapter → smf) and attach a fresh UE
```

`enableUPFAdapter` stays `true` — the adapter is transparent to URR IEs, so no adapter change is
needed.

---

## 7. Verification — tested end-to-end with eUPF

Deployed over the running `rel-4.1.0` SD-Core, with eUPF as the UPF, and a UERANSIM UE.

**(a) The SMF installs the URR.** After the UE attached, eUPF's session dump showed the downlink PDR
now referencing a URR:

```
GET eupf:8080/api/v1/pfcp_sessions
  DL PDR  ueIP=192.168.236.185  FarId=5  QerId=5  Urr1Id=1     ◀── was 0 before
GET eupf:8080/api/v1/urr_map
  slot1: vol_threshold=1048576  vol_quota=5242880  flags=0     ◀── the SMF's values
```

**(b) Metering.** A real UE download metered into the URR (previously frozen at 0):

```
dl_vol:  196  →  5212  →  5,242,915       (downlink_packets climbing)
```

**(c) Quota enforcement.** Repeated downloads (quota = 5 MiB):

```
attempt 1:  downloaded ~4 MB, then dl_vol=5,242,915 (> quota) → flags=3 (VOLTH|VOLQU)
attempt 2:  downloaded 0 bytes   ◀── eUPF dropping all downlink (quota enforced)
attempt 3:  downloaded 0 bytes
```

**(d) Resume.** Clearing the quota resumed traffic:

```
PUT eupf:8080/api/v1/urr_map/1 {vol_quota:0}
download → 5,000,000 bytes   ◀── resumed
```

This is the full URR lifecycle — **measure → threshold/quota flag → enforce (block) → resume** —
driven by a real, SMF-installed URR. It was impossible before this feature add (the SMF never sent a
URR).

> **Note — bugs this exposed in eUPF:** testing this end-to-end uncovered two real eUPF datapath bugs
> that no synthetic test had caught, because no SMF ever installed a URR: (F2) the URR id was never
> written to the eBPF PDR map; (F3) the URR was not applied to SDF-filtered PDRs. Both are fixed in
> the eUPF fork (see its `ENHANCEMENTS.md`, entries F2/F3). The SMF change is what made them findable.

---

## 8. Follow-ups (not in this change)

- Make the threshold/quota values configurable via `smfcfg.yaml` (currently constants).
- Attach URRs to **uplink** PDRs as well (currently downlink only).
- Handle the UPF → SMF **Session Report Request (Usage Report)** at the SMF (ACK + record usage);
  reference free5gc `internal/context/pfcp_reports.go`.
- Optional **time**-based measurement / thresholds (TIMTH) in addition to volume.
