<!-- SPDX-FileCopyrightText: 2026 TOSSI Foundation -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

<p align="center">
  <img src="docs/images/tossi_logo.webp" width="96" alt="TOSSI logo">
</p>

<h1 align="center">TOSSI Core SMF</h1>

<p align="center">
  The Session Management Function of TOSSI Core: it sets up PDU sessions and controls the UPFs over PFCP.
</p>

<p align="center">
  <a href="https://github.com/TOSSI-Foundation/TOSSI-CORE"><b>TOSSI Core</b></a>
  &nbsp;·&nbsp;
  <a href="https://tossi.org/docs/">Documentation</a>
  &nbsp;·&nbsp;
  <a href="#build-from-source">Build from source</a>
</p>

## Overview

The SMF handles the PDU sessions of the UEs. It receives session requests from the AMF, gets the session policy from
the PCF, selects a UPF for the slice and DNN, gives the UE an address, and installs the packet rules in the UPF over
N4 (PFCP). It can work with several UPFs, and it registers with the NRF.

TOSSI Core SMF is based on the SD-Core SMF (Open Networking Foundation), which is derived from free5GC.

| Item | Value |
|---|---|
| Version | 4.3.3 (file `VERSION`) |
| Go module | `github.com/TOSSI-Foundation/tossi-smf` |
| Shared libraries | tossi-libs (OpenAPI models, NAS, NGAP, logger) |
| Licence | Apache-2.0 |

## What TOSSI adds

These changes are TOSSI work on top of the upstream SMF. The full record is in the git history.

| Change | Description |
|---|---|
| Usage reporting (URR) | The SMF attaches a Usage Reporting Rule to the downlink PDR of each session, with a volume threshold and a volume quota, and sends it to the UPF in the PFCP Session Establishment Request. A URR-capable UPF (such as TOSSI Core eUPF) meters the traffic and enforces the quota. See [URR-SUPPORT.md](URR-SUPPORT.md). |
| Per-subscriber usage | Used bytes are kept per SUPI in MongoDB (collection `smf.data.subUsage`), from the usage reports of the UPF. A new session gets the remaining quota, so a UE cannot reset its data cap by attaching again. |
| Nsmf_EventExposure | PDU_SES_EST, PDU_SES_REL and UE_IP_CH events (TS 29.508), in `producer/event_exposure.go`. |
| UE address reported to the PCF | When the UPF assigns the UE address, the SMF sends an SM policy update with `UE_IP_CH`, so AF requests addressed by UE IP can be bound to the session. |
| UE-requested modification | A PDU Session Modification Request that only deletes QoS rules (5GSM cause #83 or #84) is accepted; other requests are rejected with a cause, so the UE does not repeat them. |
| Bounded PFCP waits | Every wait for a PFCP answer has a limit (`SMF_PFCP_RESPONSE_WAIT` overrides it), so a lost answer does not block later requests for the same session. |
| NF load in the NRF heart-beat | With `enableNfLoadReport`, each heart-beat carries the SMF's CPU load (TS 29.510). |
| Fixes | UE addresses stay inside the configured pool after SMF restarts; no panic when the serving AMF is missing from the NRF cache; URR configuration is guarded when no configuration is loaded. |
| TOSSI Core logging | Log lines in the TOSSI Core format, a ready line and a periodic status line (sessions, UPFs, associated UPFs), using tossi-libs. |
| Rebranding | Module path, database and Kafka names changed to TOSSI names (`tossi_smf`, `tossi-data-source-smf`). |

## Interfaces

| Interface | Peer | Protocol and specification |
|---|---|---|
| N11 | AMF | Nsmf_PDUSession (TS 29.502), Namf_Communication (TS 29.518) |
| N7 | PCF | Npcf_SMPolicyControl (TS 29.512) |
| N10 | UDM | Nudm_SDM (TS 29.503) |
| NRF | NRF | Nnrf_NFManagement and Nnrf_NFDiscovery (TS 29.510) |
| Event exposure | Subscribing NFs | Nsmf_EventExposure (TS 29.508) |
| N4 | UPF | PFCP (TS 29.244), UDP port 8805 by default |
| N1 (through the AMF) | UE | 5GSM messages (TS 24.501) |

The sample configuration serves the SBI on port 29502 and the services `nsmf-pdusession`, `nsmf-event-exposure`
and `nsmf-oam`. Prometheus metrics are served on port 9089. Session events can be sent to Kafka (`kafkaInfo`).

## Configuration

The SMF is started with a configuration file and a UE routing file:

```sh
smf -cfg config/smfcfg.yaml -uerouting config/uerouting.yaml
```

Sample files are in [`config/`](config). Main settings of the `configuration` section:

| Key | Use |
|---|---|
| `sbi` | Scheme, register and binding address, port and TLS files of the SBI |
| `nrfUri` | Address of the NRF |
| `webuiUri` | Address of the NMS the SMF polls every 5 seconds for slice and UPF configuration (`/nfconfig/session-management`). Default `http://webui:5001`. |
| `pfcp.addr` | Address of the N4 interface |
| `enableUPFAdapter` | Send PFCP through the UPF adapter |
| `mongodb`, `enableDBStore` | Database for session state and subscriber usage |
| `kafkaInfo` | Kafka broker and topic |
| `staticIpInfo` | Static UE addresses per DNN and IMSI |
| `urr` | `enable`, `volumeThresholdBytes`, `volumeQuotaBytes` for usage reporting |
| `enableNfLoadReport`, `nfLoadCpus` | NF load in the NRF heart-beat |

In TOSSI Core, the SMF is configured and started by the deployment, and the slice and UPF settings come from TOSSI NMS.

## Build from source

The module uses tossi-libs from a sibling folder (`replace ... => ../tossi-libs` in `go.mod`), so check out both
repositories side by side:

```sh
git clone https://github.com/TOSSI-Foundation/tossi-libs
git clone https://github.com/TOSSI-Foundation/tossi-smf
cd tossi-smf

make build          # binary in bin/smf
make test-local     # unit tests
```

Container image (tossi-libs is a second build context):

```sh
docker build --build-context tossilibs=../tossi-libs -t tossi/smf:dev .
```

`make help` lists the other targets (lint, REUSE check, Docker push).

## Project layout

```text
callback/        SBI callbacks (NF status notifications)
config/          sample configuration and UE routing files
consumer/        clients for the NRF, PCF, UDM and AMF
context/         SMF context, UPF selection, data paths, IP allocation, URR
eventexposure/   Nsmf_EventExposure routes
factory/         configuration loading
pdusession/      Nsmf_PDUSession routes
pfcp/            PFCP messages, handlers, UDP transport and UPF adapter
polling/         configuration polling from the NMS
producer/        PDU session procedures, event exposure, ULCL
qos/             PCC rules, QoS rules and flows
design/          UPF selection design notes
docs/            images and security notes
```

## License

Licensed under the Apache License, Version 2.0 (see [LICENSE](LICENSE)). This repository contains code from the
projects listed in References; their copyright notices are kept in the source files and in [NOTICE.txt](NOTICE.txt).

## References

| Project | Use in this repository | Licence |
|---|---|---|
| [SD-Core SMF](https://github.com/omec-project/smf) (Open Networking Foundation) | Upstream project this SMF is forked from | Apache-2.0 |
| [free5GC](https://www.free5gc.org/) | Origin of the SD-Core SMF | Apache-2.0 |
| [tossi-libs](https://github.com/TOSSI-Foundation/tossi-libs) | OpenAPI models and clients, NAS, NGAP, logger | Apache-2.0 |
| TOSSI NMS | Slice and UPF configuration (polled over HTTP) | |
| [go-pfcp](https://github.com/wmnsk/go-pfcp) | PFCP messages and IEs | MIT |
| [Gin](https://github.com/gin-gonic/gin) | HTTP server for the SBI | MIT |
| [MongoDB Go Driver](https://go.mongodb.org/mongo-driver) | Session and usage storage | Apache-2.0 |
| [kafka-go](https://github.com/segmentio/kafka-go) | Event stream to Kafka | MIT |
| [Prometheus Go client](https://github.com/prometheus/client_golang) | Metrics | Apache-2.0 |
| [zap](https://go.uber.org/zap) | Logging | MIT |
| [urfave/cli](https://github.com/urfave/cli) | Command line | MIT |
| 3GPP TS 23.501 | System architecture for the 5G System | Specification |
| 3GPP TS 23.502 | Procedures for the 5G System | Specification |
| 3GPP TS 24.501 | Non-Access-Stratum (NAS) protocol for 5GS | Specification |
| 3GPP TS 29.244 | Interface between the Control Plane and the User Plane nodes (PFCP) | Specification |
| 3GPP TS 29.502 | Session Management Services | Specification |
| 3GPP TS 29.508 | Session Management Event Exposure Service | Specification |
| 3GPP TS 29.510 | Network Function Repository Services | Specification |
| 3GPP TS 29.512 | Session Management Policy Control Service | Specification |
| 3GPP TS 38.413 | NG Application Protocol (NGAP) | Specification |
