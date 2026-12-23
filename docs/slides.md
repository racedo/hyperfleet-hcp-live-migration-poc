---
marp: true
theme: default
paginate: true
---

# Multi-Cluster Hosted Control Planes

### Eliminating the Management Cluster as a Single Point of Failure with HyperFleet

**Ramon Acedo Rodriguez** · Product Management — Hosted Control Planes
*Anonymized public slide deck (`OCPSTRAT-3614` / `OCPSTRAT-3993` PoC)*

---

## Executive Overview

### Resilient HCPs beyond one management cluster

- **The customer blocker:** Why enterprise buyers still view the management cluster as a single point of failure.
- **HyperFleet in plain terms:** A reusable lifecycle building block — *air traffic control above the runways*.
- **Multi-Cluster HCP architecture:** Combining HyperShift `Unmanaged` etcd with fleet-wide lifecycle orchestration.
- **Evidence and phased plan:** What the PoC proved live, what remains open, and the phased path forward.

---

## The Customer Reality

### HCP adoption grows rapidly; MC resilience is the #1 ask

> Enterprise teams love HCP density — but ask what happens if the management cluster fails.

| Metric | Trend / Reality |
| :--- | :--- |
| **Combined HCP fleet growth** | **+41%** growth in six months (Apr–Oct 2026) |
| **Self-managed external HCPs** | **+55%** growth in customer & partner self-managed deployments (Apr–Oct 2026) |
| **Competing self-managed HCP engines surviving full MC loss without restore** | **0** — no competing self-managed HCP engine survives full MC loss without a restore |

---

## Honest Failure Boundaries Today

### Separate what survives today from the real SPOF gap

| What already survives today | Where the real SPOF gap remains |
| :--- | :--- |
| MC API outages do not stop running clusters | Losing MC workers stops hosted cluster APIs |
| Data-plane workloads keep running on MC loss | Deploys, scaling, and upgrades pause |
| MC API loss leaves hosted APIs serving | Cold DR loses writes since last snapshot (`RPO > 0`) |
| Backup/restore recovers HCPs onto any MC | Cold MC recovery still requires manual rebuild steps |

---

## HyperFleet in Plain Terms

> **"HyperFleet is air traffic control — not another runway."**

### A SQL-backed lifecycle engine built to run anywhere

- **SQL-first, Kubernetes-optional:** Backed by PostgreSQL (not etcd) — runs on cloud, VMs, or OpenShift without tying fleet intent to one cluster.
- **Path to multi-MC etcd & live migration:** Step 1 spreads etcd across MCs (`RPO = 0`); storing cluster intent in SQL unlocks live migration across MCs (`OCPSTRAT-3614`).
- **Strategic engine across clouds & on-prem:** Reusable across public cloud, partner datacenters, and fleet management planes.

---

## Multi-Cluster HCP Architecture

> **"Moving etcd out is step one — not the whole answer."**
>
> Surviving total management cluster loss requires preserving **state**, **identity**, **ownership**, and **connectivity** together as one lifecycle.

```text
HyperShift Unmanaged etcd  ──▶  External / fleet-spread etcd  ──▶  HyperFleet lifecycle  ──▶  Multi-Cluster HCP
 (multi-endpoint seam)           (on MCs or anywhere)              (intent, PKI, failover)    (minutes-scale re-home, RPO = 0)
```

---

## Four Pillars of Continuity

All four pillars are required to turn a cold restore into an automated live failover:

1. **Preserve cluster state:** Spread 3 etcd members across 3 MCs (member 0 with the CP). Losing any single MC leaves 2/3 serving (`RPO = 0`).
2. **Preserve cluster identity:** Keep cluster specs, PKI, etcd encryption keys, and CAPI state outside any single MC.
3. **Transfer ownership safely:** Recreate the hosted control plane on a surviving MC and retire the source MC so it never causes split-brain.
4. **Reconnect users & workers:** Re-point fixed control-plane endpoints (`API`, `OAuth`, `Konnectivity`, `Ignition`) so worker nodes and `oc` reconnect cleanly.

---

## Three Live Use Cases

All three use cases run live on one unified Hosted Cluster (`hcp-live-mig`) with external KubeVirt workers and 3-MC `Unmanaged` etcd:

1. **Use Case 1 — Kill an etcd-only MC:** Power off the MC holding the etcd leader (no HCP on it). Prove cluster state `RPO = 0`, live API writes & scaling continue, and live repair onto a spare MC.
2. **Use Case 2 — Live-migrate an HCP (planned maintenance):** Move a running Hosted Control Plane to another MC via one HyperFleet API change. Prove `~5s` traffic cutover, same kubeconfig, and `0` app restarts.
3. **Use Case 3 — Kill the active HCP MC (worst-case disaster):** Power off the MC hosting **both** the active HCP and an etcd member. Prove automated failover from HyperFleet state (`~54s`) with `RPO = 0` and `0` app restarts.

---

## Live Architecture (Slide 12 Diagram)

![Multi-Cluster HCP + HyperFleet Architecture](images/architecture-diagram.svg)

---

## Use Case 1: etcd Quorum Survival & Live Repair

| Step | Action | Result |
| :--- | :--- | :--- |
| **1. Healthy cluster** | `hcp-live-mig` on `mc3`, 3 etcd members across `mc2`–`mc4`, external KubeVirt workers | Baseline steady-state write: `0.5s–2.5s` |
| **2. Kill `mc2` (etcd leader)** | Power off `mc2`, destroying the Raft leader | Web app keeps running on workers with **`0` restarts** |
| **3. Write & scale live** | `mc3` + `mc4` hold 2/3 quorum; leader re-elected | Live ConfigMap write (`~12s` first write) & app scale `1 -> 2` succeed while `mc2` is dead |
| **4. Repair on spare `mc1`** | `etcdctl member remove` + `member add` onto spare `mc1` | Syncs live via Raft (`63s` full cold PVC + pod + sync) with **`RPO = 0`** |

---

## What HyperFleet Stores Outside Management Clusters

> **Division of state:** Cluster runtime data (Deployments, ConfigMaps, Secrets) lives in 3-MC etcd (`RPO = 0`). Control-plane pods on each MC are 100% stateless and disposable.

1. **Cluster & NodePool intent:** `HostedCluster` & `NodePool` specs, release image version, target placement (`spec.hostedOnMC`) in PostgreSQL.
2. **PKI & signing keys:** Root CAs, API/serving certs, ServiceAccount signing keys (production: Vault/KMS via `ExternalSecret` + `spec.pki`).
3. **CAPI & infra objects:** Full 7-kind CAPI hierarchy (`Cluster`, `KubevirtCluster`, `KubevirtMachineTemplate`, `MachineDeployment`, `MachineSet`, `Machine`, `KubevirtMachine`) so the new MC adopts live workers with **zero VM recreation**.
4. **Endpoint & observed status:** Fixed HCP VIP (`spec.frontdoorVIP`), observed active MC (`active_mc`), automated LB cutover, exact same kubeconfig.

---

## Use Case 2 & Use Case 3: Planned Migration & Disaster Failover

| Use Case 2 · Planned Live Migration (`mc3 → mc4`) | Use Case 3 · Disaster Failover (`mc4 DEAD → mc3`) |
| :--- | :--- |
| 1. `PATCH hostedOnMC=mc4` | 1. Power off `mc4` (active HCP + etcd `m3`) |
| 2. Pause `mc3` & sync PKI / HC / NP / CAPI | 2. `mc1` + `mc3` hold 2/3 etcd quorum (`0` restarts) |
| 3. Start HCP on `mc4` against live etcd | 3. `PATCH hostedOnMC=mc3`; adapter detects `mc4` dead |
| 4. Flip L4 front-door VIP (**`4.7s`**) | 4. Restores PKI/CAPI on `mc3` & flips VIP (**`54.4s`** total, `4.2s` VIP) |
| 5. Scale `mc3` HCP to `0` & unpause CAPI on `mc4` | 5. Exact same kubeconfig, all proof ConfigMaps intact (**`RPO = 0`**) |

---

## Measured PoC Evidence Summary

| Metric | Measured Live Result |
| :--- | :--- |
| **Cluster state RPO & app restarts** | **`0`** — zero lost etcd writes and `0` data-plane restarts across all use cases |
| **Planned migration VIP cutover** | **`4.7s` (`~5s`)** — same kubeconfig, source MC scaled to `0/0`, ready for maintenance |
| **Unplanned dead-MC failover** | **`54.4s`** total recovery from external state (`4.2s` VIP cutover), zero calls to dead MC |
| **CAPI worker adoption** | **`2/2` Ready** (`NodePool`, `MachineDeployment`, `MachineSet`, `Machine`, `KubevirtMachine`) with **`0` duplicate VMs** |

---

## Findings, Limitations & Phased Path

### Engineering gaps to close for GA (see [`DESIGN.md`](../DESIGN.md))
- **Externalized PKI (`spec.pki` + KMS/Vault):** Replace out-of-band Secret mirroring with `ExternalSecret` references.
- **Native HyperFleet delivery (ADR-0005 / ADR-0030):** Replace PoC Python daemon with YAML `hyperfleet-adapter` + `hyperfleet-applier` (or Job-based adapter) with zero MC kubeconfigs on the hub.
- **CAPI state handoff:** Productize top-down 7-kind CAPI restoration, UID re-linking, `--subresource=status`, and `Cluster.spec.paused` handling.
- **Multi-endpoint `Unmanaged` etcd & StatefulSet members:** Avoid bare etcd pods and support multi-endpoint failover natively in HyperShift.

### Phased Roadmap
1. **Now — Field reframing:** Clarify API vs. worker loss; position two-tier DR (backup + active path).
2. **Q1 2027 — Real HyperShift PoC:** Multi-endpoint `Unmanaged` etcd + automated CP re-home across 3 MCs.
3. **H1 2027 — Multi-cluster etcd:** `RPO = 0` state resilience, truthful etcd health, and live PKI rotation.
4. **H2 2027 — Auto CP re-home:** Externalize PKI/CAPI state, automate source-MC retirement, and automate endpoint failover.
5. **CY28+ — Planned mobility:** Drain MCs for upgrades, rebalance density, and add 2-site + arbiter.
