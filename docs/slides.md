# Multi-Cluster Hosted Control Planes

### Eliminating the Management Cluster as a Single Point of Failure with HyperFleet

**Ramon Acedo Rodriguez** · Product Management — Hosted Control Planes
*`OCPSTRAT-3614` / `OCPSTRAT-3993` PoC*

---

## Executive Overview

### Resilient HCPs beyond one management cluster

- **The customer blocker:** Why enterprise buyers still view the management cluster as a single point of failure.
- **HyperFleet in plain terms:** A SQL-backed lifecycle controller that reconciles desired and observed cluster state across management clusters.
- **Multi-Cluster HCP architecture:** Combining HyperShift `Unmanaged` etcd with fleet-wide lifecycle orchestration.
- **Evidence and open gaps:** What the PoC proved live and the engineering gaps to close for production.

---

## The Customer Reality

### HCP adoption grows rapidly; MC resilience is the #1 ask

> Enterprise teams love HCP density — but ask what happens if the management cluster fails.

| Metric | Trend / Reality |
| :--- | :--- |
| **Combined HCP fleet growth** | **+41%** growth in six months (Apr–Oct 2026) |
| **Self-managed external HCPs** | **+55%** growth in customer & partner self-managed deployments (Apr–Oct 2026) |
| **Backup/restore state loss today** | **`RPO > 0`** — snapshot-based backup/restore loses cluster state written since the last backup and relies on operator-triggered recovery |

---

## Honest Failure Boundaries Today

### Separate what survives today from the real SPOF gap

| What already survives today | Where the real SPOF gap remains |
| :--- | :--- |
| Hosted workloads are decoupled from the management cluster | Losing the MC takes down hosted cluster APIs |
| Data-plane workloads keep serving traffic on full MC loss | Deploys, scaling, and upgrades pause |
| Worker nodes stay up, isolated from MC failures | Backup/restore loses writes since last snapshot (`RPO > 0`) |
| Backup/restore recovers HCPs onto any MC | Recovery is operator-triggered with higher RTO |

---

## HyperFleet in Plain Terms

> **"HyperFleet separates desired cluster state from where the control plane runs."**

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

## Live Demo: External Etcd & Live HCP Migration Across Management Clusters

### Eliminating the single Management Cluster as a single point of failure

All three scenarios run live on one unified Hosted Cluster (`hcp-live-mig`) with external KubeVirt workers and 3-MC `Unmanaged` etcd:

1. **Scenario 1 — Kill an etcd member:** Power off the node holding the etcd leader (no HCP on it). To prove cluster state `RPO = 0`, we write to etcd, scale a live app, and recover etcd on a spare node.
2. **Scenario 2 — Live-migrate an HCP (planned maintenance):** Move a running Hosted Control Plane to another MC via one HyperFleet API change. Prove `~3–5s` traffic cutover, same kubeconfig, and `0` app restarts.
3. **Scenario 3 — Kill the active HCP MC (worst-case disaster):** Power off the MC hosting **both** the active HCP and an etcd member. Trigger failover via one HyperFleet API call (`~54s` recovery) with `RPO = 0` and `0` app restarts.

---

## Demo Infrastructure

### One OpenShift Virtualization cluster hosts the entire lab

Everything runs on a single OpenShift Virtualization cluster as VMs and pods — keeping the multi-MC fleet simple:

1. **4 MC VMs + etcd pods:** 4 VMs run Single-Node OpenShift Management Clusters (`mc1`–`mc4`) with HyperShift. For lab convenience, the 3-member (+1 spare) `Unmanaged` etcd cluster runs as pods inside these MCs (could run anywhere).
2. **HyperFleet & Postgres pods:** HyperFleet API, Sentinel, RabbitMQ, adapter, and PostgreSQL DBs run as pods on the OCP Virt cluster outside all MCs (could also run on VMs or in the cloud).
3. **MetalLB VIP front-door:** HAProxy + MetalLB LoadBalancer VIP runs on OCP Virt outside the MCs, exposing fixed API, OAuth, Konnectivity, and Ignition endpoints routed to whichever MC hosts the active HCP.
4. **2 worker VMs + portable HCP:** 2 VMs on OCP Virt form the hosted cluster's KubeVirt data plane. The HCP control plane runs in **one MC at a time** and moves between MCs with zero impact on the worker VMs.

---

## Live Architecture (Architecture Diagram)

![Multi-Cluster HCP + HyperFleet Architecture](images/architecture-diagram.svg)

---

## Scenario 1: etcd Quorum Survival & Live Repair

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
2. **PKI & signing keys:** Root CAs, API/serving certs, ServiceAccount signing keys — cached in PostgreSQL (`adapter_state`) so any MC preserves the exact same cluster identity.
3. **CAPI & infra objects:** Full 7-kind CAPI hierarchy (`Cluster`, `KubevirtCluster`, `KubevirtMachineTemplate`, `MachineDeployment`, `MachineSet`, `Machine`, `KubevirtMachine`) so the new MC adopts live workers with **zero VM recreation**.
4. **Endpoint & observed status:** Fixed HCP VIP (`spec.frontdoorVIP`), observed active MC (`active_mc`), automated LB cutover, exact same kubeconfig.

---

## Scenario 2: Planned HCP Live Migration (`mc3 → mc4`)

| Step | Action | Result |
| :--- | :--- | :--- |
| **1. Change intent in HyperFleet** | `PATCH spec.hostedOnMC=mc4`; Sentinel fires CloudEvent | Adapter pauses `mc3` HC, NodePool & CAPI; syncs PKI + CAPI snapshot to PostgreSQL |
| **2. Boot HCP on `mc4`** | Restores PKI & manifests onto `mc4` | Starts `HostedControlPlane` against live 3-MC etcd with identical cluster identity |
| **3. Cut over VIP (`~3–5s`)** | Flips HAProxy L4 front-door VIP → `mc4` (**`~3s`**) | Scales `mc3` CP to `0/0`; restores & unpauses CAPI on `mc4` (`2/2` adopted) |
| **4. Zero-impact result** | Verify workload & client access | Exact same kubeconfig works; `hcp-demo-web` `2/2 Running` (`0` restarts, `0` duplicate VMs); `mc3` ready for maintenance |

---

## Scenario 3: Kill Active HCP MC & Disaster Failover (`mc4 DEAD → mc3`)

| Step | Action | Result |
| :--- | :--- | :--- |
| **1. Kill active `mc4`** | Power off `mc4` (active HCP + etcd `m3`) | Hosted API stops; KubeVirt workers keep serving (`0` restarts); `mc1` + `mc3` hold `2/3` etcd quorum |
| **2. Trigger failover** | `PATCH spec.hostedOnMC=mc3` | Adapter detects `mc4` is dead (unreachable); zero API calls needed to the dead MC |
| **3. Rebuild on `mc3` (`~52–54s`)** | Restores PKI, HC/NP & CAPI from PostgreSQL | Wakes `HostedControlPlane` against live etcd; flips VIP → `mc3` (**`~3–4s`**) & unpauses CAPI |
| **4. Verified `RPO = 0`** | Verify state & worker adoption | Full recovery in **`~52–54s`**; same kubeconfig works; all proof ConfigMaps intact (`RPO = 0`); `2/2` workers re-adopted, `0` restarts |

---

## Measured PoC Evidence Summary

| Metric | Measured Live Result |
| :--- | :--- |
| **Cluster state RPO & app restarts** | **`0`** — zero lost etcd writes and `0` data-plane restarts across all 3 scenarios |
| **Planned migration VIP cutover** | **`~3–5s`** — same kubeconfig, source MC scaled to `0/0`, ready for maintenance (verified across all 4 MCs: `mc3 → mc1 → mc2 → mc4 → mc3`) |
| **Unplanned dead-MC disaster failover** | **`~51–54s`** total recovery from PostgreSQL external state (`~3–4s` VIP cutover), zero calls to dead MC |
| **CAPI worker adoption** | **`2/2` Ready** (`NodePool`, `MachineDeployment`, `MachineSet`, `Machine`, `KubevirtMachine`) with **`0` duplicate VMs** |

---

## Findings & Limitations

### Engineering gaps to close for production (see [`DESIGN.md`](../DESIGN.md))
- **Externalized PKI (`spec.pki` + KMS/Vault):** Replace out-of-band Secret mirroring with `ExternalSecret` references.
- **Native HyperFleet delivery (ADR-0005 / ADR-0030):** Replace PoC Python daemon with YAML `hyperfleet-adapter` + `hyperfleet-applier` (or Job-based adapter) with zero MC kubeconfigs on the hub.
- **CAPI state handoff:** Productize top-down 7-kind CAPI restoration, UID re-linking, `--subresource=status`, and `Cluster.spec.paused` handling.
- **Multi-endpoint `Unmanaged` etcd & StatefulSet members:** Avoid bare etcd pods and support multi-endpoint failover natively in HyperShift.
