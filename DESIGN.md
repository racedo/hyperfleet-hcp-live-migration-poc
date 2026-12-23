# Design & Findings: HyperFleet-Driven HCP Live Migration (`OCPSTRAT-3614`)

This document captures the architectural design, comparison against upstream HyperFleet & OADP, and concrete engineering findings discovered while building and testing the live-migration PoC.

---

## 1. Core Architectural Premise

Making an OpenShift Hosted Control Plane (HCP) portable across Management Clusters (MCs) requires decoupling four things from any single MC:

| # | Concern | Why It Pins an HCP to One MC | How This PoC Decouples It | Target Production Architecture |
| :- | :--- | :--- | :--- | :--- |
| **1** | **Cluster Intent & Orchestration** | `HostedCluster` / `NodePool` CRs live in the MC's etcd | Stored in **HyperFleet API (PostgreSQL)** outside all MCs | Same — HyperFleet API + Sentinel + CloudEvents |
| **2** | **Guest Cluster State (etcd)** | Managed etcd PVCs live on one MC | **3-MC `Unmanaged` etcd** (`externalTrafficPolicy: Local`); target MC attaches to existing live quorum | Multi-MC / external managed etcd or regional etcd service |
| **3** | **Front-Door Endpoints** | Workers and clients connect to an MC-specific IP/DNS | **L4 TCP-passthrough VIP** (`HAProxy` + MetalLB) forwarding `APIServer`, `OAuth`, `Konnectivity`, `Ignition` | Cloud NLB / VPC Endpoint or on-prem Gateway API + BGP |
| **4** | **Identity (PKI) & Worker Ownership (CAPI)** | ~84 PKI Secrets and CAPI CRs live only in the MC's `clusters-<name>` namespace | Adapter caches PKI Secrets + full 7-kind CAPI hierarchy in hub namespace `hyperfleet-state-<name>` | **PKI:** HyperShift `spec.pki` + Vault/KMS/`ExternalSecret`; **CAPI:** `hyperfleet-applier` + Desire Store (`ReadDesire`/`ApplyDesire`) |

---

## 2. How This Maps to Upstream HyperFleet (ADR-0005 & ADR-0030)

### What Already Matches Upstream HyperFleet
- **Anemic-event contract:** `PATCH /api/hyperfleet/v1/clusters/{id}` bumps `generation` in PostgreSQL → `hyperfleet-sentinel` publishes `{id, kind, href, generation}` to RabbitMQ → adapter fetches full spec from `hyperfleet-api` → reports `Applied` / `Available` / `Health` conditions back to `PUT /api/hyperfleet/v1/clusters/{id}/statuses`.

### Where This PoC Diverges (and the Gaps It Reveals)
1. **Single binary + YAML DSL vs. imperative daemon (ADR-0005):**
   - Upstream `hyperfleet-adapter` (`schema_version: "2.0"`) runs stateless, non-blocking passes driven purely by YAML ConfigMaps.
   - Multi-MC live migration is inherently a **multi-stage, two-target workflow** (pause source MC → restore/wake target MC → wait for target `kube-apiserver` Ready → flip routing → retire source MC → restore & unpause CAPI).
   - **Production pattern:** Either compose multiple standard YAML adapters (`source-mc-adapter`, `target-mc-adapter`, `routing-adapter`) gated via `hyperfleet-api` status conditions, or have a standard YAML adapter spawn a **Kubernetes `Job`** (following the `openshift-hyperfleet/adapter-validation-gcp` pattern) whose container executes the migration state machine and reports completion via `status-reporter`.
2. **Desire Store + `hyperfleet-applier` vs. direct kubeconfigs (ADR-0030):**
   - Upstream adapters never hold MC kubeconfigs; they write desires to the hub Desire Store and per-MC `hyperfleet-applier` agents reconcile them locally.
   - **Gap for `OCPSTRAT-3614`:** ADR-0030 explicitly defines the Desire Store as a **rebuildable delivery channel**, not a durable vault for private keys. Externalizing PKI (`spec.pki` + KMS/Vault) is therefore a prerequisite so HyperFleet only delivers secret *references* (`ExternalSecret`), not 84 raw PKI Secrets.

---

## 3. Comparison with OADP HCP Backup & Restore

For the Kubernetes control-plane metadata and PKI objects, this adapter follows the same pause → capture → restore pattern as OADP's HyperShift plugin, with four critical differences:

| Capability | OADP HCP Backup / Restore | This HyperFleet PoC |
| :--- | :--- | :--- |
| **Pause before capture** | Pauses `HostedCluster`, `NodePool`, CAPI | Same (planned mode) |
| **PKI & CR capture** | Velero `Backup` to S3 object storage | Continuous background sync (`>120s`) + pre-migration sync to hub external state store |
| **etcd state** | Snapshots/restores etcd PVCs (**RPO > 0**, cold boot) | **Zero etcd backup/restore (`RPO = 0`)** — repoints `spec.etcd.unmanaged.endpoint` to live 3-MC quorum |
| **Live traffic cutover & source retirement** | Out of scope (manual / external) | Automated L4 VIP flip (`~5s`) + source MC CP scale-down (`0/0`) |
| **Trigger model** | Scheduled/manual Velero CRs | Single declarative `PATCH` to `hyperfleet-api` (`spec.hostedOnMC`) |

---

## 4. Exact 7-Kind CAPI Handoff Contract (Critical Finding)

The hardest Day-2 problem in live-migrating a HostedCluster is making CAPI on the target MC **adopt** the already-running worker VMs without spawning duplicate VMs or replacing healthy nodes. Testing revealed **five mandatory requirements**:

1. **Snapshot all 7 CAPI kinds in strict top-down dependency order:**
   1. `Cluster` (`cluster.cluster.x-k8s.io`)
   2. `KubevirtCluster` (`infrastructure.cluster.x-k8s.io`) — owned by `Cluster`
   3. `KubevirtMachineTemplate` (`infrastructure.cluster.x-k8s.io`) — owned by `Cluster`
   4. `MachineDeployment` (`cluster.cluster.x-k8s.io`) — owned by `Cluster`
   5. `MachineSet` (`cluster.cluster.x-k8s.io`) — owned by `MachineDeployment`
   6. `Machine` (`cluster.cluster.x-k8s.io`) — owned by `MachineSet`
   7. `KubevirtMachine` (`infrastructure.cluster.x-k8s.io`) — owned by `Machine`

   *Gotcha:* Omitting `MachineSet` or `KubevirtMachineTemplate` causes `MachineDeployment` to create a brand-new `MachineSet` on unpause and provision duplicate worker VMs.

2. **Re-link `ownerReferences[].uid` top-down on the target MC:**
   Kubernetes assigns new `metadata.uid` values when objects are created on the target MC. Simply stripping `ownerReferences` breaks CAPI's ownership tree. Each parent must be applied first, its new `uid` read back, and each child's `ownerReferences[].uid` rewritten before apply (matching `clusterctl move` semantics).

3. **Restore `--subresource=status` while paused:**
   `KubevirtMachine.status.ready=true` and `Machine.status` (`phase: Running`, `nodeRef`, `infrastructureReady: true`) must be patched via `--subresource=status` *before* unpausing, otherwise CAPK treats the worker VM as unprovisioned.

4. **Clear *both* pause mechanisms and remove stale `MachineSet`s:**
   - Pause annotations (`cluster.x-k8s.io/paused`) must be removed from all CAPI objects.
   - **`Cluster.spec.paused` and `MachineDeployment.spec.paused` must also be explicitly set to `false`** (not just the annotation — `Cluster.spec.paused: true` silently blocks all CAPI reconciliation even after annotations are removed).
   - **`NodePool.spec.pausedUntil` must be cleared** (`null`).
   - Any leftover empty `MachineSet` on the target MC not in the snapshot must have its finalizer cleared and be deleted so `MachineDeployment` reconciles only the adopted `MachineSet`.

5. **Wake `cluster-api` & `capi-provider` and clear stale leader leases:**
   When returning to an MC whose CP deployments were previously scaled to `0/0`, `cluster-api` and `capi-provider` must be scaled back to `1`, and deleting stale `controller-leader-election-capi` / `controller-leader-election-capk` leases avoids waiting up to ~2 minutes for old leases to expire.

---

## 5. Operational Findings from Live Lab Testing

These real-world failure modes surfaced during testing and directly inform production hardening:

1. **Paused `NodePool` breaks new-worker Ignition & CSR auto-approval:**
   When a worker VM (`48tk9`) failed first-boot Ignition while `NodePool` was paused on the active MC, HyperShift never generated `token-<nodepool>-<hash>` (`ignition-server` returned `HTTP 511 Token not found` indefinitely), and `cluster-machine-approver` could not auto-approve CSRs without matching `Machine` objects. Restoring & unpausing CAPI/NodePool eliminates this class of silent failure.
2. **Leader-election sensitivity on resource-constrained / nested SNO MCs:**
   Running 185 pods on a single nested SNO VM with a fragmented (59% unused) and degraded (2/3) etcd caused 6.7s Raft write stalls, tripping `kube-controller-manager`'s 6s lease-renewal timeout (`CrashLoopBackOff`) and blocking `ovnkube-controller` client CSR issuance. Restoring 3/3 etcd, compacting/defragmenting (`57 MB -> 23 MB`), and balancing VMs across physical hosts dropped guest API write latency from `6.7s` stalls to **`0.53s`**.
3. **Unclean MC power-off leaves bare etcd pods with stale sandboxes:**
   After hard-powering off `mc4` during Use Case 3 (unplanned failover), restarting the VM left its bare `pod/etcd-m3` stuck in `ContainerCreating` with no Pod IP (`svc/etcd-external` refused connections on `:32579/:32580`). Running etcd members under a `StatefulSet` (or Deployment with `Recreate`) instead of bare Pods avoids this in production.
4. **Never overwrite a good CAPI snapshot from an empty MC:**
   The adapter guards `cache_state_to_hyperfleet()` so it never clobbers `capi.json` in the external state store if the source MC currently has `0` `Machine` objects.
