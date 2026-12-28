# HyperFleet HostedCluster Live-Migration & Disaster-Failover PoC

Proof of concept demonstrating **Day-2 multi-Management-Cluster portability and Management-Cluster-loss resilience** for OpenShift Hosted Control Planes (HCP), orchestrated by **HyperFleet** (`hyperfleet-api`, PostgreSQL, `hyperfleet-sentinel`, RabbitMQ CloudEvents) and validated against **`OCPSTRAT-3614`**.

> **Scope note:** Existing PoCs in `openshift-hyperfleet` (`provision-engine-poc`, `kubevirt-poc`) validate **Day-1 single-MC provisioning**. This PoC specifically validates **Day-2 multi-MC live migration**, **unplanned dead-MC disaster failover**, **RPO = 0 external etcd**, and **full 7-kind CAPI worker adoption** with zero data-plane restarts. See [`DESIGN.md`](DESIGN.md) for the full architectural findings and how this maps onto upstream `hyperfleet-adapter` (ADR-0005) and Desire Store / `hyperfleet-applier` (ADR-0030).

---

## What This Proves

1. **Zero-downtime planned live migration (`~5s` front-door cutover, `0` workload restarts):** Changing a single field in `hyperfleet-api` (`spec.hostedOnMC: mc3 -> mc4`) orchestrates pausing the source MC, syncing PKI/HC/NP/CAPI state, waking the target control plane against the live 3-MC etcd quorum, flipping the L4 TCP-passthrough front door, retiring the source MC, and unpausing CAPI on the target MC.
2. **Unplanned dead-MC disaster failover (`~54s` total recovery, `RPO = 0`):** Powering off the Management Cluster hosting **both** the active Hosted Control Plane and an etcd member still allows full recovery onto a surviving MC from HyperFleet's external state store with zero calls to the dead MC, zero workload restarts, and zero data loss (`RPO = 0`).
3. **Zero etcd data migration:** Decoupling `Unmanaged` etcd across 3 Management Clusters (`externalTrafficPolicy: Local`) eliminates etcd stretching and snapshot/restore completely — the target MC simply attaches to its local member of the existing live Raft quorum.
4. **Full CAPI hierarchy adoption (no duplicate or replaced workers):** Restoring all 7 CAPI resource kinds top-down while paused — re-linking `ownerReferences[].uid`, restoring `--subresource=status`, clearing `Cluster.spec.paused`, and waking `cluster-api`/`capi-provider` — allows the target MC's `NodePool` to adopt the existing running worker VMs cleanly (`2/2 Ready`, `0` extra VMs).

---

## Architecture

![Multi-Cluster HCP + HyperFleet Architecture](docs/images/architecture-diagram.svg)

## Live Mission Control Dashboard

The `demo-app` running inside the Hosted Cluster serves a live zero-dependency dashboard ([`dashboard/dashboard_app.py`](dashboard/dashboard_app.py)) displaying HyperFleet Intent vs. Observed state, the external Unmanaged etcd quorum, all 4 SNO Management Clusters, RPO = 0 proof ConfigMaps, and live data-plane pods — staying online right through planned migrations and unplanned MC kills:

![Live Mission Control Dashboard during unplanned disaster failover](docs/images/dashboard-live-mission-control.jpg)

> Presentation deck: **[`docs/slides.md`](docs/slides.md)** · Step-by-step live demo runbook: **[`docs/demo-script.md`](docs/demo-script.md)**.

```mermaid
flowchart TD
    User["Admin / OME / MCE"] -->|"PATCH /api/hyperfleet/v1/clusters/{id}\nspec.hostedOnMC = mc4"| API["HyperFleet API + PostgreSQL\n(outside all Management Clusters)"]
    API -->|"generation++"| Sentinel["hyperfleet-sentinel"]
    Sentinel -->|"Anemic CloudEvent\n{id, kind, generation}"| Broker["RabbitMQ Broker"]
    Broker --> Adapter["hyperfleet-migration-adapter\n(PoC)"]
    Adapter -->|"GET spec / PUT status"| API
    Adapter <-->|"External state cache\n(PKI Secrets + HC/NP + 7 CAPI kinds)"| State["Hub External State Store\n(hyperfleet-state-<cluster>)"]
    Adapter -->|"L4 backend flip (~5s)"| VIP["L4 TCP-Passthrough Front Door\n(HAProxy + LoadBalancer VIP)\nAPIServer / OAuth / Konnectivity / Ignition"]

    VIP -->|"Active MC"| MC3["Management Cluster 3\nHostedControlPlane + etcd m2"]
    VIP -.->|"Target MC"| MC4["Management Cluster 4\nHostedControlPlane + etcd m3"]

    MC3 <-->|"3-MC Raft Quorum\n(RPO = 0)"| Etcd1["Management Cluster 1\netcd m0"]
    MC4 <-->|"3-MC Raft Quorum\n(RPO = 0)"| Etcd1
    MC3 <--> MC4

    Workers["External KubeVirt Workers\n(Data Plane + demo-app)"] -->|"Stable VIP\n(0 restarts, same kubeconfig)"| VIP
```

---

## Measured Live Lab Results

Tested on a 4-Management-Cluster OpenShift SNO fleet (`sno1`–`sno4`, OCP `4.22.22`, LVMS, `externalTrafficPolicy: Local`) with an external KubeVirt data plane (`2` RHCOS worker VMs running `demo-app/hcp-demo-web`) behind a MetalLB + HAProxy L4 TCP-passthrough VIP:

| Scenario | Trigger | Measured Result | Data Plane (`demo-app`) | RPO |
| :--- | :--- | :--- | :--- | :--- |
| **Use Case 1: Kill etcd-leader MC + Live Repair** | Hard power-off Raft leader MC, write live ConfigMap & scale `1 -> 2` on 2/3 quorum, repair onto spare MC | First write after leader kill: **`~12s`** (absorbs Raft re-election); steady-state write: **`0.5s–2.5s`**; full spare-MC repair (`member remove` + `member add` + PVC + Raft sync): **`63s`** | **`0` restarts**, scaled `1 -> 2` live while MC was dead | **`0`** |
| **Use Case 2: Planned Live HCP Migration** | Single `PATCH` to `hyperfleet-api` (`spec.hostedOnMC: mc3 -> mc4`) | Front-door VIP cutover: **`4.7s`** (`~5s`); source MC retired (`40` CP deployments scaled to `0/0`); `hyperfleet-api` recorded `LiveMigrated`, `Available=True` | **`0` restarts**, exact same kubeconfig before & after | **`0`** |
| **Use Case 3: Worst-Case Disaster Failover** | Hard power-off active HCP MC (hosting **both** active HCP and etcd `m3`), then single `PATCH` (`mc4 DEAD -> mc3`) | VM terminated in `28s`; full unplanned recovery from external state: **`54.4s`** total (including **`4.2s`** VIP cutover), zero calls to dead MC; `hyperfleet-api` recorded `FailoverComplete` | **`0` restarts across all use cases**; all proof ConfigMaps intact | **`0`** |
| **Use Case 4: Full 7-Kind CAPI Restoration & Adoption** | Migrate with v2 adapter (`restore_capi_state` + `unpause_target_capi`) | `NodePool` unpaused (`2/2` Current Nodes); `MachineDeployment`, `MachineSet`, `2x Machine`, `2x KubevirtMachine` all **`Running`/`Ready`** | **Exactly `2` worker VMs** (`0` duplicates, `0` replacements) | **`0`** |

---

## Repository Layout

```text
.
├── README.md                                 # Overview, architecture, and measured results
├── DESIGN.md                                 # Deep-dive findings, OADP comparison, and HyperFleet GA path
├── LICENSE                                   # Apache-2.0
├── docs/
│   ├── slides.md                             # Presentation deck (Marp / GitHub Markdown)
│   ├── demo-script.md                        # Step-by-step live demo runbook (Use Cases 1–3)
│   └── images/
│       └── architecture-diagram.svg          # Multi-Cluster HCP + HyperFleet architecture diagram
├── adapter/
│   ├── adapter.py                            # Parameterized HyperFleet live-migration & failover adapter
│   ├── Dockerfile                            # Container image (UBI9 Python 3.11 + oc CLI)
│   └── requirements.txt                      # Python dependencies (pika)
└── manifests/
    ├── adapter-deployment.yaml               # Hub Deployment manifest for hyperfleet-migration-adapter
    ├── frontdoor-haproxy.yaml                # L4 TCP-passthrough HAProxy + LoadBalancer VIP
    └── hyperfleet-cluster-example.json       # Example HyperFleet API Cluster resource payload
```

---

## Quickstart

### Prerequisites
- A hub/infra cluster running **HyperFleet** (`hyperfleet-api`, PostgreSQL, `hyperfleet-sentinel`, RabbitMQ) and an L4 LoadBalancer (e.g., MetalLB or cloud NLB).
- Two or more OpenShift Management Clusters with the HyperShift Operator installed and a shared 3-MC `Unmanaged` etcd quorum.
- A Kubernetes Secret `hyperfleet-mc-kubeconfigs` in `hyperfleet-system` containing `<mc>.kubeconfig` for each MC plus `<INFRA_CLUSTER_NAME>.kubeconfig` for the hub/infra cluster.

### 1. Deploy the L4 Front Door and Adapter

```bash
# 1. Deploy the L4 TCP-passthrough front door (edit backend IP in manifests/frontdoor-haproxy.yaml)
oc apply -f manifests/frontdoor-haproxy.yaml

# 2. Load the adapter script into a ConfigMap
oc -n hyperfleet-system create configmap hyperfleet-migration-adapter-code \
  --from-file=adapter.py=adapter/adapter.py \
  --dry-run=client -o yaml | oc apply -f -

# 3. Deploy the adapter (edit MC_ENDPOINTS_JSON, TARGET_MCS, DEFAULT_FRONTDOOR_VIP first)
oc apply -f manifests/adapter-deployment.yaml
```

### 2. Trigger a Planned Migration or Disaster Failover

Both planned live migration and unplanned disaster failover use the **exact same single `PATCH`** to `hyperfleet-api` — the adapter automatically detects whether the current MC is alive or dead:

```bash
export HYPERFLEET_URL="https://<your-hyperfleet-api>"
export CLUSTER_ID="<hyperfleet-cluster-uuid>"

NEW_SPEC=$(curl -sk "$HYPERFLEET_URL/api/hyperfleet/v1/clusters/$CLUSTER_ID" \
  | jq '.spec | .hostedOnMC = "mc4"')

curl -sk -X PATCH "$HYPERFLEET_URL/api/hyperfleet/v1/clusters/$CLUSTER_ID" \
  -H "Content-Type: application/json" \
  -d "{\"spec\": ${NEW_SPEC}}"
```

Watch the adapter execute the migration and report status back to `hyperfleet-api`:

```bash
oc -n hyperfleet-system logs -f deploy/hyperfleet-migration-adapter
curl -sk "$HYPERFLEET_URL/api/hyperfleet/v1/clusters/$CLUSTER_ID/statuses" | jq '.items[] | {adapter, observed_generation, data}'
```

---

## Key Limitations (PoC vs. Production)

This PoC intentionally uses shortcuts to validate the end-to-end mechanics quickly. See [`DESIGN.md`](DESIGN.md) for the full production blueprint:

1. **Custom Python daemon with direct MC kubeconfigs** — Production HyperFleet uses the config-driven `hyperfleet-adapter` binary (ADR-0005) and `hyperfleet-applier` + Desire Store (ADR-0030) with zero MC kubeconfigs on the hub.
2. **Out-of-band PKI Secret mirroring** — Production should externalize PKI via HyperShift `spec.pki` + KMS/Vault (`ExternalSecret`) so HyperFleet stores only metadata/references, never plaintext private keys.
3. **Lab HAProxy front door** — Production replaces the single HAProxy pod with cloud NLB / VPC Endpoint or on-prem Gateway API / ExternalDNS + BGP/MetalLB.
