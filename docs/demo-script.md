# Live Demo Script (10–12 Min): Multi-Cluster HCP with HyperFleet + OpenShift Virtualization

**Audience:** OpenShift administrators & platform engineers  
**Paired Presentation:** [`docs/slides.md`](slides.md)  
**Single Unified Demo Cluster:** `hcp-live-mig`

### Environment Overview
- **OpenShift Virtualization & Fleet Hub (`hub`):**
  - **HyperFleet (`hyperfleet-system`):** `hyperfleet-api`, PostgreSQL (SQL intent store), `hyperfleet-sentinel-clusters`, RabbitMQ, `hyperfleet-migration-adapter` ([`adapter/adapter.py`](../adapter/adapter.py)), and external PKI/CAPI state namespace `hyperfleet-state-hcp-live-mig`.
  - **MetalLB VIP + HAProxy (`hcp-live-mig-infra`):** Stable LoadBalancer VIP (`$FRONTDOOR_VIP`, e.g. `10.0.0.10`) hosted on the hub (outside all Management Clusters) proxying the 4 Hosted Control Plane endpoints (`APIServer`, `OAuthServer`, `Konnectivity`, `Ignition`) for a **~5s traffic cutover**.
  - **External OpenShift Virtualization Data Plane (`hcp-live-mig-infra`):** Namespace where the worker VMs for `NodePool/hcp-live-mig-workers` run (`demo-app/hcp-demo-web`).
- **4-Management Cluster OpenShift Fleet (`mc1`–`mc4`, SNO):**
  - **`mc3`** (`10.0.0.13`) — Active `HostedCluster/hcp-live-mig` + `etcd Member 2 (m2)`
  - **`mc4`** (`10.0.0.14`) — Planned migration target (`mc3 → mc4`, then killed in Use Case 3) + `etcd Member 3 (m3)`
  - **`mc2`** (`10.0.0.12`) — `etcd Member 1 (m1 · Leader)` (killed in Use Case 1)
  - **`mc1`** (`10.0.0.11`) — Clean spare MC (etcd repair target in Use Case 1)

> **Lab Note — Standalone HyperShift on SNO (Not Supported in Production):**
> Production HCP requires **multicluster engine (MCE)** and a **≥3-node Management Cluster** (SNO is unsupported, and the downstream `hcp` CLI intentionally omits `install`). In this lab:
> - **1. Operator install (per SNO, platform-agnostic):** Upstream `hypershift install` (`make hypershift` from `openshift/hypershift`), then scaled to `replicas: 1` for SNO (`--private-platform=None` is only for AWS/Azure/GCP private endpoints, not the cluster platform):
>   ```bash
>   hypershift install \
>     --hypershift-image=<mce-operator-image> \
>     --platform-monitoring=None \
>     --private-platform=None \
>     --enable-validating-webhook=true \
>     --enable-dedicated-request-serving-isolation=true
>   oc -n hypershift scale deploy/operator --replicas=1
>   ```
> - **2. HostedCluster creation (selects KubeVirt):** Applied directly as `HostedCluster` / `NodePool` YAML (`oc apply`) rather than via `hcp`/`hypershift create`, so it can specify external KubeVirt, `Unmanaged` etcd, `SingleReplica`, and fixed front-door `NodePort`s *(equivalent CLI: `hcp create cluster kubevirt`)*:
>   ```yaml
>   spec:
>     controllerAvailabilityPolicy: SingleReplica
>     platform:
>       type: KubeVirt
>       kubevirt:
>         credentials:
>           infraKubeConfigSecret: { name: hub-infra-kubeconfig, key: kubeconfig }
>           infraNamespace: hcp-live-mig-infra
>     etcd:
>       managementType: Unmanaged
>   ```

---

## 0. Pre-Demo Setup & Verification Checklist (2–3 min before the session)

### Cluster Context Aliases (`~/.zshrc`)
This script uses short `use-*` shell aliases to switch `KUBECONFIG` cleanly between the hub, the 4 Management Clusters, and the hosted cluster (`hcp-live-mig`):

```zsh
function set_kubeconfig() {
  local config_path="$1"
  local display_name="${2:-${1:t}}"
  export KUBECONFIG="$config_path"
  setopt PROMPT_SUBST
  PROMPT="%n@%m %B%F{cyan}[$display_name]%f%b:%F{grey}%~%f\$ "
  print -r -- "Switched to: $display_name"
}

alias use-management='set_kubeconfig "<path-to>/hub.kubeconfig" "management"'
alias use-hcp-live-mig='set_kubeconfig "<path-to>/hcp-live-mig.kubeconfig" "hcp-live-mig"'
alias use-mc1='set_kubeconfig "<path-to>/mc1.kubeconfig" "mc1"'
alias use-mc2='set_kubeconfig "<path-to>/mc2.kubeconfig" "mc2"'
alias use-mc3='set_kubeconfig "<path-to>/mc3.kubeconfig" "mc3"'
alias use-mc4='set_kubeconfig "<path-to>/mc4.kubeconfig" "mc4"'
```

### Shell Helpers & Variables

1. **Switch to the hub & load HyperFleet variables + `etcd_cmd` helper** (paste in **Bottom pane**):
```bash
setopt interactive_comments
use-management
export HUB_KUBECONFIG="$KUBECONFIG"
export FLEET_NS="etcd-fleet"
export HYPERFLEET_URL="https://<your-hyperfleet-api-host>"
export MC1_IP="10.0.0.11" MC2_IP="10.0.0.12" MC3_IP="10.0.0.13" MC4_IP="10.0.0.14"

export CLUSTER_ID=$(curl -skG "$HYPERFLEET_URL/api/hyperfleet/v1/clusters" \
  --data-urlencode "search=name='hcp-live-mig'" | jq -r '.items[0].id')
echo "HyperFleet CLUSTER_ID=$CLUSTER_ID"

etcd_cmd() {
  oc --kubeconfig="$HUB_KUBECONFIG" \
    -n hcp-live-mig-infra exec demo-etcdctl-mig -- etcdctl \
    --dial-timeout=10s --command-timeout=15s \
    --cacert=/etc/etcd/tls/ca.crt --cert=/etc/etcd/tls/client.crt --key=/etc/etcd/tls/client.key "$@"
}
```

2. **Load fast parallel `etcd_status` helper** (~3–4s even with dead MCs; 5-column table + quorum summary, paste in **Bottom pane**):
```bash
etcd_status() {
  local out=$(oc --kubeconfig="$HUB_KUBECONFIG" \
    -n hcp-live-mig-infra exec demo-etcdctl-mig -- sh -c "
F='--cacert=/etc/etcd/tls/ca.crt --cert=/etc/etcd/tls/client.crt --key=/etc/etcd/tls/client.key --dial-timeout=1s --command-timeout=2s'
for pair in mc1:${MC1_IP} mc2:${MC2_IP} mc3:${MC3_IP} mc4:${MC4_IP}; do
  n=\${pair%%:*}; ip=\${pair#*:}
  (etcdctl \$F --endpoints=https://\${ip}:32579 endpoint status -w json 2>/dev/null > /tmp/s_\$n) &
done
(etcdctl \$F --endpoints=https://${MC3_IP}:32579,https://${MC4_IP}:32579,https://${MC1_IP}:32579,https://${MC2_IP}:32579 member list -w json 2>/dev/null > /tmp/m) &
wait
for n in mc1 mc2 mc3 mc4; do echo ===S_\$n===; cat /tmp/s_\$n 2>/dev/null; done
echo ===M===; cat /tmp/m 2>/dev/null
")
  python3 -c 'import json,os,re,sys
IPS={"mc1":os.environ["MC1_IP"],"mc2":os.environ["MC2_IP"],"mc3":os.environ["MC3_IP"],"mc4":os.environ["MC4_IP"]}
raw=sys.argv[1]; g={}
for n in ("mc1","mc2","mc3","mc4"):
 m=re.search(rf"===S_{n}===\n(.*?)\n===",raw,re.S)
 arr=json.loads(m.group(1)) if m and m.group(1).strip() else None
 if arr: g[n]=arr[0]["Status"]
mm=re.search(r"===M===\n(.*)",raw,re.S)
md=json.loads(mm.group(1)) if mm and mm.group(1).strip() else None
vt=sum(1 for x in (md or {}).get("members",[]) if not x.get("isLearner"))
uv,ld=0,"none"; print("{:<6} {:<22} {:<7} {:<10} DB SIZE".format("MC","ENDPOINT","STATE","ROLE"))
for n in ("mc1","mc2","mc3","mc4"):
 h=f"{IPS[n]}:32579"; st=g.get(n)
 if st:
  il=bool(st.get("leader")) and st["header"]["member_id"]==st["leader"]
  r="LEADER" if il else ("follower" if st.get("leader") else "no-leader")
  if il: ld=n
  uv+=1; print("{:<6} {:<22} {:<7} {:<10} {} MB".format(n,h,"UP",r,st.get("dbSize",0)//1048576))
 else: print("{:<6} {:<22} {:<7} {:<10} -".format(n,h,"DOWN","-"))
print("---\nQuorum: {} ({}/{} voting members UP, leader: {})".format("HEALTHY" if vt and uv>vt//2 and ld!="none" else "LOST",uv,vt or "?",ld))' "$out"
}
```

### Verify All 4 Prerequisites Before Starting

1. **HyperFleet API & external PKI/CAPI state on the hub:**
   ```bash
   use-management
   curl -skG "$HYPERFLEET_URL/api/hyperfleet/v1/clusters" \
     --data-urlencode "search=name='hcp-live-mig'" | jq '.items[] | {id, kind, name, generation, spec: {hostedOnMC: .spec.hostedOnMC, frontdoorVIP: .spec.frontdoorVIP}}'
   curl -sk "$HYPERFLEET_URL/api/hyperfleet/v1/clusters/$CLUSTER_ID/statuses" | jq '.items[] | {adapter, observed_generation, data}'
   oc -n hyperfleet-state-hcp-live-mig get secrets | wc -l
   ```
2. **`hcp-live-mig` Hosted Control Plane running on `mc3`:**
   ```bash
   use-mc3
   oc -n clusters get hostedcluster hcp-live-mig
   oc -n clusters-hcp-live-mig get deploy kube-apiserver control-plane-operator
   ```
3. **MetalLB VIP + External OpenShift Virtualization workers (`hcp-live-mig-infra`) & live app:**
   ```bash
   use-management
   oc -n hcp-live-mig-infra get svc hcp-frontdoor-vip
   oc -n hcp-live-mig-infra get vmi -o wide

   use-hcp-live-mig
   oc get nodes -o wide
   oc -n demo-app get deploy,pods -o wide
   # Reset if re-running: scale app back to 1 and clear proof ConfigMaps
   oc -n demo-app scale deploy/hcp-demo-web --replicas=1
   oc -n demo-app delete cm pre-kill-proof post-kill-proof mc4-proof usecase3-failover-proof --ignore-not-found
   ```
4. **3/3 etcd quorum healthy across `mc2`, `mc3`, `mc4` with `mc1` ready as spare MC:**
   ```bash
   use-management
   oc -n "$FLEET_NS" get vm,vmi
   etcd_status
   ```
   > **Resetting after a previous run (if `mc2` or `mc4` are `Stopped`):**
   >
   > **Step A — Start stopped MC VMs and wait until both finish booting (~3–5 min):**
   > ```bash
   > use-management
   > virtctl -n "$FLEET_NS" start mc4
   > virtctl -n "$FLEET_NS" start mc2
   > # Wait until mc4 is UP in etcd_status AND mc2 API responds:
   > etcd_status
   > use-mc2 && oc get nodes
   > ```
   >
   > **Step B — Retire `mc4`'s stale HCP copy, retire spare `mc1` (`m0`), and re-add `mc2` (`m1`):**
   > ```bash
   > use-mc4
   > oc -n clusters patch hc hcp-live-mig --type=merge -p '{"spec":{"pausedUntil":"true"}}'
   > oc -n clusters-hcp-live-mig scale deploy --all --replicas=0
   > M0_ID=$(etcd_cmd --endpoints="https://${MC3_IP}:32579" member list -w simple | awk -F', ' '/, m0,/{print $1}')
   > [ -n "$M0_ID" ] && etcd_cmd --endpoints="https://${MC3_IP}:32579,https://${MC4_IP}:32579" member remove "$M0_ID"
   > use-mc1 && oc -n etcd-live-mig scale deploy/etcd-m0 --replicas=0
   > sleep 5
   > etcd_cmd --endpoints="https://${MC3_IP}:32579,https://${MC4_IP}:32579" member add m1 --peer-urls="https://${MC2_IP}:32580"
   > use-mc2
   > oc -n etcd-live-mig delete pod -l member=m1 --wait=true
   > oc -n etcd-live-mig wait --for=condition=Ready pod -l member=m1 --timeout=90s
   > ```
   >
   > **Step C — Move etcd leader back to `mc2` (`m1`) and verify 3/3 quorum:**
   > ```bash
   > M1_ID=$(etcd_cmd --endpoints="https://${MC3_IP}:32579" member list -w simple | awk -F', ' '/, m1,/{print $1}')
   > LEADER_EP=$(etcd_cmd --endpoints="https://${MC2_IP}:32579,https://${MC3_IP}:32579,https://${MC4_IP}:32579" endpoint status -w json | python3 -c 'import json,sys; print(next(e["Endpoint"] for e in json.load(sys.stdin) if e["Status"]["header"]["member_id"]==e["Status"]["leader"]))')
   > [ "$LEADER_EP" != "https://${MC2_IP}:32579" ] && etcd_cmd --endpoints="$LEADER_EP" move-leader "$M1_ID"
   > etcd_status
   > ```
5. **Terminal layout:** Split horizontally into 2 stacked panes:
   - **Top pane (Hosted Cluster / Data Plane):** `use-hcp-live-mig` (`oc get nodes`, `oc -n demo-app get pods -o wide`, ConfigMap writes)
   - **Bottom pane (Fleet, HyperFleet & etcd):** `use-management` + shell helpers (`etcd_status`, `hyperfleet-api` `curl`/`PATCH`, `virtctl`, adapter logs)

---

## 1. Timed 10–12 Minute Script

### Overview
This walkthrough runs three live use cases consecutively on a single Hosted Cluster (`hcp-live-mig`):
1. Kill an etcd-only Management Cluster holding the etcd leader to prove Cluster state **RPO = 0** and live repair.
2. Live-migrate the Hosted Control Plane (`mc3 → mc4`) for planned maintenance with a `~5s` traffic cutover.
3. Worst-case disaster: kill `mc4` while it hosts both the active HCP and an etcd member, and recover it automatically on `mc3` from HyperFleet's external state.

---

### Use Case 1 — Kill Etcd-Only MC (`mc2`, Leader) & Repair on Spare (`mc1`) (4 min)

#### 1A. Baseline (3/3 etcd + healthy cluster)

**Bottom pane (`management`):**
```bash
curl -skG "$HYPERFLEET_URL/api/hyperfleet/v1/clusters" \
  --data-urlencode "search=name='hcp-live-mig'" | jq '.items[] | {id, name, generation, hostedOnMC: .spec.hostedOnMC}'
etcd_status
```

**Top pane (`hcp-live-mig`):**
```bash
oc get nodes -o wide
oc -n demo-app get pods -o wide
time oc -n demo-app create cm pre-kill-proof --from-literal=state=baseline-mc3
```

#### 1B. Kill `mc2` (etcd Leader) live

**Bottom pane (`management`):**
```bash
virtctl -n "$FLEET_NS" stop mc2 --force --grace-period=0
oc -n "$FLEET_NS" get vmi -w   # Ctrl+C once mc2 disappears (~20-36s)
```

#### 1C. Prove Cluster state RPO = 0, live writes & scaling while `mc2` is dead

**Bottom pane (`management`):**
```bash
etcd_status
```

**Top pane (`hcp-live-mig`):**
```bash
time oc -n demo-app create cm post-kill-proof --from-literal=state=written-while-mc2-dead
oc -n demo-app scale deploy/hcp-demo-web --replicas=2
oc -n demo-app get pods -o wide -w   # Ctrl+C once 2/2 Running (0 restarts)
```

> **Key takeaway:** Workloads keeping `0` restarts is expected — the problem solved here is **Hosted Cluster state RPO = 0**. With etcd snapshot backup/restore you lose objects created since the last snapshot; here not a single object is lost, and live writes and scaling continue while `mc2` is dead.

#### 1D. Repair etcd onto spare MC `mc1` (zero snapshot/restore)

**Bottom pane (`management` → `mc1` → `management`):**
```bash
M1_ID=$(etcd_cmd --endpoints="https://${MC3_IP}:32579" member list -w simple | awk -F', ' '/, m1,/{print $1}')
etcd_cmd --endpoints="https://${MC3_IP}:32579,https://${MC4_IP}:32579" member remove "$M1_ID"
etcd_cmd --endpoints="https://${MC3_IP}:32579,https://${MC4_IP}:32579" \
  member add m0 --peer-urls="https://${MC1_IP}:32580"

use-mc1
oc -n etcd-live-mig scale deploy/etcd-m0 --replicas=1
oc -n etcd-live-mig rollout status deploy/etcd-m0 --timeout=90s

etcd_status
use-management
```

**Top pane (`hcp-live-mig`):**
```bash
oc -n demo-app get cm pre-kill-proof post-kill-proof
```

---

### Use Case 2 — Planned Live HCP Migration (`mc3 → mc4`, Maintenance) (2 min)

#### 2A. Trigger planned live migration (`mc3 → mc4`)

**Bottom pane (`management`):**
```bash
curl -sk "$HYPERFLEET_URL/api/hyperfleet/v1/clusters/$CLUSTER_ID" | jq '.spec'

NEW_SPEC=$(curl -sk "$HYPERFLEET_URL/api/hyperfleet/v1/clusters/$CLUSTER_ID" | jq '.spec | .hostedOnMC = "mc4"')
curl -sk -X PATCH "$HYPERFLEET_URL/api/hyperfleet/v1/clusters/$CLUSTER_ID" \
  -H "Content-Type: application/json" -d "{\"spec\": ${NEW_SPEC}}" | jq '{id, name, generation, hostedOnMC: .spec.hostedOnMC}'

oc -n hyperfleet-system logs -f deploy/hyperfleet-migration-adapter   # Ctrl+C once PLANNED LIVE MIGRATION COMPLETE

use-mc4 && oc -n clusters-hcp-live-mig get deploy kube-apiserver control-plane-operator
use-mc3 && oc -n clusters-hcp-live-mig get deploy kube-apiserver control-plane-operator
use-management
```

#### 2B. Verify `mc4` active, 0 restarts, CAPI adoption & Cluster state RPO = 0

**Top pane (`hcp-live-mig`):**
```bash
oc -n demo-app get pods -o wide
oc -n demo-app create cm mc4-proof --from-literal=active-mc=mc4
oc -n demo-app get cm pre-kill-proof post-kill-proof mc4-proof
```

> **Measured live:** L4 VIP traffic cutover **`3.0–4.7s`** (≤5s), full planned migration **`~28–35s`**, `40` CP deployments on `mc3` scaled to `0/0`, `hcp-demo-web` **`2/2 Running` (`0 restarts`)**, exact same kubeconfig.

---

### Use Case 3 — Worst-Case Disaster: Kill Active HCP MC (`mc4`) & Failover (`mc4 DEAD → mc3`) (2.5 min)

#### 3A. Kill active HCP Management Cluster (`mc4`) live

**Bottom pane (`management`):**
```bash
virtctl -n "$FLEET_NS" stop mc4 --force --grace-period=0
oc -n "$FLEET_NS" get vmi -w   # Ctrl+C once mc4 disappears (~16-28s)
etcd_status
```

**Top pane (`hcp-live-mig`):**
```bash
# Confirm HCP API is offline while mc4 is dead (expected timeout/EOF)
oc --request-timeout=5s get nodes
```

#### 3B. Trigger unplanned disaster failover (`mc4 DEAD → mc3`)

**Bottom pane (`management`):**
```bash
NEW_SPEC=$(curl -sk "$HYPERFLEET_URL/api/hyperfleet/v1/clusters/$CLUSTER_ID" | jq '.spec | .hostedOnMC = "mc3"')
curl -sk -X PATCH "$HYPERFLEET_URL/api/hyperfleet/v1/clusters/$CLUSTER_ID" \
  -H "Content-Type: application/json" -d "{\"spec\": ${NEW_SPEC}}" | jq '{id, name, generation, hostedOnMC: .spec.hostedOnMC}'

oc -n hyperfleet-system logs -f deploy/hyperfleet-migration-adapter   # Ctrl+C once UNPLANNED DISASTER FAILOVER COMPLETE

curl -sk "$HYPERFLEET_URL/api/hyperfleet/v1/clusters/$CLUSTER_ID/statuses" | jq '.items[] | {adapter, observed_generation, data}'
```

#### 3C. Verify full recovery, 0 restarts & Cluster state RPO = 0

**Top pane (`hcp-live-mig`):**
```bash
oc get nodes -o wide
oc -n demo-app get pods -o wide
oc -n demo-app create cm usecase3-failover-proof --from-literal=recovered-on=mc3
oc -n demo-app get cm pre-kill-proof post-kill-proof mc4-proof usecase3-failover-proof
```

#### 3D. (Optional) Restore 3/3 etcd quorum after `mc4` loss

**Bottom pane (`management`):**
```bash
virtctl -n "$FLEET_NS" start mc4
# Once mc4 boots (~3-5 min), retire its stale HCP copy and verify 3/3 etcd quorum:
use-mc4
oc -n clusters patch hc hcp-live-mig --type=merge -p '{"spec":{"pausedUntil":"true"}}'
oc -n clusters-hcp-live-mig scale deploy --all --replicas=0
etcd_status
use-management
```

> **Measured live:** `mc4` VMI terminated in `16–28s`; full unplanned failover (`mc4 DEAD → mc3`) completed in **`14–54s`** (with **`2.7–4.2s`** L4 VIP traffic cutover); **`hcp-demo-web` `2/2 Running` with `0 restarts` across all use cases**; all 4 proof ConfigMaps intact (**`RPO = 0`**).

---

### Wrap-Up — Observed Engineering Findings & Limitations

| Area | Observed Behavior | Status / Reference | Path Forward |
| :--- | :--- | :--- | :--- |
| **Unmanaged etcd CA bug** | CPO ignores `etcd-client-ca.crt` and mounts its own CA, breaking mTLS to external etcd. | Fixed on `main` ([`c3160aab37`](https://github.com/openshift/hypershift/commit/c3160aab3774d2996c4bd31c067779446348a77d)) | Included in `main`/5.x; lab signs with `etcd-signer` on 4.22 |
| **Single etcd endpoint** | `UnmanagedEtcdSpec` takes 1 immutable URL; if that MC dies, `kube-apiserver` fails despite 2/3 quorum. | [PR #10256](https://github.com/openshift/hypershift/pull/10256) (Managed only); [PR #8705](https://github.com/openshift/hypershift/pull/8705) (Shards only) | Add `Unmanaged` `Endpoints []string` (`OCPSTRAT-4056`) |
| **OVN NodePort SNAT** | Default NodePort SNATs peer IPs to `100.64.0.2`, breaking etcd peer mTLS SAN verification. | Solved with `externalTrafficPolicy: Local` | Verified clean across all 4 MCs |
| **Full CP re-home & CAPI adoption** | Moving stateless CP pods across MCs must preserve PKI and adopt live workers without recreating VMs. | Proved live in this PoC ([`adapter/adapter.py`](../adapter/adapter.py)) | Productize via `hyperfleet-applier` CAPI handoff (`OCPSTRAT-3614`) + external PKI/KMS (`spec.pki`) |
