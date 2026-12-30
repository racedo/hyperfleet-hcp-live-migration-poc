#!/usr/bin/env python3
"""
HyperFleet HostedCluster Live-Migration & Disaster-Failover Adapter (PoC)
=========================================================================
Event-driven PoC adapter implementing the HyperFleet API/Sentinel/CloudEvents
contract to orchestrate zero-downtime planned live migration and unplanned
disaster failover of an OpenShift Hosted Control Plane (HCP) across Management
Clusters backed by a decoupled 3-MC Unmanaged etcd quorum.

Configuration (environment variables):
  HYPERFLEET_API_URL        HyperFleet REST API base URL (default: http://hyperfleet-api.hyperfleet-system.svc:8000)
  BROKER_RABBITMQ_URL       AMQP URL for the HyperFleet RabbitMQ broker (required)
  BROKER_EXCHANGE           RabbitMQ topic exchange (default: hyperfleet-system-clusters)
  BROKER_QUEUE              Durable queue name for this adapter (default: adapter-hypershift-live-mig)
  ADAPTER_NAME              Adapter name reported to HyperFleet status API (default: hypershift)
  CLUSTER_NAME              Target HostedCluster name managed by this PoC (default: hcp-live-mig)
  HOSTED_CLUSTER_NAMESPACE  Namespace holding HostedCluster/NodePool CRs (default: clusters)
  INFRA_CLUSTER_NAME        Kubeconfig name for the hub/infra cluster holding front-door + external state (default: hub)
  INFRA_NAMESPACE           Namespace on infra cluster hosting HAProxy front-door (default: hcp-live-mig-infra)
  KUBECONFIG_DIR            Directory containing <mc>.kubeconfig files (default: /etc/hyperfleet-kc)
  MC_ENDPOINTS_JSON         JSON map of MC name -> Node IP, e.g. '{"mc1":"10.0.0.11","mc2":"10.0.0.12"}' (required)
  TARGET_MCS                Comma-separated list of eligible HCP hosting MCs (default: keys of MC_ENDPOINTS_JSON)
  ETCD_CLIENT_PORT          NodePort for external Unmanaged etcd client traffic (default: 32579)
  FRONTDOOR_PORTS_JSON      JSON map of service -> NodePort (default: kas=31543, oauth=31544, konn=31545, ign=31546)
  DEFAULT_FRONTDOOR_VIP     Default VIP reported in status data (default: 10.0.0.10)
  CAPI_PROVIDER_IMAGE       Optional CAPK image override annotation for HostedCluster
  STATE_CACHE_INTERVAL_SEC  Minimum seconds between steady-state PKI/CAPI cache refreshes (default: 120)
"""
import datetime
import json
import os
import re
import socket
import subprocess
import time
import urllib.request

import pika
import psycopg2
from psycopg2.extras import Json

HF_API = os.environ.get("HYPERFLEET_API_URL", "http://hyperfleet-api.hyperfleet-system.svc:8000")
BROKER_URL = os.environ["BROKER_RABBITMQ_URL"]
ADAPTER_STATE_DB_URL = os.environ["ADAPTER_STATE_DB_URL"]
EXCHANGE = os.environ.get("BROKER_EXCHANGE", "hyperfleet-system-clusters")
QUEUE = os.environ.get("BROKER_QUEUE", "adapter-hypershift-live-mig")
ADAPTER_NAME = os.environ.get("ADAPTER_NAME", "hypershift")

CLUSTER_NAME = os.environ.get("CLUSTER_NAME", "hcp-live-mig")
HC_NAMESPACE = os.environ.get("HOSTED_CLUSTER_NAMESPACE", "clusters")
INFRA_CLUSTER = os.environ.get("INFRA_CLUSTER_NAME", "hub")
INFRA_NAMESPACE = os.environ.get("INFRA_NAMESPACE", f"{CLUSTER_NAME}-infra")
KUBECONFIG_DIR = os.environ.get("KUBECONFIG_DIR", "/etc/hyperfleet-kc")

MC_IPS = json.loads(os.environ.get("MC_ENDPOINTS_JSON", '{"mc1": "10.0.0.11", "mc2": "10.0.0.12"}'))
IP_TO_MC = {v: k for k, v in MC_IPS.items()}
TARGET_MCS = tuple(
    m.strip() for m in os.environ.get("TARGET_MCS", ",".join(MC_IPS.keys())).split(",") if m.strip()
)

ETCD_CLIENT_PORT = int(os.environ.get("ETCD_CLIENT_PORT", "32579"))
FRONTDOOR_PORTS = json.loads(
    os.environ.get("FRONTDOOR_PORTS_JSON", '{"kas": 31543, "oauth": 31544, "konn": 31545, "ign": 31546}')
)
DEFAULT_FRONTDOOR_VIP = os.environ.get("DEFAULT_FRONTDOOR_VIP", "10.0.0.10")
CAPI_PROVIDER_IMAGE = os.environ.get("CAPI_PROVIDER_IMAGE", "")
STATE_CACHE_INTERVAL_SEC = int(os.environ.get("STATE_CACHE_INTERVAL_SEC", "120"))

# Full CAPI hierarchy in strict top-down parent -> child order for UID re-linking
CAPI_RESOURCES = (
    "cluster.cluster.x-k8s.io",
    "kubevirtcluster.infrastructure.cluster.x-k8s.io",
    "kubevirtmachinetemplate.infrastructure.cluster.x-k8s.io",
    "machinedeployment.cluster.x-k8s.io",
    "machineset.cluster.x-k8s.io",
    "machine.cluster.x-k8s.io",
    "kubevirtmachine.infrastructure.cluster.x-k8s.io",
)

LAST_CACHE_TS = {}


def log(msg):
    ts = datetime.datetime.utcnow().strftime("%H:%M:%S")
    print(f"[{ts}] [hyperfleet-migration-adapter] {msg}", flush=True)


def kc_path(mc):
    return os.path.join(KUBECONFIG_DIR, f"{mc}.kubeconfig")


def oc(mc, args, stdin_data=None, check=True, timeout=25):
    cmd = ["oc", f"--kubeconfig={kc_path(mc)}", f"--request-timeout={timeout}s"] + args
    try:
        res = subprocess.run(cmd, input=stdin_data, text=True, capture_output=True, timeout=timeout + 10)
    except subprocess.TimeoutExpired:
        if check:
            raise RuntimeError(f"oc ({mc}) {' '.join(args)} timed out after {timeout}s")
        return ""
    if check and res.returncode != 0:
        raise RuntimeError(f"oc ({mc}) {' '.join(args)} failed: {res.stderr.strip()}")
    return res.stdout


def mc_is_alive(mc):
    try:
        out = oc(mc, ["get", "ns", HC_NAMESPACE, "-o", "name"], check=False, timeout=6).strip()
        return out == f"namespace/{HC_NAMESPACE}"
    except Exception:
        return False


def etcd_endpoint_reachable(endpoint, timeout=2.0):
    """Return True if an https://host:port (or host:port) etcd endpoint accepts a TCP connection."""
    hostport = endpoint.replace("https://", "").replace("http://", "").split("/")[0]
    host, _, port_s = hostport.rpartition(":")
    try:
        with socket.create_connection((host, int(port_s or ETCD_CLIENT_PORT)), timeout=timeout):
            return True
    except OSError:
        return False


def select_healthy_etcd_endpoint(target_mc, fleet_endpoints=None):
    """
    TEMPORARY WORKAROUND while HyperShift's UnmanagedEtcdSpec does not support
    multiple etcd endpoint URLs (only a single spec.etcd.unmanaged.endpoint string).
    Prefer target_mc's local etcd member for lowest latency; if it is unreachable
    (e.g., stateless MC with no local etcd, or local member failed), fall back to
    the first reachable healthy member from spec.etcd.fleet / MC_IPS.
    """
    candidates = [f"https://{MC_IPS[target_mc]}:{ETCD_CLIENT_PORT}"]
    for ep in (fleet_endpoints or []):
        url = ep if ep.startswith("https://") else f"https://{ep}"
        if url not in candidates:
            candidates.append(url)
    for ip in MC_IPS.values():
        url = f"https://{ip}:{ETCD_CLIENT_PORT}"
        if url not in candidates:
            candidates.append(url)
    for url in candidates:
        if etcd_endpoint_reachable(url):
            if url != candidates[0]:
                log(
                    f"Local etcd {candidates[0]} unreachable on {target_mc}; falling back to healthy fleet endpoint {url} "
                    "(temporary single-URL unmanaged etcd workaround)"
                )
            return url
    log(f"WARN: No reachable etcd endpoint found in {candidates}; defaulting to {candidates[0]}")
    return candidates[0]


def http_json(method, path, body=None):
    url = f"{HF_API}{path}"
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"} if data else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=15) as r:
        return json.loads(r.read().decode())


def report_status(cid, gen, available, reason, message, extra_data=None):
    now = datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
    payload = {
        "adapter": ADAPTER_NAME,
        "observed_generation": gen,
        "observed_time": now,
        "conditions": [
            {"type": "Available", "status": "True" if available else "False", "reason": reason, "message": message},
            {"type": "Applied", "status": "True" if available else "False", "reason": reason, "message": message},
            {"type": "Health", "status": "True" if available else "False", "reason": reason, "message": message},
        ],
        "data": extra_data or {},
    }
    try:
        http_json("PUT", f"/api/hyperfleet/v1/clusters/{cid}/statuses", payload)
        log(f"Reported status to hyperfleet-api: adapter={ADAPTER_NAME} gen={gen} Available={available} ({reason})")
    except Exception as e:
        log(f"WARN: failed to report status: {e}")


def detect_frontdoor_mc():
    """Read HAProxy ConfigMap on infra cluster to identify active MC (works even if that MC is dead)."""
    cfg = oc(
        INFRA_CLUSTER,
        ["-n", INFRA_NAMESPACE, "get", "cm", "hcp-frontdoor-haproxy", "-o", r"jsonpath={.data.haproxy\.cfg}"],
        check=False,
        timeout=10,
    )
    kas_port = FRONTDOOR_PORTS["kas"]
    m = re.search(rf"server active-mc (\d+\.\d+\.\d+\.\d+):{kas_port}", cfg)
    if m:
        return IP_TO_MC.get(m.group(1))
    return None


def detect_active_mc(hc_name):
    fd = detect_frontdoor_mc()
    if fd in TARGET_MCS:
        return fd
    for mc in TARGET_MCS:
        try:
            replicas = oc(
                mc,
                ["-n", f"{HC_NAMESPACE}-{hc_name}", "get", "deploy", "kube-apiserver", "-o", "jsonpath={.spec.replicas}"],
                check=False,
                timeout=6,
            ).strip()
            if replicas and int(replicas) > 0:
                return mc
        except Exception:
            pass
    return None


def update_haproxy(target_mc):
    """Switch L4 TCP-passthrough front-door VIP backends to target_mc (zero DNS or TLS cert churn)."""
    ip = MC_IPS[target_mc]
    p_kas = FRONTDOOR_PORTS["kas"]
    p_oauth = FRONTDOOR_PORTS["oauth"]
    p_konn = FRONTDOOR_PORTS["konn"]
    p_ign = FRONTDOOR_PORTS["ign"]
    cfg = f"""global
  log stdout format raw local0
  maxconn 4096
defaults
  mode tcp
  timeout connect 5s
  timeout client 60m
  timeout server 60m
  option tcplog

frontend kas_in
  bind *:{p_kas}
  default_backend kas_out
backend kas_out
  server active-mc {ip}:{p_kas} check inter 2s fall 2 rise 1

frontend oauth_in
  bind *:{p_oauth}
  default_backend oauth_out
backend oauth_out
  server active-mc {ip}:{p_oauth} check inter 2s fall 2 rise 1

frontend konn_in
  bind *:{p_konn}
  default_backend konn_out
backend konn_out
  server active-mc {ip}:{p_konn} check inter 2s fall 2 rise 1

frontend ign_in
  bind *:{p_ign}
  default_backend ign_out
backend ign_out
  server active-mc {ip}:{p_ign} check inter 2s fall 2 rise 1
"""
    cm = {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": "hcp-frontdoor-haproxy", "namespace": INFRA_NAMESPACE},
        "data": {"haproxy.cfg": cfg},
    }
    oc(INFRA_CLUSTER, ["apply", "-f", "-"], stdin_data=json.dumps(cm))
    oc(INFRA_CLUSTER, ["-n", INFRA_NAMESPACE, "rollout", "restart", "deploy/hcp-frontdoor"])
    oc(INFRA_CLUSTER, ["-n", INFRA_NAMESPACE, "rollout", "status", "deploy/hcp-frontdoor", "--timeout=60s"])
    log(f"HAProxy front-door cut over -> {target_mc} ({ip})")


def clean_meta(obj):
    m = obj.get("metadata", {})
    for k in ("uid", "resourceVersion", "generation", "creationTimestamp", "managedFields", "ownerReferences", "selfLink"):
        m.pop(k, None)
    obj["metadata"] = m
    return obj


def db_conn():
    """Connect to the adapter's dedicated PostgreSQL database (isolated from hyperfleet DB per ADR-0026)."""
    return psycopg2.connect(ADAPTER_STATE_DB_URL, connect_timeout=8)


def get_snapshot_summary(name):
    """Return live recovery snapshot counts and last migration metadata from PostgreSQL adapter_state DB."""
    try:
        with db_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT pki_count, capi_count, to_char(updated_at AT TIME ZONE 'UTC', 'HH24:MI:SS\" UTC\"'), last_migration "
                "FROM hcp_recovery_snapshots WHERE cluster_name = %s",
                (name,),
            )
            row = cur.fetchone()
            if row:
                res = {
                    "state_store": "PostgreSQL (adapter_state)",
                    "cached_pki_secrets": row[0],
                    "cached_capi_objects": row[1],
                    "cached_manifests": 2,
                    "last_backup_time": row[2],
                }
                if row[3]:
                    res["last_migration"] = row[3]
                return res
    except Exception as e:
        log(f"WARN: could not read snapshot summary from PostgreSQL: {e}")
    return {}


def record_last_migration(name, from_mc, to_mc, mode, total_s, vip_s):
    """Persist last migration/failover summary in PostgreSQL adapter_state DB so it survives steady-state reconciles."""
    meta = {
        "from_mc": from_mc,
        "to_mc": to_mc,
        "mode": mode,
        "total_s": total_s,
        "vip_s": vip_s,
        "at": datetime.datetime.utcnow().strftime("%H:%M:%S UTC"),
    }
    try:
        with db_conn() as conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE hcp_recovery_snapshots SET last_migration = %s WHERE cluster_name = %s",
                (Json(meta), name),
            )
            conn.commit()
    except Exception as e:
        log(f"WARN: could not persist last_migration: {e}")
    return meta


def cache_state_to_hyperfleet(src_mc, name):
    """Persist PKI secrets + HostedCluster + NodePool + full 7-kind CAPI snapshot in PostgreSQL adapter_state DB (ADR-0026)."""
    ns = f"{HC_NAMESPACE}-{name}"
    raw = oc(src_mc, ["-n", ns, "get", "secrets", "-o", "json"], timeout=8)
    items = json.loads(raw).get("items", [])
    bundle = []
    for sec in items:
        if sec.get("type") == "kubernetes.io/service-account-token":
            continue
        sname = sec["metadata"]["name"]
        if sname.startswith("sh.helm.") or sname.startswith("builder-") or sname.startswith("default-token"):
            continue
        sec = clean_meta(sec)
        sec["metadata"].pop("namespace", None)
        sec.pop("status", None)
        bundle.append(sec)

    hc_json = clean_meta(json.loads(oc(src_mc, ["-n", HC_NAMESPACE, "get", "hc", name, "-o", "json"], timeout=6)))
    hc_json.pop("status", None)
    np_json = clean_meta(json.loads(oc(src_mc, ["-n", HC_NAMESPACE, "get", "np", f"{name}-workers", "-o", "json"], timeout=6)))
    np_json.pop("status", None)

    capi_snap = {}
    for res in CAPI_RESOURCES:
        out = oc(src_mc, ["-n", ns, "get", res, "-o", "json"], check=False, timeout=6)
        if out.strip():
            capi_snap[res] = json.loads(out).get("items", [])
        elif not mc_is_alive(src_mc):
            raise RuntimeError(f"Source MC {src_mc} went offline during state cache sync; aborting fast")

    # Preserve existing non-empty CAPI snapshot in PostgreSQL if source MC currently has 0 Machines
    if not capi_snap.get("machine.cluster.x-k8s.io"):
        try:
            with db_conn() as conn, conn.cursor() as cur:
                cur.execute("SELECT capi_objects FROM hcp_recovery_snapshots WHERE cluster_name = %s", (name,))
                row = cur.fetchone()
                if row and row[0] and row[0].get("machine.cluster.x-k8s.io"):
                    log(f"Preserving existing CAPI snapshot in PostgreSQL adapter_state (source {src_mc} had 0 Machines)")
                    capi_snap = row[0]
        except Exception:
            pass

    capi_count = sum(len(v) for v in capi_snap.values())
    with db_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO hcp_recovery_snapshots
              (cluster_name, pki_secrets, hosted_cluster, node_pool, capi_objects, pki_count, capi_count, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, NOW())
            ON CONFLICT (cluster_name) DO UPDATE SET
              pki_secrets = EXCLUDED.pki_secrets,
              hosted_cluster = EXCLUDED.hosted_cluster,
              node_pool = EXCLUDED.node_pool,
              capi_objects = EXCLUDED.capi_objects,
              pki_count = EXCLUDED.pki_count,
              capi_count = EXCLUDED.capi_count,
              updated_at = NOW()
            """,
            (name, Json(bundle), Json(hc_json), Json(np_json), Json(capi_snap), len(bundle), capi_count),
        )
        conn.commit()
    log(f"Cached {len(bundle)} PKI secrets + HC/NP + {capi_count} CAPI objects from {src_mc} into PostgreSQL (adapter_state DB)")
    return hc_json, np_json, capi_snap


def clean_capi_obj(obj, uid_map, ns):
    """Strip cluster-specific metadata, re-link ownerReferences UIDs top-down, and keep paused."""
    o = json.loads(json.dumps(obj))
    status = o.pop("status", None)
    m = o.get("metadata", {})
    for k in ("uid", "resourceVersion", "generation", "creationTimestamp", "managedFields", "selfLink", "finalizers"):
        m.pop(k, None)
    m["namespace"] = ns
    if "ownerReferences" in m:
        new_owners = []
        for ref in m["ownerReferences"]:
            key = (ref.get("kind"), ref.get("name"))
            if key in uid_map:
                ref = dict(ref)
                ref["uid"] = uid_map[key]
                new_owners.append(ref)
        if new_owners:
            m["ownerReferences"] = new_owners
        else:
            m.pop("ownerReferences", None)
    if o.get("kind") != "KubevirtMachineTemplate":
        m.setdefault("annotations", {})["cluster.x-k8s.io/paused"] = "true"
    o["metadata"] = m
    if o.get("kind") == "MachineDeployment":
        o.setdefault("spec", {})["paused"] = True
    return o, status


def restore_capi_state(dst_mc, name, capi_snap):
    """Restore full 7-kind CAPI hierarchy top-down (paused) with re-linked UIDs and status subresources."""
    if not capi_snap or not capi_snap.get("machine.cluster.x-k8s.io"):
        log(f"WARN: no CAPI Machine objects in snapshot; skipping CAPI restore on {dst_mc}")
        return False
    ns = f"{HC_NAMESPACE}-{name}"

    # Remove any stale MachineSets on dst_mc not present in the snapshot
    snap_ms = {it["metadata"]["name"] for it in capi_snap.get("machineset.cluster.x-k8s.io", [])}
    existing_ms = oc(
        dst_mc, ["-n", ns, "get", "machineset.cluster.x-k8s.io", "-o", "jsonpath={.items[*].metadata.name}"], check=False
    ).split()
    for ms_name in existing_ms:
        if ms_name and ms_name not in snap_ms:
            oc(dst_mc, ["-n", ns, "patch", "machineset.cluster.x-k8s.io", ms_name, "--type=merge", "-p", '{"metadata":{"finalizers":null}}'], check=False)
            oc(dst_mc, ["-n", ns, "delete", "machineset.cluster.x-k8s.io", ms_name, "--ignore-not-found", "--wait=false"], check=False)
            log(f"Removed stale MachineSet/{ms_name} on {dst_mc}")

    uid_map = {}
    restored = 0
    for res in CAPI_RESOURCES:
        for item in capi_snap.get(res, []):
            clean_obj, status = clean_capi_obj(item, uid_map, ns)
            kind = clean_obj.get("kind")
            obj_name = clean_obj["metadata"]["name"]
            oc(dst_mc, ["apply", "-f", "-"], stdin_data=json.dumps(clean_obj), check=False)
            new_uid = oc(dst_mc, ["-n", ns, "get", res, obj_name, "-o", "jsonpath={.metadata.uid}"], check=False).strip()
            if new_uid:
                uid_map[(kind, obj_name)] = new_uid
                restored += 1
            if status and kind != "KubevirtMachineTemplate":
                oc(
                    dst_mc,
                    ["-n", ns, "patch", res, obj_name, "--subresource=status", "--type=merge", "-p", json.dumps({"status": status})],
                    check=False,
                )
    log(f"Restored {restored} CAPI objects (paused, UIDs re-linked + status restored) on {dst_mc}/{ns}")
    return restored > 0


def unpause_target_capi(dst_mc, name):
    """Unpause CAPI hierarchy & NodePool and wake cluster-api/capi-provider on target MC."""
    ns = f"{HC_NAMESPACE}-{name}"
    for res in CAPI_RESOURCES:
        if res == "kubevirtmachinetemplate.infrastructure.cluster.x-k8s.io":
            continue
        oc(dst_mc, ["-n", ns, "annotate", res, "--all", "cluster.x-k8s.io/paused-"], check=False)
    for cname in oc(dst_mc, ["-n", ns, "get", "cluster.cluster.x-k8s.io", "-o", "jsonpath={.items[*].metadata.name}"], check=False).split():
        if cname:
            oc(dst_mc, ["-n", ns, "patch", "cluster.cluster.x-k8s.io", cname, "--type=merge", "-p", '{"spec":{"paused":false}}'], check=False)
    oc(dst_mc, ["-n", ns, "patch", "machinedeployment.cluster.x-k8s.io", f"{name}-workers", "--type=merge", "-p", '{"spec":{"paused":false}}'], check=False)
    oc(dst_mc, ["-n", HC_NAMESPACE, "patch", "np", f"{name}-workers", "--type=merge", "-p", '{"spec":{"pausedUntil":null}}'], check=False)
    oc(dst_mc, ["-n", ns, "delete", "lease", "controller-leader-election-capi", "controller-leader-election-capk", "--ignore-not-found"], check=False)
    oc(dst_mc, ["-n", ns, "scale", "deploy", "cluster-api", "capi-provider", "--replicas=1"], check=False)
    log(f"Unpaused CAPI hierarchy, NodePool/{name}-workers, and woke cluster-api/capi-provider on {dst_mc}")


def restore_state_from_hyperfleet(dst_mc, name):
    """Restore PKI secrets + load HC/NP/CAPI manifests from PostgreSQL adapter_state DB (zero K8s hub dependency)."""
    ns = f"{HC_NAMESPACE}-{name}"
    oc(dst_mc, ["create", "ns", ns], check=False)
    with db_conn() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT pki_secrets, hosted_cluster, node_pool, capi_objects "
            "FROM hcp_recovery_snapshots WHERE cluster_name = %s",
            (name,),
        )
        row = cur.fetchone()
    if not row:
        raise RuntimeError(f"No recovery snapshot found in PostgreSQL adapter_state for {name}")
    pki_items, hc_json, np_json, capi_snap = row
    bundle = []
    for sec in pki_items:
        sec = clean_meta(json.loads(json.dumps(sec)))
        sec["metadata"]["namespace"] = ns
        sec.pop("status", None)
        bundle.append(sec)
    if bundle:
        oc(dst_mc, ["apply", "-f", "-"], stdin_data=json.dumps({"apiVersion": "v1", "kind": "List", "items": bundle}), check=False)
    log(f"Restored {len(bundle)} PKI secrets + loaded HC/NP/CAPI manifests from PostgreSQL (adapter_state DB) -> {dst_mc}/{ns}")
    return hc_json, np_json, capi_snap


def wake_target_cp(target_mc, name, hc_json, np_json, vip, fleet_eps=None):
    """Apply unpaused HostedCluster & paused NodePool on target MC and wait for kube-apiserver Ready."""
    ns = f"{HC_NAMESPACE}-{name}"
    etcd_ep = select_healthy_etcd_endpoint(target_mc, fleet_eps)
    hc_json = clean_meta(hc_json)
    hc_json.pop("status", None)
    hc_json["spec"].pop("pausedUntil", None)
    hc_json["spec"]["etcd"]["unmanaged"]["endpoint"] = etcd_ep
    if CAPI_PROVIDER_IMAGE:
        hc_json["metadata"].setdefault("annotations", {})["hypershift.openshift.io/capi-provider-kubevirt-image"] = CAPI_PROVIDER_IMAGE
    oc(target_mc, ["apply", "-f", "-"], stdin_data=json.dumps(hc_json))
    # Explicitly clear pausedUntil and enforce selected healthy etcd endpoint on both HostedCluster and HostedControlPlane
    patch_body = json.dumps({"spec": {"pausedUntil": None, "etcd": {"unmanaged": {"endpoint": etcd_ep}}}})
    oc(target_mc, ["-n", HC_NAMESPACE, "patch", "hc", name, "--type=merge", "-p", patch_body], check=False)
    oc(target_mc, ["-n", ns, "patch", "hostedcontrolplane", name, "--type=merge", "-p", patch_body], check=False)

    np_json = clean_meta(np_json)
    np_json.pop("status", None)
    np_json["spec"]["pausedUntil"] = "true"
    oc(target_mc, ["apply", "-f", "-"], stdin_data=json.dumps(np_json))

    cpo_rep = oc(target_mc, ["-n", ns, "get", "deploy", "control-plane-operator", "-o", "jsonpath={.spec.replicas}"], check=False).strip()
    if cpo_rep == "0":
        oc(
            target_mc,
            ["-n", ns, "scale", "deploy", "control-plane-operator", "kube-apiserver", "ovnkube-control-plane", "network-node-identity", "--replicas=1"],
            check=False,
        )
        log(f"Woke existing scaled-down core CP deployments on {target_mc}")

    log(f"Target HostedCluster active on {target_mc} (etcd={etcd_ep}, VIP={vip})")

    for _ in range(90):
        ready = oc(target_mc, ["-n", ns, "get", "deploy", "kube-apiserver", "-o", "jsonpath={.status.readyReplicas}"], check=False).strip()
        pod_ready = oc(
            target_mc,
            ["-n", ns, "get", "pods", "-l", "app=kube-apiserver", "-o", "jsonpath={.items[0].status.conditions[?(@.type=='Ready')].status}"],
            check=False,
        ).strip()
        if (ready and int(ready) >= 1) or pod_ready == "True":
            log(f"Target kube-apiserver on {target_mc} is Ready (deploy={ready or '0'}, podReady={pod_ready})!")
            return etcd_ep
        time.sleep(3)
    raise RuntimeError(f"Timed out waiting for kube-apiserver Ready on {target_mc}")


def migrate_live(cluster):
    cid = cluster["id"]
    gen = cluster["generation"]
    name = cluster["name"]
    spec = cluster.get("spec", {})
    target_mc = spec.get("hostedOnMC")
    vip = spec.get("frontdoorVIP", DEFAULT_FRONTDOOR_VIP)
    fleet_eps = spec.get("etcd", {}).get("fleet", [])
    if name != CLUSTER_NAME or target_mc not in TARGET_MCS:
        return

    current_mc = detect_active_mc(name)
    log(f"Reconciling {name} (gen={gen}): current_mc={current_mc}, desired_mc={target_mc}")
    if current_mc is None:
        log(f"No active MC found yet for {name}; skipping.")
        return

    if current_mc == target_mc:
        now_ts = time.time()
        cur_ep = ""
        if mc_is_alive(current_mc):
            # Temporary self-heal while HyperShift unmanaged etcd only accepts a single URL:
            # if the active MC's configured etcd endpoint becomes unreachable, repoint to a healthy fleet member.
            cur_ep = oc(
                current_mc,
                ["-n", HC_NAMESPACE, "get", "hc", name, "-o", "jsonpath={.spec.etcd.unmanaged.endpoint}"],
                check=False,
                timeout=8,
            ).strip()
            if cur_ep and not etcd_endpoint_reachable(cur_ep):
                new_ep = select_healthy_etcd_endpoint(current_mc, fleet_eps)
                if new_ep != cur_ep:
                    log(
                        f"Active etcd endpoint {cur_ep} on {current_mc} is unreachable; patching HostedCluster -> {new_ep} "
                        "(temporary single-URL unmanaged etcd workaround)"
                    )
                    oc(
                        current_mc,
                        [
                            "-n",
                            HC_NAMESPACE,
                            "patch",
                            "hc",
                            name,
                            "--type=merge",
                            "-p",
                            json.dumps({"spec": {"etcd": {"unmanaged": {"endpoint": new_ep}}}}),
                        ],
                        check=False,
                    )
                    cur_ep = new_ep
            if now_ts - LAST_CACHE_TS.get(name, 0) > STATE_CACHE_INTERVAL_SEC:
                try:
                    cache_state_to_hyperfleet(current_mc, name)
                    LAST_CACHE_TS[name] = now_ts
                except Exception as e:
                    log(f"WARN: state cache sync skipped: {e}")
        extra = {"active_mc": target_mc, "frontdoor_vip": vip}
        if cur_ep:
            extra["etcd_endpoint"] = cur_ep.replace("https://", "")
        extra.update(get_snapshot_summary(name))
        report_status(
            cid,
            gen,
            True,
            "Reconciled",
            f"HostedCluster {name} active on {target_mc} behind VIP {vip}",
            extra,
        )
        return

    t0 = time.time()
    ns = f"{HC_NAMESPACE}-{name}"
    source_alive = mc_is_alive(current_mc)

    if source_alive:
        log(f"=== PLANNED ZERO-DOWNTIME LIVE MIGRATION: {current_mc} -> {target_mc} ===")
        report_status(
            cid,
            gen,
            False,
            "Migrating",
            f"Planned live migration of {name}: {current_mc} -> {target_mc}",
            {"mode": "planned", "source_mc": current_mc, "target_mc": target_mc, "started_at": t0, **get_snapshot_summary(name)},
        )
        # 1. Pause source HostedCluster, NodePool, and CAPI
        oc(current_mc, ["-n", HC_NAMESPACE, "patch", "hc", name, "--type=merge", "-p", '{"spec":{"pausedUntil":"true"}}'])
        oc(current_mc, ["-n", HC_NAMESPACE, "patch", "np", f"{name}-workers", "--type=merge", "-p", '{"spec":{"pausedUntil":"true"}}'])
        for res in CAPI_RESOURCES:
            if res == "kubevirtmachinetemplate.infrastructure.cluster.x-k8s.io":
                continue
            oc(current_mc, ["-n", ns, "annotate", res, "--all", "cluster.x-k8s.io/paused=true", "--overwrite"], check=False)
        log(f"Step 1/5: Paused HostedCluster, NodePool, and CAPI on {current_mc}")

        # 2. Refresh external state store & restore PKI onto target MC
        cache_state_to_hyperfleet(current_mc, name)
        hc_json, np_json, capi_snap = restore_state_from_hyperfleet(target_mc, name)
        log(f"Step 2/5: Synced PKI + HC/NP/CAPI via external state store -> {target_mc}")
    else:
        log(f"=== UNPLANNED DISASTER FAILOVER: {current_mc} (DEAD) -> {target_mc} ===")
        report_status(
            cid,
            gen,
            False,
            "FailingOver",
            f"Source MC {current_mc} is DEAD; failing over {name} -> {target_mc} from external state",
            {"mode": "unplanned_failover", "dead_mc": current_mc, "target_mc": target_mc, "started_at": t0, **get_snapshot_summary(name)},
        )
        hc_json, np_json, capi_snap = restore_state_from_hyperfleet(target_mc, name)
        log(f"Step 1/3 (Failover): Restored PKI + HC/NP/CAPI from external state store -> {target_mc}")

    # 3. Boot/wake HostedControlPlane on target MC against local etcd (or healthy fleet fallback)
    selected_etcd_ep = wake_target_cp(target_mc, name, hc_json, np_json, vip, fleet_eps=fleet_eps)

    # 4. Cut over HAProxy L4 front-door VIP -> target MC
    t_vip = time.time()
    update_haproxy(target_mc)
    vip_s = round(time.time() - t_vip, 1)

    # 5. If source MC is alive, scale down all CP deployments in the HCP namespace to 0/0 in one call
    if source_alive:
        oc(current_mc, ["-n", ns, "scale", "deploy", "--all", "--replicas=0"], check=False, timeout=30)

    # 6. Restore full CAPI hierarchy (paused, UIDs re-linked + status restored) & unpause CAPI/NodePool on target MC
    capi_ok = False
    if restore_capi_state(target_mc, name, capi_snap):
        unpause_target_capi(target_mc, name)
        capi_ok = True

    elapsed = round(time.time() - t0, 1)
    LAST_CACHE_TS[name] = time.time()
    if source_alive:
        last_mig = record_last_migration(name, current_mc, target_mc, "planned", elapsed, vip_s)
        log(f"Step 5/5: Scaled down all CP deployments in {ns} on {current_mc} & unpaused CAPI/NodePool on {target_mc}. PLANNED LIVE MIGRATION COMPLETE in {elapsed}s (VIP cutover {vip_s}s)!")
        report_status(
            cid,
            gen,
            True,
            "LiveMigrated",
            f"Live-migrated {name} from {current_mc} to {target_mc} in {elapsed}s (VIP cutover {vip_s}s)",
            {
                "mode": "planned",
                "active_mc": target_mc,
                "previous_mc": current_mc,
                "frontdoor_vip": vip,
                "etcd_endpoint": selected_etcd_ep.replace("https://", ""),
                "vip_cutover_seconds": vip_s,
                "migration_seconds": elapsed,
                "capi_unpaused": capi_ok,
                "last_migration": last_mig,
                **get_snapshot_summary(name),
            },
        )
    else:
        last_mig = record_last_migration(name, current_mc, target_mc, "unplanned_failover", elapsed, vip_s)
        log(f"Step 3/3 (Failover): UNPLANNED DISASTER FAILOVER COMPLETE ({current_mc} DEAD -> {target_mc}) in {elapsed}s (VIP cutover {vip_s}s)!")
        report_status(
            cid,
            gen,
            True,
            "FailoverComplete",
            f"Failed over {name} from dead {current_mc} to {target_mc} in {elapsed}s using external state",
            {
                "mode": "unplanned_failover",
                "active_mc": target_mc,
                "dead_mc": current_mc,
                "frontdoor_vip": vip,
                "etcd_endpoint": selected_etcd_ep.replace("https://", ""),
                "vip_cutover_seconds": vip_s,
                "failover_seconds": elapsed,
                "capi_unpaused": capi_ok,
                "last_migration": last_mig,
                **get_snapshot_summary(name),
            },
        )


def main():
    log(f"Connecting to RabbitMQ exchange={EXCHANGE}, queue={QUEUE} ...")
    params = pika.URLParameters(BROKER_URL)
    # Disable AMQP heartbeat timeouts so long-running migrations (90-260s) never drop the broker socket
    params.heartbeat = 0
    params.blocked_connection_timeout = 300
    while True:
        try:
            conn = pika.BlockingConnection(params)
            ch = conn.channel()
            ch.exchange_declare(exchange=EXCHANGE, exchange_type="topic", durable=True)
            ch.queue_declare(queue=QUEUE, durable=True)
            ch.queue_bind(exchange=EXCHANGE, queue=QUEUE, routing_key="#")
            ch.basic_qos(prefetch_count=1)
            log("Subscribed to hyperfleet-sentinel-clusters CloudEvents! Waiting for events...")

            def on_msg(channel, method, properties, body):
                try:
                    evt = json.loads(body.decode())
                    data = evt.get("data", evt)
                    cid = data.get("id")
                    if cid:
                        cluster = http_json("GET", f"/api/hyperfleet/v1/clusters/{cid}")
                        if cluster.get("name") == CLUSTER_NAME:
                            migrate_live(cluster)
                except Exception as e:
                    log(f"ERROR handling event: {e}")
                finally:
                    channel.basic_ack(delivery_tag=method.delivery_tag)

            ch.basic_consume(queue=QUEUE, on_message_callback=on_msg)
            ch.start_consuming()
        except Exception as e:
            log(f"Connection error ({e}), reconnecting in 5s...")
            time.sleep(5)


if __name__ == "__main__":
    main()
