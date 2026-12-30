#!/usr/bin/env python3
"""
HyperFleet Multi-Cluster HCP Live Mission Control Dashboard
Runs inside the Hosted Cluster (hcp-live-mig / demo-app) so the dashboard itself
proves zero data-plane downtime across etcd leader kills, planned live migrations,
and unplanned MC disaster failovers.

Zero external dependencies (Python 3 stdlib only).
Polls in a background thread every 1.5s:
  1. 4-MC external etcd fleet via mTLS HTTP/JSON gateway (/v3/maintenance/status,
     /v3/cluster/member/list, /v3/kv/range for /kubernetes.io/configmaps/demo-app/)
  2. HyperFleet REST API on hub cluster (spec.hostedOnMC, statuses, migrating/failover state)
  3. In-cluster Kubernetes API (demo-app ConfigMaps & hcp-demo-web pods, with live failover timer)
"""
import base64
import concurrent.futures
import datetime
import http.server
import json
import os
import socket
import socketserver
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

PORT = int(os.environ.get("PORT", "8080"))
POLL_INTERVAL = float(os.environ.get("POLL_INTERVAL", "1.0"))
HYPERFLEET_URL = os.environ.get(
    "HYPERFLEET_URL",
    "https://hyperfleet-api.example.com",
)
CLUSTER_NAME = os.environ.get("CLUSTER_NAME", "hcp-live-mig")
DEMO_NS = os.environ.get("DEMO_NAMESPACE", "demo-app")
POD_NAME = os.environ.get("POD_NAME", os.environ.get("HOSTNAME", "hcp-demo-web"))
NODE_NAME = os.environ.get("NODE_NAME", "worker")

ETCD_TLS_DIR = os.environ.get("ETCD_TLS_DIR", "/etc/etcd/tls")
ETCD_MCS = json.loads(
    os.environ.get(
        "ETCD_MCS_JSON",
        '[{"name":"mc1","ip":"10.0.0.11","port":32579,"member":"m0"},'
        '{"name":"mc2","ip":"10.0.0.12","port":32579,"member":"m1"},'
        '{"name":"mc3","ip":"10.0.0.13","port":32579,"member":"m2"},'
        '{"name":"mc4","ip":"10.0.0.14","port":32579,"member":"m3"}]',
    )
)

START_TS = time.time()
LOCK = threading.Lock()
REQ_COUNT = 0

STATE = {
    "updated_at": None,
    "pod_name": POD_NAME,
    "node_name": NODE_NAME,
    "uptime_s": 0,
    "requests_served": 0,
    "hyperfleet": {
        "reachable": False,
        "total_clusters": 0,
        "cluster_id": None,
        "release": None,
        "generation": None,
        "observed_generation": None,
        "adapter": None,
        "desired_mc": None,
        "active_mc": None,
        "frontdoor_vip": None,
        "observed_vip": None,
        "etcd_fleet": [],
        "etcd_mgmt_type": None,
        "observed_etcd_endpoint": None,
        "state_store": None,
        "cached_pki_secrets": None,
        "cached_capi_objects": None,
        "cached_manifests": None,
        "last_backup_time": None,
        "status_state": "UNKNOWN",
        "reason": "",
        "message": "",
        "mode": None,
        "source_mc": None,
        "target_mc": None,
        "dead_mc": None,
        "last_migration_s": None,
        "last_vip_cutover_s": None,
        "migration_elapsed_s": None,
        "last_migration": None,
    },
    "etcd": {
        "quorum": "UNKNOWN",
        "up_voting": 0,
        "total_voting": 0,
        "leader": "none",
        "raft_term": None,
        "revision": None,
        "members": [],
        "demo_keys": [],
    },
    "k8s": {
        "reachable": False,
        "outage_s": 0.0,
        "last_outage_s": 0.0,
        "pods": [],
        "proof_cms": [],
        "error": None,
    },
}

_K8S_DOWN_SINCE = None
_K8S_CONSEC_FAILS = 0
_LAST_K8S_PODS = []
_LAST_PROOF_CMS = []
_ETCD_FAILS = {}
_ETCD_LAST_OK = {}

# Reusable SSL contexts
_INSECURE_CTX = ssl.create_default_context()
_INSECURE_CTX.check_hostname = False
_INSECURE_CTX.verify_mode = ssl.CERT_NONE

_ETCD_CTX = None
if os.path.exists(os.path.join(ETCD_TLS_DIR, "client.crt")):
    _ETCD_CTX = ssl.create_default_context(cafile=os.path.join(ETCD_TLS_DIR, "ca.crt"))
    _ETCD_CTX.load_cert_chain(
        certfile=os.path.join(ETCD_TLS_DIR, "client.crt"),
        keyfile=os.path.join(ETCD_TLS_DIR, "client.key"),
    )

_K8S_CA = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
_K8S_TOKEN_PATH = "/var/run/secrets/kubernetes.io/serviceaccount/token"
_K8S_CTX = ssl.create_default_context(cafile=_K8S_CA) if os.path.exists(_K8S_CA) else _INSECURE_CTX


def _http_json(url, method="GET", body=None, headers=None, ctx=None, timeout=1.5):
    data = json.dumps(body).encode() if body is not None else None
    hdrs = dict(headers or {})
    if data is not None:
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    with urllib.request.urlopen(req, context=ctx or _INSECURE_CTX, timeout=timeout) as resp:
        return json.loads(resp.read().decode())


def poll_hyperfleet():
    hf = {
        "reachable": False,
        "total_clusters": 0,
        "cluster_id": None,
        "release": None,
        "generation": None,
        "observed_generation": None,
        "adapter": None,
        "desired_mc": None,
        "active_mc": None,
        "frontdoor_vip": None,
        "observed_vip": None,
        "etcd_fleet": [],
        "etcd_mgmt_type": None,
        "observed_etcd_endpoint": None,
        "state_store": None,
        "cached_pki_secrets": None,
        "cached_capi_objects": None,
        "cached_manifests": None,
        "last_backup_time": None,
        "status_state": "UNKNOWN",
        "reason": "",
        "message": "",
        "mode": None,
        "source_mc": None,
        "target_mc": None,
        "dead_mc": None,
        "last_migration_s": None,
        "last_vip_cutover_s": None,
        "migration_elapsed_s": None,
        "last_migration": None,
    }
    try:
        all_res = _http_json(f"{HYPERFLEET_URL}/api/hyperfleet/v1/clusters", timeout=2.0)
        all_items = all_res.get("items") or []
        hf["total_clusters"] = len(all_items)
        c = next((x for x in all_items if x.get("name") == CLUSTER_NAME), None)
        if not c:
            return hf
        cid = c.get("id")
        spec = c.get("spec") or {}
        hf["reachable"] = True
        hf["cluster_name"] = c.get("name") or CLUSTER_NAME
        hf["cluster_id"] = cid
        hf["release"] = spec.get("release")
        hf["generation"] = c.get("generation")
        hf["desired_mc"] = spec.get("hostedOnMC")
        hf["frontdoor_vip"] = spec.get("frontdoorVIP")
        etcd_spec = spec.get("etcd") or {}
        hf["etcd_fleet"] = etcd_spec.get("fleet") or []
        hf["etcd_mgmt_type"] = etcd_spec.get("managementType")

        st_res = _http_json(f"{HYPERFLEET_URL}/api/hyperfleet/v1/clusters/{cid}/statuses", timeout=2.0)
        st_items = st_res.get("items") or []
        if st_items:
            st = st_items[0]
            data = st.get("data") or {}
            conds = st.get("conditions") or []
            avail_cond = next((x for x in conds if x.get("type") == "Available"), conds[0] if conds else {})
            reason = avail_cond.get("reason", "")
            avail = avail_cond.get("status", "")
            hf["adapter"] = st.get("adapter")
            hf["observed_generation"] = st.get("observed_generation")
            hf["reason"] = reason
            hf["message"] = avail_cond.get("message", "")
            hf["active_mc"] = data.get("active_mc") or data.get("source_mc") or data.get("dead_mc") or hf["desired_mc"]
            hf["observed_vip"] = data.get("frontdoor_vip") or hf["frontdoor_vip"]
            hf["observed_etcd_endpoint"] = data.get("etcd_endpoint")
            hf["state_store"] = data.get("state_store")
            hf["cached_pki_secrets"] = data.get("cached_pki_secrets")
            hf["cached_capi_objects"] = data.get("cached_capi_objects")
            hf["cached_manifests"] = data.get("cached_manifests")
            hf["last_backup_time"] = data.get("last_backup_time")
            hf["mode"] = data.get("mode")
            hf["source_mc"] = data.get("source_mc") or data.get("previous_mc")
            hf["target_mc"] = data.get("target_mc")
            hf["dead_mc"] = data.get("dead_mc")
            hf["last_migration_s"] = data.get("migration_seconds") or data.get("failover_seconds")
            hf["last_vip_cutover_s"] = data.get("vip_cutover_seconds")
            hf["last_migration"] = data.get("last_migration")

            if reason == "FailingOver" or (avail == "False" and data.get("mode") == "unplanned_failover"):
                hf["status_state"] = "FAILING OVER"
                if data.get("started_at"):
                    hf["migration_elapsed_s"] = int(max(0, time.time() - float(data["started_at"])))
            elif reason == "Migrating" or (avail == "False" and data.get("mode") == "planned"):
                hf["status_state"] = "MIGRATING"
                if data.get("started_at"):
                    hf["migration_elapsed_s"] = int(max(0, time.time() - float(data["started_at"])))
            elif avail == "True":
                hf["status_state"] = "RUNNING"
            else:
                hf["status_state"] = reason.upper() or "RECONCILING"
    except Exception as exc:
        hf["message"] = str(exc)[:140]
    return hf


def _probe_mc_api(ip, port=6443, timeout=1.2):
    try:
        with socket.create_connection((ip, port), timeout=timeout):
            return True
    except OSError:
        return False


def _probe_etcd_node(mc):
    name = mc["name"]
    base = f"https://{mc['ip']}:{mc['port']}"
    mc_online = _probe_mc_api(mc["ip"], 6443)
    t0 = time.time()
    try:
        st = _http_json(f"{base}/v3/maintenance/status", method="POST", body={}, ctx=_ETCD_CTX, timeout=2.5)
        lat_ms = round((time.time() - t0) * 1000, 1)
        hdr = st.get("header") or {}
        mid = str(hdr.get("member_id", ""))
        leader_id = str(st.get("leader", ""))
        is_leader = bool(leader_id) and leader_id != "0" and mid == leader_id
        is_learner = bool(st.get("isLearner"))
        role = "learner" if is_learner else ("LEADER" if is_leader else ("follower" if leader_id and leader_id != "0" else "no-leader"))
        db_mb = round(int(st.get("dbSize", 0)) / (1024 * 1024), 1)
        in_use_mb = round(int(st.get("dbSizeInUse", 0)) / (1024 * 1024), 1)
        rec = {
            "name": name,
            "member": mc.get("member", ""),
            "ip": mc["ip"],
            "mc_online": mc_online,
            "endpoint": f"{mc['ip']}:{mc['port']}",
            "base": base,
            "state": "UP",
            "role": role,
            "is_leader": is_leader,
            "is_learner": is_learner,
            "db_mb": db_mb,
            "in_use_mb": in_use_mb,
            "raft_term": hdr.get("raft_term"),
            "revision": hdr.get("revision"),
            "latency_ms": lat_ms,
        }
        _ETCD_FAILS[name] = 0
        _ETCD_LAST_OK[name] = rec
        return rec
    except Exception:
        _ETCD_FAILS[name] = _ETCD_FAILS.get(name, 0) + 1
        # If the SNO VM is still ONLINE and this is just a single transient fsync timeout,
        # keep the last known UP state to avoid false Quorum LOST flashes.
        # If the VM was killed (mc_online is False), report DOWN immediately.
        if mc_online and _ETCD_FAILS[name] < 2 and name in _ETCD_LAST_OK:
            prev = dict(_ETCD_LAST_OK[name])
            prev["mc_online"] = mc_online
            return prev
        return {
            "name": name,
            "member": mc.get("member", ""),
            "ip": mc["ip"],
            "mc_online": mc_online,
            "endpoint": f"{mc['ip']}:{mc['port']}",
            "base": base,
            "state": "DOWN",
            "role": "spare" if mc_online else "offline",
            "is_leader": False,
            "is_learner": False,
            "db_mb": None,
            "in_use_mb": None,
            "raft_term": None,
            "revision": None,
            "latency_ms": None,
        }


def poll_etcd():
    if _ETCD_CTX is None:
        return {"quorum": "NO_TLS", "up_voting": 0, "total_voting": 0, "leader": "none", "members": [], "demo_keys": []}

    with concurrent.futures.ThreadPoolExecutor(max_workers=len(ETCD_MCS)) as pool:
        results = list(pool.map(_probe_etcd_node, ETCD_MCS))

    leader_node = next((r for r in results if r["is_leader"]), None)
    any_up = leader_node or next((r for r in results if r["state"] == "UP"), None)

    total_voting = 0
    demo_keys = []
    if any_up:
        try:
            ml = _http_json(f"{any_up['base']}/v3/cluster/member/list", method="POST", body={}, ctx=_ETCD_CTX, timeout=1.3)
            members = ml.get("members") or []
            total_voting = sum(1 for m in members if not m.get("isLearner"))
        except Exception:
            pass
        try:
            # Read demo-app ConfigMap keys directly from etcd (works even while kube-apiserver is failing over!)
            prefix = f"/kubernetes.io/configmaps/{DEMO_NS}/"
            end_prefix = f"/kubernetes.io/configmaps/{DEMO_NS}0"
            kv = _http_json(
                f"{any_up['base']}/v3/kv/range",
                method="POST",
                body={
                    "key": base64.b64encode(prefix.encode()).decode(),
                    "range_end": base64.b64encode(end_prefix.encode()).decode(),
                    "keys_only": True,
                },
                ctx=_ETCD_CTX,
                timeout=1.3,
            )
            for item in kv.get("kvs") or []:
                k = base64.b64decode(item["key"]).decode("utf-8", errors="replace")
                short = k.rsplit("/", 1)[-1]
                if short in ("kube-root-ca.crt", "openshift-service-ca.crt", "hcp-demo-dashboard-code"):
                    continue
                demo_keys.append(
                    {
                        "key": k,
                        "name": short,
                        "mod_revision": item.get("mod_revision"),
                        "create_revision": item.get("create_revision"),
                        "version": item.get("version"),
                    }
                )
            demo_keys.sort(key=lambda x: int(x.get("mod_revision") or 0), reverse=True)
        except Exception:
            pass

    up_voting = sum(1 for r in results if r["state"] == "UP" and not r["is_learner"])
    needed = (total_voting // 2) + 1 if total_voting else 2
    if total_voting and up_voting >= needed and leader_node:
        quorum = "HEALTHY" if up_voting == total_voting else "DEGRADED (QUORUM OK)"
    else:
        quorum = "LOST"

    return {
        "quorum": quorum,
        "up_voting": up_voting,
        "total_voting": total_voting,
        "leader": leader_node["name"] if leader_node else "none",
        "raft_term": (leader_node or any_up or {}).get("raft_term"),
        "revision": (leader_node or any_up or {}).get("revision"),
        "members": [{k: v for k, v in r.items() if k != "base"} for r in results],
        "demo_keys": demo_keys,
    }


def poll_k8s():
    global _K8S_DOWN_SINCE, _K8S_CONSEC_FAILS, _LAST_K8S_PODS, _LAST_PROOF_CMS
    host = os.environ.get("KUBERNETES_SERVICE_HOST")
    port = os.environ.get("KUBERNETES_SERVICE_PORT", "443")
    if not host or not os.path.exists(_K8S_TOKEN_PATH):
        return {"reachable": False, "outage_s": 0.0, "last_outage_s": 0.0, "pods": [], "proof_cms": [], "error": "no in-cluster token"}

    token = open(_K8S_TOKEN_PATH).read().strip()
    hdrs = {"Authorization": f"Bearer {token}"}
    base = f"https://{host}:{port}"
    try:
        pods_res = _http_json(
            f"{base}/api/v1/namespaces/{DEMO_NS}/pods?labelSelector=app%3Dhcp-demo-web",
            headers=hdrs,
            ctx=_K8S_CTX,
            timeout=3.5,
        )
        cms_res = _http_json(
            f"{base}/api/v1/namespaces/{DEMO_NS}/configmaps",
            headers=hdrs,
            ctx=_K8S_CTX,
            timeout=3.5,
        )
        pods = []
        for p in pods_res.get("items") or []:
            cs = (p.get("status") or {}).get("containerStatuses") or [{}]
            pods.append(
                {
                    "name": p["metadata"]["name"],
                    "node": (p.get("spec") or {}).get("nodeName", "-"),
                    "ip": (p.get("status") or {}).get("podIP", "-"),
                    "phase": (p.get("status") or {}).get("phase", "-"),
                    "ready": bool(cs[0].get("ready")),
                    "restarts": int(cs[0].get("restartCount", 0)),
                }
            )
        proof_cms = []
        for cm in cms_res.get("items") or []:
            cname = cm["metadata"]["name"]
            if cname in ("kube-root-ca.crt", "openshift-service-ca.crt", "hcp-demo-dashboard-code"):
                continue
            proof_cms.append(
                {
                    "name": cname,
                    "created": cm["metadata"].get("creationTimestamp", ""),
                    "data": cm.get("data") or {},
                }
            )
        proof_cms.sort(key=lambda x: x["created"], reverse=True)

        last_outage = STATE["k8s"]["last_outage_s"]
        if _K8S_DOWN_SINCE is not None and _K8S_CONSEC_FAILS >= 2:
            last_outage = round(time.time() - _K8S_DOWN_SINCE, 1)
        _K8S_DOWN_SINCE = None
        _K8S_CONSEC_FAILS = 0
        _LAST_K8S_PODS = pods
        _LAST_PROOF_CMS = proof_cms
        return {
            "reachable": True,
            "outage_s": 0.0,
            "last_outage_s": last_outage,
            "pods": pods,
            "proof_cms": proof_cms,
            "error": None,
        }
    except Exception as exc:
        now = time.time()
        _K8S_CONSEC_FAILS += 1
        if _K8S_DOWN_SINCE is None:
            _K8S_DOWN_SINCE = now
        # Ignore a single transient slow response (e.g. brief etcd fsync jitter on nested SNO VMs);
        # require 2 consecutive failures before flagging an active control-plane outage.
        if _K8S_CONSEC_FAILS < 2:
            return {
                "reachable": True,
                "outage_s": 0.0,
                "last_outage_s": STATE["k8s"]["last_outage_s"],
                "pods": _LAST_K8S_PODS,
                "proof_cms": _LAST_PROOF_CMS,
                "error": None,
            }
        return {
            "reachable": False,
            "outage_s": round(now - _K8S_DOWN_SINCE, 1),
            "last_outage_s": STATE["k8s"]["last_outage_s"],
            "pods": _LAST_K8S_PODS,
            "proof_cms": _LAST_PROOF_CMS,
            "error": str(exc)[:140],
        }


def collector_loop():
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        while True:
            t0 = time.time()
            f_hf = pool.submit(poll_hyperfleet)
            f_etcd = pool.submit(poll_etcd)
            f_k8s = pool.submit(poll_k8s)
            hf = f_hf.result()
            et = f_etcd.result()
            k8 = f_k8s.result()
            with LOCK:
                STATE["updated_at"] = datetime.datetime.utcnow().strftime("%H:%M:%S UTC")
                STATE["uptime_s"] = int(time.time() - START_TS)
                STATE["requests_served"] = REQ_COUNT
                STATE["hyperfleet"] = hf
                STATE["etcd"] = et
                STATE["k8s"] = k8
            elapsed = time.time() - t0
            time.sleep(max(0.2, POLL_INTERVAL - elapsed))


HTML_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>HyperFleet Multi-Cluster HCP — Live Mission Control</title>
<style>
  :root {
    --bg: #0b0f17;
    --card: #131a26;
    --border: #233044;
    --text: #e6edf7;
    --muted: #8b9bb4;
    --red: #ee0000;
    --green: #22c55e;
    --amber: #f59e0b;
    --blue: #38bdf8;
    --purple: #a78bfa;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body {
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    background: var(--bg); color: var(--text); padding: 18px 22px; line-height: 1.4;
  }
  .topbar {
    display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between;
    gap: 12px; border-bottom: 2px solid var(--red); padding-bottom: 12px; margin-bottom: 18px;
  }
  .brand { display: flex; align-items: center; gap: 12px; }
  .dot { width: 14px; height: 14px; border-radius: 50%; background: var(--green); box-shadow: 0 0 12px var(--green); animation: pulse 1.6s infinite; }
  .brand h1 { font-size: 1.35rem; font-weight: 700; letter-spacing: 0.2px; }
  .brand span { color: var(--muted); font-size: 0.9rem; font-weight: 400; }
  .dataplane-pill {
    display: flex; gap: 14px; align-items: center; background: #0f2419; border: 1px solid #1e5638;
    padding: 7px 14px; border-radius: 999px; font-size: 0.88rem; font-family: ui-monospace, SFMono-Regular, monospace;
  }
  .dataplane-pill strong { color: var(--green); }
  .grid-top { display: grid; grid-template-columns: 1.25fr 1fr; gap: 16px; margin-bottom: 16px; }
  @media (max-width: 980px) { .grid-top { grid-template-columns: 1fr; } }
  .card {
    background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 16px 18px;
  }
  .card-hdr {
    display: flex; justify-content: space-between; align-items: center; margin-bottom: 12px;
  }
  .card-title { font-size: 0.85rem; text-transform: uppercase; letter-spacing: 1px; color: var(--muted); font-weight: 700; }
  .badge {
    display: inline-flex; align-items: center; gap: 6px; padding: 4px 11px; border-radius: 999px;
    font-size: 0.8rem; font-weight: 700; letter-spacing: 0.4px; text-transform: uppercase;
  }
  .b-green { background: rgba(34,197,94,0.16); color: #4ade80; border: 1px solid rgba(34,197,94,0.45); }
  .b-amber { background: rgba(245,158,11,0.18); color: #fbbf24; border: 1px solid rgba(245,158,11,0.5); animation: pulse 1.1s infinite; }
  .b-red { background: rgba(239,68,68,0.2); color: #f87171; border: 1px solid rgba(239,68,68,0.55); animation: pulse 0.9s infinite; }
  .b-blue { background: rgba(56,189,248,0.16); color: #7dd3fc; border: 1px solid rgba(56,189,248,0.45); }
  .b-muted { background: rgba(139,155,180,0.12); color: var(--muted); border: 1px solid var(--border); }
  .hcp-hero { display: flex; flex-wrap: wrap; gap: 18px; align-items: center; justify-content: space-between; }
  .hf-flow { display: grid; grid-template-columns: 1fr auto 1fr; gap: 12px; align-items: stretch; margin-top: 4px; }
  .hf-stage { background: #0d131d; border: 1px solid var(--border); border-radius: 10px; padding: 11px 14px; display: flex; flex-direction: column; gap: 6px; }
  .hf-stage-hdr { display: flex; justify-content: space-between; align-items: center; border-bottom: 1px solid rgba(35,48,68,0.7); padding-bottom: 5px; margin-bottom: 2px; }
  .hf-lbl { font-size: 0.72rem; color: var(--muted); text-transform: uppercase; letter-spacing: 0.7px; font-weight: 700; }
  .hf-gen { font-size: 0.74rem; color: var(--muted); font-family: ui-monospace, monospace; }
  .hf-kv { display: flex; justify-content: space-between; align-items: baseline; gap: 10px; font-size: 0.84rem; }
  .hf-k { color: var(--muted); }
  .hf-v { font-family: ui-monospace, monospace; font-weight: 700; color: var(--text); text-align: right; }
  .hf-v.big { font-size: 1.35rem; font-weight: 800; }
  .hf-v.blue { color: var(--blue); }
  .hf-v.green { color: #4ade80; }
  .hf-arrow { display: flex; flex-direction: column; justify-content: center; text-align: center; padding: 0 4px; }
  .hf-arrow-line { font-size: 1.1rem; font-weight: 800; color: var(--green); letter-spacing: 1px; white-space: nowrap; }
  .hf-arrow-line.warn { color: var(--amber); animation: pulse 1s infinite; }
  .hf-arrow-line.err { color: #f87171; animation: pulse 0.8s infinite; }
  .hf-arrow-sub { font-size: 0.7rem; color: var(--muted); font-family: ui-monospace, monospace; margin-top: 3px; }
  .mc-big { font-size: 2.15rem; font-weight: 800; color: var(--blue); font-family: ui-monospace, monospace; line-height: 1.15; }
  .meta-row { display: flex; flex-wrap: wrap; gap: 16px; margin-top: 10px; font-size: 0.88rem; color: var(--muted); }
  .meta-row code { color: var(--text); background: #0d131d; padding: 2px 6px; border-radius: 5px; }
  .mc-grid { display: grid; grid-template-columns: repeat(4, 1fr); gap: 14px; margin-bottom: 16px; }
  @media (max-width: 980px) { .mc-grid { grid-template-columns: repeat(2, 1fr); } }
  .mc-card {
    background: var(--card); border: 1.5px solid var(--border); border-radius: 12px; padding: 14px 15px;
    transition: border-color 0.25s, box-shadow 0.25s;
  }
  .mc-card.is-hcp { border-color: var(--blue); box-shadow: 0 0 18px rgba(56,189,248,0.18); }
  .mc-card.is-down { border-color: rgba(239,68,68,0.45); opacity: 0.72; }
  .mc-card.is-leader { border-color: var(--green); }
  .mc-card.is-hcp.is-leader { border-color: var(--blue); box-shadow: 0 0 18px rgba(34,197,94,0.22); }
  .mc-name { font-size: 1.25rem; font-weight: 800; font-family: ui-monospace, monospace; }
  .mc-ip { font-size: 0.78rem; color: var(--muted); font-family: ui-monospace, monospace; margin-bottom: 10px; }
  .mc-badges { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 10px; min-height: 26px; }
  .mc-stats { font-size: 0.8rem; color: var(--muted); font-family: ui-monospace, monospace; display: flex; justify-content: space-between; }
  .grid-bottom { display: grid; grid-template-columns: 1.35fr 1fr; gap: 16px; }
  @media (max-width: 980px) { .grid-bottom { grid-template-columns: 1fr; } }
  table { width: 100%; border-collapse: collapse; font-size: 0.85rem; }
  th { text-align: left; color: var(--muted); font-weight: 600; padding: 6px 8px; border-bottom: 1px solid var(--border); font-size: 0.76rem; text-transform: uppercase; }
  td { padding: 7px 8px; border-bottom: 1px solid rgba(35,48,68,0.55); font-family: ui-monospace, monospace; vertical-align: top; }
  .kv-pill { display: inline-block; background: #0d131d; border: 1px solid var(--border); border-radius: 5px; padding: 1px 6px; margin: 1px 4px 1px 0; font-size: 0.78rem; color: #cbd5e1; }
  .empty { color: var(--muted); font-style: italic; padding: 14px 4px; font-size: 0.86rem; }
  .banner-warn {
    background: rgba(245,158,11,0.14); border: 1px solid rgba(245,158,11,0.5); color: #fcd34d;
    padding: 8px 12px; border-radius: 8px; margin-bottom: 10px; font-size: 0.85rem; font-weight: 600;
  }
  @keyframes pulse { 0%, 100% { opacity: 1; } 50% { opacity: 0.55; } }
</style>
</head>
<body>
  <div class="topbar">
    <div class="brand">
      <div class="dot" id="liveDot"></div>
      <h1>HyperFleet Multi-Cluster HCP <span>— Live Mission Control (running inside hcp-live-mig)</span></h1>
    </div>
    <div class="dataplane-pill">
      <span>DATA PLANE: <strong>LIVE</strong></span>
      <span>Uptime: <strong id="uptime">0s</strong></span>
      <span>Pod: <strong id="podName">-</strong></span>
      <span>Clock: <strong id="clock">-</strong></span>
    </div>
  </div>

  <div class="grid-top">
    <div class="card">
      <div class="card-hdr">
        <div class="card-title">HyperFleet · Intent &amp; Observed Store (PostgreSQL)</div>
        <span class="badge b-muted" id="hfBadge">LOADING</span>
      </div>
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;font-size:0.82rem;color:var(--muted);font-family:ui-monospace,monospace;">
        <span>Cluster: <strong style="color:var(--text);font-size:0.94rem;" id="hfClusterName">hcp-live-mig</strong></span>
        <span>ID: <code id="hfClusterId">-</code></span>
      </div>
      <div class="hf-flow">
        <div class="hf-stage">
          <div class="hf-stage-hdr">
            <span class="hf-lbl">Intent (Spec)</span>
            <span class="hf-gen">gen <strong id="gen" style="color:var(--text);">-</strong></span>
          </div>
          <div class="hf-kv"><span class="hf-k">Management Cluster</span><span class="hf-v big" id="desiredMc">-</span></div>
          <div class="hf-kv"><span class="hf-k">Front-door VIP</span><span class="hf-v" id="desiredVip">-</span></div>
          <div class="hf-kv"><span class="hf-k">Etcd Mode</span><span class="hf-v" id="etcdMode">-</span></div>
          <div class="hf-kv"><span class="hf-k">Etcd Fleet</span><span class="hf-v" id="etcdFleet">-</span></div>
        </div>
        <div class="hf-arrow">
          <div class="hf-arrow-line" id="hfArrow">───▶</div>
          <div class="hf-arrow-sub" id="hfArrowSub">hypershift</div>
        </div>
        <div class="hf-stage">
          <div class="hf-stage-hdr">
            <span class="hf-lbl">Observed (Status)</span>
            <span class="hf-gen">gen <strong id="obsGen" style="color:var(--text);">-</strong></span>
          </div>
          <div class="hf-kv"><span class="hf-k">Active MC</span><span class="hf-v big blue" id="activeMc">-</span></div>
          <div class="hf-kv"><span class="hf-k">Front-door VIP</span><span class="hf-v" id="observedVip">-</span></div>
          <div class="hf-kv"><span class="hf-k">Etcd Endpoint</span><span class="hf-v" id="observedEtcd">-</span></div>
          <div class="hf-kv"><span class="hf-k">HCP Metadata DB</span><span class="hf-v" id="snapSummary">-</span></div>
        </div>
      </div>
      <div id="migFooter" style="display:flex;justify-content:space-between;align-items:center;margin-top:9px;padding-top:7px;border-top:1px solid rgba(35,48,68,0.65);font-size:0.8rem;color:var(--muted);font-family:ui-monospace,monospace;">
        <span id="migElapsed" style="display:none;color:#fbbf24;font-weight:700;"></span>
        <span id="lastMigText" style="margin-left:auto;">Last Live Migration: <strong style="color:var(--text);">—</strong></span>
      </div>
    </div>

    <div class="card">
      <div class="card-hdr">
        <div class="card-title">External Etcd Quorum (Unmanaged)</div>
        <span class="badge b-muted" id="quorumBadge">CHECKING</span>
      </div>
      <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:8px;font-size:0.84rem;color:var(--muted);font-family:ui-monospace,monospace;">
        <span>Leader: <strong style="color:#4ade80;font-size:1rem;" id="etcdLeader">-</strong></span>
        <span>Voting: <strong style="color:var(--text);" id="etcdVotes">- / -</strong></span>
        <span>Term: <strong style="color:var(--text);" id="raftTerm">-</strong></span>
      </div>
      <table>
        <thead>
          <tr><th>Node</th><th>Endpoint</th><th>State</th><th>Role</th><th>DB</th></tr>
        </thead>
        <tbody id="etcdBody"><tr><td colspan="5" class="empty">Polling etcd...</td></tr></tbody>
      </table>
      <div style="display:flex;justify-content:space-between;margin-top:8px;font-size:0.78rem;color:var(--muted);font-family:ui-monospace,monospace;">
        <span>Revision: <code id="etcdRev">-</code></span>
        <span>K8s API: <strong id="k8sStatus">-</strong></span>
      </div>
    </div>
  </div>

  <div style="font-size:0.78rem;text-transform:uppercase;letter-spacing:1px;color:var(--muted);font-weight:700;margin:2px 0 8px 2px;">Management Clusters (4 × 1-Node OpenShift SNO)</div>
  <div class="mc-grid" id="mcGrid"></div>

  <div class="grid-bottom">
    <div class="card">
      <div class="card-hdr">
        <div class="card-title">Live K8s ConfigMaps in Etcd (Cluster State · RPO = 0)</div>
        <span class="badge b-blue" id="proofCount">0 PROOFS</span>
      </div>
      <div id="apiWarn" class="banner-warn" style="display:none;"></div>
      <table>
        <thead>
          <tr><th>ConfigMap (Etcd Key)</th><th>Etcd Rev</th><th>Milestone / Event</th><th>Time</th></tr>
        </thead>
        <tbody id="proofBody"><tr><td colspan="4" class="empty">Waiting for proof ConfigMaps (create in demo-app)...</td></tr></tbody>
      </table>
    </div>

    <div class="card">
      <div class="card-hdr">
        <div class="card-title">Live Data Plane Pods (demo-app / hcp-demo-web)</div>
        <span class="badge b-green" id="podCount">0 PODS</span>
      </div>
      <table>
        <thead>
          <tr><th>Pod</th><th>Worker Node</th><th>Restarts</th><th>State</th></tr>
        </thead>
        <tbody id="podBody"><tr><td colspan="4" class="empty">Loading pods...</td></tr></tbody>
      </table>
      <div style="margin-top:12px;font-size:0.78rem;color:var(--muted);">
        Served directly from <code>hcp-live-mig</code> worker VMs on OpenShift Virtualization. Even if the active Management Cluster is hard-killed, this dashboard keeps ticking without dropping a single request.
      </div>
    </div>
  </div>

<script>
function fmtUptime(s) {
  const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), sec = s % 60;
  return h ? `${h}h ${m}m ${sec}s` : (m ? `${m}m ${sec}s` : `${sec}s`);
}
function esc(s) {
  return String(s == null ? '' : s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}
async function refresh() {
  try {
    const res = await fetch('/api/state', {cache: 'no-store'});
    const d = await res.json();
    document.getElementById('uptime').textContent = fmtUptime(d.uptime_s || 0);
    document.getElementById('podName').textContent = d.pod_name || '-';
    document.getElementById('clock').textContent = d.updated_at || '-';

    // HyperFleet panel (Intent -> Adapter -> Reality)
    const hf = d.hyperfleet || {};
    const hfBadge = document.getElementById('hfBadge');
    const hfArrow = document.getElementById('hfArrow');
    const hfArrowSub = document.getElementById('hfArrowSub');
    const inSync = hf.status_state === 'RUNNING' && hf.desired_mc && hf.desired_mc === hf.active_mc && hf.generation === hf.observed_generation;
    const isMig = hf.status_state === 'MIGRATING';
    const isFail = hf.status_state === 'FAILING OVER';
    const elStr = hf.migration_elapsed_s != null ? ` · ${hf.migration_elapsed_s}s` : '';
    let stText = inSync ? 'IN SYNC' : (hf.status_state || 'UNKNOWN');
    if (isMig && hf.source_mc && hf.target_mc) stText = `MIGRATING ${hf.source_mc} → ${hf.target_mc}${elStr}`;
    if (isFail && hf.dead_mc && hf.target_mc) stText = `DISASTER FAILOVER ${hf.dead_mc} → ${hf.target_mc}${elStr}`;
    hfBadge.textContent = stText;
    hfBadge.className = 'badge ' + (inSync ? 'b-green' : (isMig ? 'b-amber' : 'b-red'));
    hfArrow.textContent = inSync ? '── ✓ ──▶' : (isMig ? '── ⚡ ──▶' : '── 🔥 ──▶');
    hfArrow.className = 'hf-arrow-line' + (inSync ? '' : (isMig ? ' warn' : ' err'));
    hfArrowSub.textContent = (hf.adapter || 'hypershift') + (inSync ? ' · reconciled' : (hf.migration_elapsed_s != null ? ` · ${hf.migration_elapsed_s}s` : ' · reconciling'));
    document.getElementById('hfClusterName').textContent = hf.cluster_name || 'hcp-live-mig';
    document.getElementById('hfClusterId').textContent = hf.cluster_id || '-';
    document.getElementById('activeMc').textContent = hf.active_mc || '-';
    document.getElementById('desiredMc').textContent = hf.desired_mc || '-';
    document.getElementById('desiredVip').textContent = hf.frontdoor_vip || '-';
    document.getElementById('observedVip').textContent = hf.observed_vip || '-';
    document.getElementById('etcdMode').textContent = hf.etcd_mgmt_type || '-';
    const fl = hf.etcd_fleet || [];
    if (fl.length > 1) {
      const prefix = fl[0].split('.').slice(0, 3).join('.') + '.';
      const port = fl[0].includes(':') ? ':' + fl[0].split(':')[1] : '';
      const sameNet = fl.every(e => e.startsWith(prefix) && (!port || e.endsWith(port)));
      document.getElementById('etcdFleet').textContent = sameNet
        ? prefix + fl.map(e => e.slice(prefix.length).split(':')[0]).join(',.') + port
        : fl.join(', ');
    } else {
      document.getElementById('etcdFleet').textContent = fl[0] || '-';
    }
    document.getElementById('observedEtcd').textContent = hf.observed_etcd_endpoint || '-';
    document.getElementById('gen').textContent = hf.generation != null ? hf.generation : '-';
    document.getElementById('obsGen').textContent = hf.observed_generation != null ? hf.observed_generation : '-';
    if (hf.cached_pki_secrets != null) {
      document.getElementById('snapSummary').textContent = `${hf.cached_pki_secrets} PKI · ${hf.cached_capi_objects} CAPI · ${hf.cached_manifests || 2} CRs`;
    } else {
      document.getElementById('snapSummary').textContent = 'Syncing...';
    }
    const me = document.getElementById('migElapsed');
    if ((isMig || isFail) && hf.migration_elapsed_s != null) {
      me.style.display = 'inline';
      me.style.color = isFail ? '#f87171' : '#fbbf24';
      me.textContent = `${isFail ? 'Failover' : 'Migration'} elapsed: ${hf.migration_elapsed_s}s`;
    } else {
      me.style.display = 'none';
    }
    const lm = hf.last_migration;
    const lmEl = document.getElementById('lastMigText');
    if (lm && lm.from_mc && lm.to_mc) {
      const lbl = lm.mode === 'unplanned_failover' ? 'Last Disaster Failover' : 'Last Live Migration';
      lmEl.innerHTML = `${lbl}: <strong style="color:var(--text);">${esc(lm.from_mc)} → ${esc(lm.to_mc)}</strong> · <strong style="color:#4ade80;">${esc(lm.total_s)}s</strong> (VIP ${esc(lm.vip_s)}s)`;
    } else {
      lmEl.innerHTML = 'Last Live Migration: <strong style="color:var(--text);">—</strong>';
    }

    // Etcd panel
    const et = d.etcd || {};
    const qb = document.getElementById('quorumBadge');
    qb.textContent = et.quorum || 'UNKNOWN';
    qb.className = 'badge ' + (et.quorum === 'HEALTHY' ? 'b-green' : (String(et.quorum).startsWith('DEGRADED') ? 'b-amber' : 'b-red'));
    document.getElementById('etcdLeader').textContent = et.leader || 'none';
    document.getElementById('etcdVotes').textContent = `${et.up_voting || 0} / ${et.total_voting || '?'}`;
    document.getElementById('raftTerm').textContent = et.raft_term || '-';
    document.getElementById('etcdRev').textContent = et.revision || '-';

    // K8s status
    const k8 = d.k8s || {};
    const ks = document.getElementById('k8sStatus');
    const warn = document.getElementById('apiWarn');
    if (k8.reachable) {
      ks.textContent = k8.last_outage_s > 0 ? `CONNECTED (last failover: ${k8.last_outage_s}s)` : 'CONNECTED';
      ks.style.color = '#4ade80';
      warn.style.display = 'none';
    } else {
      ks.textContent = `RECONNECTING (${k8.outage_s}s)`;
      ks.style.color = '#fbbf24';
      warn.style.display = 'block';
      warn.textContent = `Control-plane failover in progress — kube-apiserver unreachable for ${k8.outage_s}s. Data plane stays LIVE and raw etcd keys below continue streaming directly from surviving quorum!`;
    }

    // Etcd member table inside the Etcd tile
    const etcdBody = document.getElementById('etcdBody');
    etcdBody.innerHTML = (et.members || []).map(m => {
      const isUp = m.state === 'UP';
      const stCls = isUp ? 'color:#4ade80;font-weight:700;' : 'color:#f87171;font-weight:700;';
      const roleCls = m.is_leader ? 'color:#4ade80;font-weight:800;' : 'color:var(--muted);';
      return `<tr>
        <td style="font-weight:700;">${esc(m.name)} <span style="color:var(--muted);font-weight:400;">(${esc(m.member)})</span></td>
        <td style="color:var(--muted);">${esc(m.endpoint)}</td>
        <td style="${stCls}">${esc(m.state)}</td>
        <td style="${roleCls}">${esc(m.role)}</td>
        <td style="color:var(--muted);">${m.db_mb != null ? m.db_mb + ' MB' : '—'}</td>
      </tr>`;
    }).join('');

    // 4 SNO Management Cluster cards (cluster identity, IP, online/offline, workloads)
    const grid = document.getElementById('mcGrid');
    grid.innerHTML = (et.members || []).map(m => {
      const isHcp = hf.active_mc === m.name;
      const isTarget = (hf.status_state === 'MIGRATING' || hf.status_state === 'FAILING OVER') && hf.target_mc === m.name;
      const online = m.mc_online !== false;
      const etcdUp = m.state === 'UP';
      const cls = ['mc-card', isHcp ? 'is-hcp' : '', !online ? 'is-down' : ''].join(' ');
      let workloads = '';
      if (online) {
        workloads += '<span class="badge b-green">HyperShift</span>';
        workloads += etcdUp
          ? `<span class="badge b-green">etcd (${esc(m.member)})</span>`
          : `<span class="badge b-muted">etcd (${esc(m.member)} · spare)</span>`;
        if (isHcp && hf.status_state === 'RUNNING') workloads += '<span class="badge b-blue">HCP: hcp-live-mig</span>';
        else if (isTarget) workloads += '<span class="badge b-amber">HCP TARGET</span>';
      } else {
        workloads += '<span class="badge b-red">VM STOPPED / UNREACHABLE</span>';
      }
      return `<div class="${cls}">
        <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:2px;">
          <div class="mc-name">${esc(m.name)}</div>
          <span class="badge ${online ? 'b-green' : 'b-red'}">${online ? 'ONLINE' : 'OFFLINE'}</span>
        </div>
        <div class="mc-ip">1-node OpenShift (SNO) · ${esc(m.ip || m.endpoint.split(':')[0])}</div>
        <div class="mc-badges" style="margin-bottom:0;">${workloads}</div>
      </div>`;
    }).join('');

    // Proof ConfigMaps + raw etcd keys merged
    const cmMap = {};
    (k8.proof_cms || []).forEach(c => { cmMap[c.name] = c; });
    const etKeys = et.demo_keys || [];
    const seen = new Set();
    const rows = [];
    etKeys.forEach(k => {
      seen.add(k.name);
      rows.push({ name: k.name, rev: k.mod_revision, data: (cmMap[k.name] || {}).data || null });
    });
    (k8.proof_cms || []).forEach(c => {
      if (!seen.has(c.name)) rows.push({ name: c.name, rev: '—', data: c.data });
    });
    document.getElementById('proofCount').textContent = `${rows.length} PROOF${rows.length === 1 ? '' : 'S'}`;
    const pb = document.getElementById('proofBody');
    if (!rows.length) {
      pb.innerHTML = '<tr><td colspan="4" class="empty">No proof ConfigMaps yet — run Demo 1 (step1-before-etcd-kill) to see live etcd writes appear here!</td></tr>';
    } else {
      rows.sort((a, b) => Number(a.rev || 0) - Number(b.rev || 0));
      pb.innerHTML = rows.map(r => {
        let desc = '<span style="color:var(--muted)">(encrypted in etcd — awaiting K8s API)</span>';
        let ts = '—';
        if (r.data) {
          if (r.data.time) ts = esc(r.data.time);
          else if (r.data.ts) ts = esc(String(r.data.ts).replace(/.*T/, '').replace(/[+-]\d\d:\d\d$|Z$/, ''));
          if (r.data.stage || r.data.event) {
            const stg = r.data.stage ? `<span class="badge b-blue" style="font-size:0.7rem;padding:2px 7px;margin-right:6px;">${esc(r.data.stage)}</span>` : '';
            const evt = r.data.event ? `<span style="font-family:-apple-system,sans-serif;color:var(--text);">${esc(r.data.event)}</span>` : '';
            desc = stg + evt;
          } else {
            desc = Object.entries(r.data).filter(([k]) => k !== 'ts' && k !== 'time').map(([k, v]) => `<span class="kv-pill">${esc(k)}=${esc(v)}</span>`).join('');
          }
        }
        return `<tr><td style="color:#7dd3fc;font-weight:700;">${esc(r.name)}</td><td style="color:var(--muted);">${esc(r.rev)}</td><td>${desc}</td><td style="color:var(--muted);white-space:nowrap;">${ts}</td></tr>`;
      }).join('');
    }

    // Pods table
    const pods = k8.pods || [];
    document.getElementById('podCount').textContent = `${pods.length} POD${pods.length === 1 ? '' : 'S'}`;
    const podBody = document.getElementById('podBody');
    podBody.innerHTML = pods.map(p => `<tr>
      <td>${esc(p.name)}</td>
      <td style="color:var(--muted);">${esc(p.node)}</td>
      <td style="color:${p.restarts === 0 ? '#4ade80' : '#f87171'};font-weight:700;">${p.restarts}</td>
      <td><span class="badge ${p.ready ? 'b-green' : 'b-amber'}">${p.ready ? 'READY' : esc(p.phase)}</span></td>
    </tr>`).join('') || '<tr><td colspan="4" class="empty">No pods reported</td></tr>';
  } catch (e) {
    console.error(e);
  }
}
refresh();
setInterval(refresh, 1000);
</script>
</body>
</html>
"""


class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        return  # quiet access logs

    def do_GET(self):
        global REQ_COUNT
        REQ_COUNT += 1
        if self.path.startswith("/api/state"):
            with LOCK:
                payload = json.dumps(STATE).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(payload)
        elif self.path.startswith("/healthz"):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")
        else:
            body = HTML_PAGE.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)


class ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


if __name__ == "__main__":
    t = threading.Thread(target=collector_loop, daemon=True)
    t.start()
    print(f"[hcp-demo-dashboard] Listening on :{PORT} (pod={POD_NAME}, node={NODE_NAME})", flush=True)
    ThreadedHTTPServer(("0.0.0.0", PORT), Handler).serve_forever()
