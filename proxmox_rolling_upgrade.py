#!/usr/bin/env python3
"""
proxmox_rolling_upgrade.py — Ceph-aware rolling upgrade of a Proxmox VE cluster.

For each host in the cluster (in order):
  1. Verify cluster quorum and Ceph HEALTH_OK.
  2. Plan migrations to fully evacuate the host, balancing VMs across the
     remaining nodes by memory headroom.
  3. Execute the migrations (live for running QEMU VMs, restart-mode for
     running LXC containers, offline for stopped guests).
  4. Set Ceph 'noout' (+ 'norebalance') so the reboot does not trigger
     rebalancing, then run apt dist-upgrade over SSH (covers PVE + Ceph
     packages) and reboot the node.
  5. Wait for the node to come back, wait for all OSDs to be up, clear the
     Ceph flags, and wait for HEALTH_OK before touching the next host.

After every host has been upgraded and rebooted, all guests are migrated
back to their original nodes (recorded in the state file at the start).

Dry-run mode (--dry-run) simulates the entire sequence — including the
cascading placement decisions and the final restore — and prints the full
plan without changing anything.

Dependencies: python3, requests, pyyaml (config may also be plain JSON).
"""

import argparse
import json
import os
import shlex
import subprocess
import sys
import time
from datetime import datetime, timezone

try:
    import requests
except ImportError:
    sys.exit("error: the 'requests' package is required (pip install requests)")

DEFAULT_STATE_FILE = "upgrade-state.json"

# --------------------------------------------------------------------------
# Logging
# --------------------------------------------------------------------------

DRY_RUN = False


def _ts():
    return datetime.now().strftime("%H:%M:%S")


def info(msg):
    print(f"[{_ts()}] {msg}", flush=True)


def warn(msg):
    print(f"[{_ts()}] WARNING: {msg}", flush=True)


def err(msg):
    print(f"[{_ts()}] ERROR: {msg}", file=sys.stderr, flush=True)


def action(msg):
    """Log an action; prefix with DRY-RUN marker when simulating."""
    prefix = "[DRY-RUN] Would " if DRY_RUN else ""
    if DRY_RUN:
        print(f"[{_ts()}] {prefix}{msg[0].lower()}{msg[1:]}", flush=True)
    else:
        print(f"[{_ts()}] {msg}", flush=True)


def human_mem(nbytes):
    if nbytes >= 1 << 30:
        return f"{nbytes / (1 << 30):.1f}G"
    return f"{nbytes / (1 << 20):.0f}M"


class Fatal(Exception):
    pass


# --------------------------------------------------------------------------
# Config
# --------------------------------------------------------------------------

def load_config(path):
    with open(path) as fh:
        text = fh.read()
    if path.endswith(".json"):
        cfg = json.loads(text)
    else:
        try:
            import yaml
        except ImportError:
            try:
                cfg = json.loads(text)
            except json.JSONDecodeError:
                raise Fatal("pyyaml is not installed and the config is not valid JSON "
                            "(pip install pyyaml)")
        else:
            cfg = yaml.safe_load(text)
    for section in ("cluster",):
        if section not in cfg:
            raise Fatal(f"config is missing required section '{section}'")
    cluster = cfg["cluster"]
    if not cluster.get("api_hosts"):
        raise Fatal("config: cluster.api_hosts must list at least one API endpoint")
    if not cluster.get("token_secret") and not cluster.get("password"):
        raise Fatal("config: provide cluster.token_user/token_name/token_secret "
                    "(preferred) or cluster.username/password")
    cfg.setdefault("ssh", {})
    cfg.setdefault("options", {})
    opts = cfg["options"]
    opts.setdefault("migrate_timeout", 3600)
    opts.setdefault("reboot_timeout", 1800)
    opts.setdefault("ceph_timeout", 3600)
    opts.setdefault("poll_interval", 10)
    opts.setdefault("settle_seconds", 30)
    opts.setdefault("mem_target_pct", 0.85)
    opts.setdefault("with_local_disks", False)
    opts.setdefault("allow_lxc_restart_migration", True)
    opts.setdefault("exclude_vms", [])
    opts.setdefault("maintenance_order", [])
    opts.setdefault("upgrade_command",
                    "apt-get update && "
                    "DEBIAN_FRONTEND=noninteractive apt-get -y "
                    "-o 'Dpkg::Options::=--force-confdef' "
                    "-o 'Dpkg::Options::=--force-confold' dist-upgrade")
    return cfg


# --------------------------------------------------------------------------
# Proxmox API client
# --------------------------------------------------------------------------

class PveApi:
    """Minimal Proxmox VE REST client with API-host failover.

    Failover matters here: the node serving the API may be the one we are
    rebooting, so every request retries across all configured api_hosts.
    """

    def __init__(self, cluster_cfg):
        self.hosts = list(cluster_cfg["api_hosts"])
        self.port = cluster_cfg.get("api_port", 8006)
        self.verify = cluster_cfg.get("verify_ssl", True)
        self.session = requests.Session()
        if not self.verify:
            import urllib3
            urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        if cluster_cfg.get("token_secret"):
            user = cluster_cfg.get("token_user", "root@pam")
            name = cluster_cfg.get("token_name")
            if not name:
                raise Fatal("config: cluster.token_name is required with token_secret")
            self.session.headers["Authorization"] = (
                f"PVEAPIToken={user}!{name}={cluster_cfg['token_secret']}"
            )
            self._password_auth = None
        else:
            self._password_auth = (cluster_cfg.get("username", "root@pam"),
                                   cluster_cfg["password"])
            self._ticket_host = None

    def _login(self, host):
        user, password = self._password_auth
        r = self.session.post(
            f"https://{host}:{self.port}/api2/json/access/ticket",
            data={"username": user, "password": password},
            verify=self.verify, timeout=30)
        r.raise_for_status()
        data = r.json()["data"]
        self.session.cookies.set("PVEAuthCookie", data["ticket"])
        self.session.headers["CSRFPreventionToken"] = data["CSRFPreventionToken"]
        self._ticket_host = host

    def request(self, method, path, data=None, quiet=False, timeout=60):
        last_exc = None
        for host in self.hosts:
            url = f"https://{host}:{self.port}/api2/json{path}"
            try:
                if self._password_auth and self._ticket_host != host:
                    self._login(host)
                r = self.session.request(method, url, data=data,
                                         verify=self.verify, timeout=timeout)
                if r.status_code == 401 and self._password_auth:
                    self._login(host)
                    r = self.session.request(method, url, data=data,
                                             verify=self.verify, timeout=timeout)
                if r.status_code >= 400:
                    detail = ""
                    try:
                        detail = r.json().get("errors") or r.text
                    except Exception:
                        detail = r.text
                    raise Fatal(f"API {method} {path} failed: "
                                f"HTTP {r.status_code} {detail}")
                return r.json().get("data")
            except (requests.ConnectionError, requests.Timeout) as exc:
                last_exc = exc
                if not quiet:
                    warn(f"API host {host} unreachable ({exc.__class__.__name__}), "
                         f"trying next")
                continue
        raise Fatal(f"all API hosts unreachable: {last_exc}")

    def get(self, path, **kw):
        return self.request("GET", path, **kw)

    def post(self, path, data=None, **kw):
        return self.request("POST", path, data=data, **kw)

    def put(self, path, data=None, **kw):
        return self.request("PUT", path, data=data, **kw)


# --------------------------------------------------------------------------
# SSH helper (used for apt upgrades and as a Ceph-flag fallback)
# --------------------------------------------------------------------------

class Ssh:
    def __init__(self, ssh_cfg):
        self.user = ssh_cfg.get("user", "root")
        self.key_file = ssh_cfg.get("key_file")
        self.port = ssh_cfg.get("port", 22)
        self.addresses = ssh_cfg.get("node_addresses", {})  # node -> address

    def _target(self, node):
        return f"{self.user}@{self.addresses.get(node, node)}"

    def _base_cmd(self, node):
        cmd = ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=accept-new",
               "-o", "ConnectTimeout=15", "-p", str(self.port)]
        if self.key_file:
            cmd += ["-i", os.path.expanduser(self.key_file)]
        cmd.append(self._target(node))
        return cmd

    def run(self, node, remote_cmd, stream=False, timeout=None, check=True):
        cmd = self._base_cmd(node) + [remote_cmd]
        if stream:
            proc = subprocess.Popen(cmd, stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT, text=True)
            for line in proc.stdout:
                print(f"    {node}| {line.rstrip()}", flush=True)
            proc.wait(timeout=timeout)
            rc, out = proc.returncode, ""
        else:
            res = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
            rc, out = res.returncode, res.stdout
            if rc != 0 and check:
                raise Fatal(f"ssh {node}: '{remote_cmd}' failed (rc={rc}): "
                            f"{res.stderr.strip() or out.strip()}")
        if rc != 0 and check:
            raise Fatal(f"ssh {node}: '{remote_cmd}' failed (rc={rc})")
        return rc, out

    def check_access(self, node):
        rc, _ = self.run(node, "true", check=False, timeout=30)
        return rc == 0


# --------------------------------------------------------------------------
# Inventory
# --------------------------------------------------------------------------

def fetch_nodes(api):
    """Return {name: {status, uptime, mem, maxmem}} for all cluster nodes."""
    nodes = {}
    for n in api.get("/nodes"):
        nodes[n["node"]] = {
            "status": n.get("status", "unknown"),
            "uptime": n.get("uptime", 0),
            "mem": n.get("mem", 0),
            "maxmem": n.get("maxmem", 0),
        }
    return nodes


def fetch_vms(api):
    """Return {vmid: {...}} for all QEMU VMs and LXC containers."""
    vms = {}
    for r in api.get("/cluster/resources?type=vm"):
        vms[int(r["vmid"])] = {
            "vmid": int(r["vmid"]),
            "name": r.get("name", f"vm{r['vmid']}"),
            "node": r["node"],
            "type": r["type"],                      # 'qemu' | 'lxc'
            "status": r.get("status", "unknown"),   # 'running' | 'stopped'
            "maxmem": r.get("maxmem", 0),
            "template": bool(r.get("template", 0)),
        }
    return vms


def check_quorum(api):
    for item in api.get("/cluster/status"):
        if item.get("type") == "cluster":
            if not item.get("quorate"):
                raise Fatal("cluster is not quorate — refusing to continue")
            return
    raise Fatal("could not determine cluster quorum state")


# --------------------------------------------------------------------------
# Ceph
# --------------------------------------------------------------------------

class Ceph:
    def __init__(self, api, ssh, opts):
        self.api = api
        self.ssh = ssh
        self.opts = opts
        self.enabled = self._detect()

    def _detect(self):
        try:
            self.api.get("/cluster/ceph/status", quiet=True)
            return True
        except Fatal:
            return False

    def status(self):
        return self.api.get("/cluster/ceph/status", quiet=True)

    def health(self):
        st = self.status()
        return st.get("health", {}).get("status", "UNKNOWN"), st

    def health_detail(self, st):
        checks = st.get("health", {}).get("checks", {})
        return ", ".join(sorted(checks)) or "none"

    def osd_counts(self, st):
        osdmap = st.get("osdmap", {})
        if "osdmap" in osdmap:  # older API nests it one level deeper
            osdmap = osdmap["osdmap"]
        return (osdmap.get("num_osds", 0), osdmap.get("num_up_osds", 0),
                osdmap.get("num_in_osds", 0))

    def require_health_ok(self, context):
        health, st = self.health()
        if health != "HEALTH_OK":
            raise Fatal(f"Ceph is {health} ({self.health_detail(st)}) — "
                        f"refusing to {context}. Resolve and re-run (state is saved).")
        info(f"Ceph is HEALTH_OK ({context})")

    def wait_health_ok(self, context, allow_flags=()):
        """Wait for HEALTH_OK, optionally tolerating specific OSDMAP flag warnings."""
        if DRY_RUN:
            action(f"Wait for Ceph HEALTH_OK ({context})")
            return
        deadline = time.time() + self.opts["ceph_timeout"]
        while True:
            health, st = self.health()
            checks = st.get("health", {}).get("checks", {})
            tolerable = allow_flags and set(checks) <= set(allow_flags)
            if health == "HEALTH_OK" or (health == "HEALTH_WARN" and tolerable):
                info(f"Ceph health OK ({context})"
                     + (f" [tolerated: {', '.join(checks)}]" if checks else ""))
                return
            if time.time() > deadline:
                raise Fatal(f"timed out waiting for Ceph HEALTH_OK ({context}); "
                            f"currently {health}: {self.health_detail(st)}")
            info(f"Ceph {health} ({self.health_detail(st)}) — waiting ({context})")
            time.sleep(self.opts["poll_interval"])

    def wait_osds_up(self, context):
        if DRY_RUN:
            action(f"Wait for all OSDs up/in ({context})")
            return
        deadline = time.time() + self.opts["ceph_timeout"]
        while True:
            _, st = self.health()
            total, up, inn = self.osd_counts(st)
            if total and up >= total and inn >= total:
                info(f"All {total} OSDs are up and in ({context})")
                return
            if time.time() > deadline:
                raise Fatal(f"timed out waiting for OSDs ({context}): "
                            f"{up}/{total} up, {inn}/{total} in")
            info(f"OSDs: {up}/{total} up, {inn}/{total} in — waiting ({context})")
            time.sleep(self.opts["poll_interval"])

    def set_flags(self, flags, value, helper_node=None):
        """Set (value=1) or clear (value=0) OSD flags like noout/norebalance."""
        verb = "Set" if value else "Clear"
        action(f"{verb} Ceph OSD flag(s): {', '.join(flags)}")
        if DRY_RUN:
            return
        try:
            self.api.put("/cluster/ceph/flags",
                         {f: value for f in flags}, quiet=True)
        except Fatal:
            # Older PVE releases lack the bulk flags endpoint; fall back to SSH.
            if not helper_node:
                raise
            cmd = "set" if value else "unset"
            for f in flags:
                self.ssh.run(helper_node, f"ceph osd {cmd} {shlex.quote(f)}")


# --------------------------------------------------------------------------
# Placement planning
# --------------------------------------------------------------------------

class ClusterModel:
    """Tracks (simulated or live) VM placement and node memory pressure.

    Used identically by dry-run (to simulate the whole sequence) and by the
    real run (seeded fresh from live data before each host).
    """

    def __init__(self, nodes, vms):
        self.nodes = {n: dict(d) for n, d in nodes.items()}
        self.placement = {vmid: vm["node"] for vmid, vm in vms.items()}
        self.vms = vms
        # Planned memory load per node: start from the hypervisor's actual
        # used memory as reported by the API.
        self.mem_load = {n: d["mem"] for n, d in nodes.items()}

    def online_nodes(self, exclude=()):
        return [n for n, d in self.nodes.items()
                if d["status"] == "online" and n not in exclude]

    def vms_on(self, node):
        return sorted((self.vms[v] for v, n in self.placement.items() if n == node),
                      key=lambda vm: vm["maxmem"], reverse=True)

    def apply_move(self, vmid, target):
        src = self.placement[vmid]
        mem = self.vms[vmid]["maxmem"]
        if self.vms[vmid]["status"] == "running":
            self.mem_load[src] = max(0, self.mem_load[src] - mem)
            self.mem_load[target] += mem
        self.placement[vmid] = target

    def plan_evacuation(self, source, opts):
        """First-fit-decreasing by memory onto the least-loaded remaining node."""
        targets = self.online_nodes(exclude=(source,))
        if not targets:
            raise Fatal(f"no online nodes available to receive VMs from {source}")
        moves, warnings = [], []
        for vm in self.vms_on(source):
            if vm["vmid"] in opts["exclude_vms"]:
                if vm["status"] == "running":
                    raise Fatal(
                        f"VM {vm['vmid']} ({vm['name']}) is running on {source} but "
                        f"listed in exclude_vms — shut it down or remove it from the "
                        f"exclude list; refusing to reboot a host with a running guest")
                warnings.append(f"VM {vm['vmid']} ({vm['name']}) is excluded and "
                                f"stopped; it stays on {source} during the reboot")
                continue
            if vm["type"] == "lxc" and vm["status"] == "running" \
                    and not opts["allow_lxc_restart_migration"]:
                raise Fatal(
                    f"CT {vm['vmid']} ({vm['name']}) is running on {source}; LXC "
                    f"live migration is not possible and restart migration is "
                    f"disabled (options.allow_lxc_restart_migration)")
            # Least planned memory pressure relative to capacity.
            target = min(targets,
                         key=lambda n: (self.mem_load[n] + vm["maxmem"])
                         / max(self.nodes[n]["maxmem"], 1))
            projected = (self.mem_load[target] + vm["maxmem"]) \
                / max(self.nodes[target]["maxmem"], 1)
            if vm["status"] == "running" and projected > opts["mem_target_pct"]:
                warnings.append(
                    f"placing VM {vm['vmid']} ({vm['name']}, "
                    f"{human_mem(vm['maxmem'])}) on {target} raises projected "
                    f"memory use to {projected:.0%} "
                    f"(threshold {opts['mem_target_pct']:.0%})")
            moves.append({"vmid": vm["vmid"], "name": vm["name"],
                          "type": vm["type"], "status": vm["status"],
                          "maxmem": vm["maxmem"], "from": source, "to": target})
            self.apply_move(vm["vmid"], target)
        return moves, warnings

    def plan_restore(self, original_placement):
        moves = []
        for vmid, orig in sorted(original_placement.items()):
            vmid = int(vmid)
            if vmid not in self.vms:
                continue  # deleted since the run started
            cur = self.placement[vmid]
            if cur != orig:
                vm = self.vms[vmid]
                moves.append({"vmid": vmid, "name": vm["name"], "type": vm["type"],
                              "status": vm["status"], "maxmem": vm["maxmem"],
                              "from": cur, "to": orig})
        return moves


# --------------------------------------------------------------------------
# State (enables resume and guarantees the restore phase knows original spots)
# --------------------------------------------------------------------------

class State:
    def __init__(self, path):
        self.path = path
        self.data = {"started": None, "original_placement": {},
                     "completed_hosts": [], "restored": False}

    def exists(self):
        return os.path.exists(self.path)

    def load(self):
        with open(self.path) as fh:
            self.data = json.load(fh)

    def save(self):
        if DRY_RUN:
            return
        tmp = self.path + ".tmp"
        with open(tmp, "w") as fh:
            json.dump(self.data, fh, indent=2)
        os.replace(tmp, self.path)


# --------------------------------------------------------------------------
# Execution primitives
# --------------------------------------------------------------------------

class Executor:
    def __init__(self, api, ssh, ceph, opts):
        self.api = api
        self.ssh = ssh
        self.ceph = ceph
        self.opts = opts

    # -- tasks --------------------------------------------------------------

    def wait_task(self, node, upid, what, timeout):
        deadline = time.time() + timeout
        while True:
            st = self.api.get(f"/nodes/{node}/tasks/{upid}/status", quiet=True)
            if st["status"] == "stopped":
                if st.get("exitstatus") != "OK":
                    raise Fatal(f"{what} failed: {st.get('exitstatus')}")
                return
            if time.time() > deadline:
                raise Fatal(f"{what} timed out after {timeout}s (task {upid})")
            time.sleep(self.opts["poll_interval"])

    # -- migration ----------------------------------------------------------

    def migrate(self, move):
        vmid, src, dst = move["vmid"], move["from"], move["to"]
        kind = "live" if (move["type"] == "qemu" and move["status"] == "running") \
            else ("restart" if (move["type"] == "lxc" and move["status"] == "running")
                  else "offline")
        desc = (f"Migrate {move['type']} {vmid} ({move['name']}, "
                f"{human_mem(move['maxmem'])}, {kind}) {src} -> {dst}")
        action(desc)
        if DRY_RUN:
            return
        data = {"target": dst}
        if move["type"] == "qemu":
            if move["status"] == "running":
                data["online"] = 1
                if self.opts["with_local_disks"]:
                    data["with-local-disks"] = 1
            upid = self.api.post(f"/nodes/{src}/qemu/{vmid}/migrate", data)
        else:
            if move["status"] == "running":
                data["restart"] = 1
            upid = self.api.post(f"/nodes/{src}/lxc/{vmid}/migrate", data)
        self.wait_task(src, upid, desc, self.opts["migrate_timeout"])
        info(f"  done: {move['type']} {vmid} now on {dst}")

    # -- node upgrade / reboot ---------------------------------------------

    def upgrade_node(self, node):
        action(f"Run package upgrade on {node}: {self.opts['upgrade_command']}")
        if DRY_RUN:
            return
        rc, _ = self.ssh.run(node, self.opts["upgrade_command"], stream=True,
                             check=False)
        if rc != 0:
            raise Fatal(f"package upgrade on {node} failed (rc={rc}) — "
                        f"fix manually, then re-run with --resume")
        info(f"Package upgrade on {node} completed")

    def reboot_node(self, node):
        pre = fetch_nodes(self.api).get(node, {})
        pre_uptime = pre.get("uptime", 0)
        action(f"Reboot {node}")
        if DRY_RUN:
            action(f"Wait for {node} to go down and come back online "
                   f"(timeout {self.opts['reboot_timeout']}s)")
            return
        self.api.post(f"/nodes/{node}/status", {"command": "reboot"})
        deadline = time.time() + self.opts["reboot_timeout"]
        went_down = False
        info(f"Waiting for {node} to reboot (pre-reboot uptime "
             f"{pre_uptime // 60} min)...")
        while True:
            time.sleep(self.opts["poll_interval"])
            try:
                nodes = fetch_nodes(self.api)
            except Fatal:
                # Whole API briefly unreachable (e.g. we rebooted the API host).
                continue
            st = nodes.get(node, {})
            up = st.get("uptime", 0) or 0
            if st.get("status") != "online" or up == 0:
                if not went_down:
                    info(f"{node} is down")
                went_down = True
            elif st.get("status") == "online" and (went_down or up < pre_uptime):
                info(f"{node} is back online (uptime {up}s)")
                break
            if time.time() > deadline:
                raise Fatal(f"{node} did not come back within "
                            f"{self.opts['reboot_timeout']}s — investigate, "
                            f"then re-run with --resume")
        # Give pvestatd/OSDs/corosync a moment before we start hammering it.
        settle = self.opts["settle_seconds"]
        info(f"Letting {node} settle for {settle}s")
        time.sleep(settle)
        if not self.ssh.check_access(node):
            warn(f"SSH to {node} not yet available after reboot")


# --------------------------------------------------------------------------
# Reporting
# --------------------------------------------------------------------------

def print_inventory(nodes, vms):
    print()
    print("=" * 72)
    print("CLUSTER INVENTORY")
    print("=" * 72)
    for name in sorted(nodes):
        d = nodes[name]
        guests = [v for v in vms.values() if v["node"] == name]
        running = sum(1 for v in guests if v["status"] == "running")
        print(f"\n  {name}  [{d['status']}]  "
              f"mem {human_mem(d['mem'])}/{human_mem(d['maxmem'])}  "
              f"guests: {len(guests)} ({running} running)")
        for v in sorted(guests, key=lambda x: x["vmid"]):
            tag = " template" if v["template"] else ""
            print(f"    {v['vmid']:>6}  {v['type']:<4} {v['status']:<8} "
                  f"{human_mem(v['maxmem']):>8}  {v['name']}{tag}")
    print()


def print_moves(title, moves):
    if not moves:
        info(f"{title}: nothing to do")
        return
    info(f"{title} ({len(moves)} migration(s)):")
    for m in moves:
        print(f"    {m['type']} {m['vmid']:>6} ({m['name']}, "
              f"{human_mem(m['maxmem'])}, {m['status']}): "
              f"{m['from']} -> {m['to']}")


# --------------------------------------------------------------------------
# Main orchestration
# --------------------------------------------------------------------------

def process_host(host, api, ssh, ceph, executor, state, opts):
    banner = f"HOST {host}"
    print("\n" + "=" * 72 + f"\n{banner}\n" + "=" * 72)

    # 1. Preflight
    if not DRY_RUN:
        check_quorum(api)
    if ceph.enabled:
        if DRY_RUN:
            action(f"Verify Ceph HEALTH_OK before touching {host}")
        else:
            ceph.require_health_ok(f"start work on {host}")

    # 2. Plan evacuation from live (or simulated) state
    if DRY_RUN:
        model = process_host.sim_model  # shared simulation across hosts
    else:
        nodes, vms = fetch_nodes(api), fetch_vms(api)
        if nodes.get(host, {}).get("status") != "online":
            raise Fatal(f"{host} is not online — cannot evacuate it")
        model = ClusterModel(nodes, vms)
    moves, warnings = model.plan_evacuation(host, opts)
    for w in warnings:
        warn(w)
    print_moves(f"Evacuation plan for {host}", moves)

    # 3. Execute migrations
    for m in moves:
        executor.migrate(m)
    if not DRY_RUN and moves:
        vms_after = fetch_vms(api)
        leftovers = [v for v in vms_after.values()
                     if v["node"] == host and v["status"] == "running"]
        if leftovers:
            raise Fatal(f"{host} still has running guests after evacuation: "
                        f"{[v['vmid'] for v in leftovers]}")
        info(f"{host} is fully evacuated")

    # 4. Ceph flags, upgrade, reboot
    helper = next((n for n in model.online_nodes(exclude=(host,))), None)
    if ceph.enabled:
        ceph.set_flags(["noout", "norebalance"], 1, helper_node=helper)
    try:
        executor.upgrade_node(host)
        executor.reboot_node(host)
        if ceph.enabled:
            ceph.wait_osds_up(f"after {host} reboot")
    finally:
        if ceph.enabled:
            ceph.set_flags(["noout", "norebalance"], 0, helper_node=helper)

    # 5. Full health before moving on
    if ceph.enabled:
        ceph.wait_health_ok(f"after {host} upgrade")

    state.data["completed_hosts"].append(host)
    state.save()
    info(f"{host} upgraded, rebooted and healthy")


def restore_phase(api, ceph, executor, state, opts):
    print("\n" + "=" * 72 + "\nRESTORE ORIGINAL VM PLACEMENT\n" + "=" * 72)
    original = {int(k): v for k, v in state.data["original_placement"].items()}
    if DRY_RUN:
        model = process_host.sim_model
    else:
        model = ClusterModel(fetch_nodes(api), fetch_vms(api))
    moves = model.plan_restore(original)
    print_moves("Restore plan", moves)
    for m in moves:
        if DRY_RUN:
            model.apply_move(m["vmid"], m["to"])
        executor.migrate(m)
    if ceph.enabled:
        ceph.wait_health_ok("after final restore")
    state.data["restored"] = True
    state.save()


def verify_final(api, state):
    original = {int(k): v for k, v in state.data["original_placement"].items()}
    vms = fetch_vms(api)
    misplaced = [(vmid, orig, vms[vmid]["node"]) for vmid, orig in original.items()
                 if vmid in vms and vms[vmid]["node"] != orig]
    if misplaced:
        warn("some guests are NOT back in their original position:")
        for vmid, orig, cur in misplaced:
            warn(f"  VM {vmid}: on {cur}, expected {orig}")
        return False
    info("All guests are back in their original positions")
    return True


def main():
    global DRY_RUN
    ap = argparse.ArgumentParser(
        description="Ceph-aware rolling upgrade + reboot of a Proxmox VE cluster, "
                    "restoring all VMs to their original nodes at the end.")
    ap.add_argument("-c", "--config", required=True, help="YAML/JSON config file")
    ap.add_argument("--dry-run", action="store_true",
                    help="simulate and print the full plan; change nothing")
    ap.add_argument("--resume", action="store_true",
                    help="continue a previous run using the state file")
    ap.add_argument("--restore-only", action="store_true",
                    help="only migrate guests back to their recorded original nodes")
    ap.add_argument("--inventory", action="store_true",
                    help="print cluster inventory and exit")
    ap.add_argument("--state-file", default=DEFAULT_STATE_FILE)
    ap.add_argument("--yes", action="store_true",
                    help="skip the interactive confirmation")
    args = ap.parse_args()
    DRY_RUN = args.dry_run

    try:
        cfg = load_config(args.config)
        opts = cfg["options"]
        api = PveApi(cfg["cluster"])
        ssh = Ssh(cfg["ssh"])

        nodes = fetch_nodes(api)
        vms = fetch_vms(api)
        print_inventory(nodes, vms)
        if args.inventory:
            return 0

        ceph = Ceph(api, ssh, opts)
        if ceph.enabled:
            health, st = ceph.health()
            total, up, inn = ceph.osd_counts(st)
            info(f"Ceph detected: {health}, OSDs {up}/{total} up, {inn}/{total} in")
        else:
            warn("no Ceph detected on this cluster — skipping all Ceph steps")

        executor = Executor(api, ssh, ceph, opts)
        state = State(args.state_file)

        if args.resume or args.restore_only:
            if not state.exists():
                raise Fatal(f"state file {args.state_file} not found — "
                            f"nothing to resume")
            state.load()
            info(f"Loaded state from {args.state_file}: "
                 f"{len(state.data['completed_hosts'])} host(s) already done "
                 f"({', '.join(state.data['completed_hosts']) or 'none'})")
        else:
            if state.exists() and not DRY_RUN:
                raise Fatal(f"state file {args.state_file} already exists — use "
                            f"--resume to continue, or delete it to start fresh")
            state.data["started"] = datetime.now(timezone.utc).isoformat()
            state.data["original_placement"] = {
                str(vmid): vm["node"] for vmid, vm in vms.items()}
            state.save()

        # Host order: explicit config order, else alphabetical over online nodes.
        order = opts["maintenance_order"] or sorted(
            n for n, d in nodes.items() if d["status"] == "online")
        unknown = [h for h in order if h not in nodes]
        if unknown:
            raise Fatal(f"maintenance_order lists unknown node(s): {unknown}")
        pending = [h for h in order if h not in state.data["completed_hosts"]]

        if args.restore_only:
            pending = []
        else:
            info(f"Host order: {', '.join(order)}"
                 + (f" | remaining: {', '.join(pending)}" if args.resume else ""))
            if len(nodes) < 2:
                raise Fatal("need at least 2 nodes to evacuate anything")

        if not DRY_RUN and not args.yes:
            print()
            what = "restore VM placement" if args.restore_only else \
                f"upgrade and reboot {len(pending)} host(s): {', '.join(pending)}"
            reply = input(f"About to {what}. Continue? [y/N] ").strip().lower()
            if reply not in ("y", "yes"):
                info("aborted by user")
                return 1

        if not DRY_RUN and not args.restore_only and pending \
                and not ssh.check_access(pending[0]):
            raise Fatal(f"SSH access check failed for {pending[0]} — package "
                        f"upgrades run over SSH; fix ssh config first")

        # Dry-run shares one simulation model across all hosts so the plan
        # reflects cascading placements (host2's plan sees host1's refugees).
        if DRY_RUN:
            process_host.sim_model = ClusterModel(nodes, vms)

        for host in pending:
            process_host(host, api, ssh, ceph, executor, state, opts)

        restore_phase(api, ceph, executor, state, opts)

        print("\n" + "=" * 72 + "\nSUMMARY\n" + "=" * 72)
        done = state.data["completed_hosts"]
        info(f"Hosts upgraded and rebooted: {', '.join(done) if done else 'none'}")
        if DRY_RUN:
            info("Dry-run complete — no changes were made.")
        else:
            ok = verify_final(api, state)
            if ceph.enabled:
                health, _ = ceph.health()
                info(f"Final Ceph health: {health}")
            info(f"State file: {args.state_file} "
                 f"(safe to delete once you are happy)")
            return 0 if ok else 2
        return 0

    except Fatal as exc:
        err(str(exc))
        err("State (if any) was saved — after fixing the issue, re-run with "
            "--resume, or use --restore-only to just put VMs back.")
        return 1
    except KeyboardInterrupt:
        err("interrupted — re-run with --resume to continue, or --restore-only "
            "to put VMs back")
        return 130


if __name__ == "__main__":
    sys.exit(main())
