# proxmox-rolling-upgrade

Ceph-aware rolling upgrade and reboot of an entire Proxmox VE cluster, one
host at a time, ending with every VM back on its original node.

## What it does

For each host (in `maintenance_order`):

1. Checks cluster quorum and requires Ceph `HEALTH_OK` before starting.
2. Takes a full inventory (all QEMU VMs and LXC containers, per node) and
   plans migrations to **fully evacuate** the host, spreading guests across
   the remaining nodes by memory headroom (first-fit decreasing).
3. Executes the migrations: live for running VMs, restart-mode for running
   containers, offline for stopped guests. Verifies nothing is left running.
4. Sets Ceph `noout` + `norebalance` so the reboot doesn't trigger recovery
   traffic, then runs `apt-get dist-upgrade` over SSH (covers PVE **and**
   Ceph packages) and reboots the node via the API.
5. Waits for the node to come back (uptime reset), waits for **all OSDs
   up/in**, clears the flags, then waits for `HEALTH_OK` before moving on.
6. Records progress in a state file after each host.

When every host is done, a final phase migrates all guests back to the
positions recorded at the very start, and verifies the result.

## Usage

```bash
pip install -r requirements.txt
cp config.example.yaml config.yaml   # edit for your cluster

# See the complete plan without touching anything:
./proxmox_rolling_upgrade.py -c config.yaml --dry-run

# Print the inventory only:
./proxmox_rolling_upgrade.py -c config.yaml --inventory

# Do it for real (asks for confirmation; --yes to skip):
./proxmox_rolling_upgrade.py -c config.yaml

# Something went wrong mid-run? Fix it, then:
./proxmox_rolling_upgrade.py -c config.yaml --resume

# Or just put every VM back where it started:
./proxmox_rolling_upgrade.py -c config.yaml --restore-only
```

Dependencies: `python3` plus `requirements.txt` (`requests`, `pyyaml` —
PyYAML is optional if you use a JSON config).

## Requirements & notes

- **API access**: an API token with `VM.Migrate`/`VM.Audit` on `/vms`,
  `Sys.Audit`/`Sys.Modify`/`Sys.PowerMgmt` on `/nodes`, and `Sys.Modify` on
  `/` (Ceph flags). List **multiple** `api_hosts` — the script fails over
  automatically while it reboots the node serving the API.
- **SSH access**: key-based root SSH to every node; Proxmox exposes no API
  endpoint that actually performs apt upgrades, so those run over SSH.
- **Ceph**: auto-detected. `noout`/`norebalance` are set around each reboot
  and the script blocks on all-OSDs-up and `HEALTH_OK` after every host. On
  a non-Ceph cluster the Ceph steps are skipped with a warning.
- **State file** (`upgrade-state.json`): written at start with the original
  placement of every guest, updated after each host. It is what makes
  `--resume` and the final restore reliable. Delete it once a run has fully
  completed and you're happy.
- **Running LXC containers** incur a brief restart during migration (LXC
  cannot live-migrate). Disable via `allow_lxc_restart_migration: false`
  if that downtime is unacceptable — the run will then abort instead.
- **Local disks**: live migration assumes shared storage (Ceph). If some
  VMs have node-local disks, set `with_local_disks: true` and expect much
  slower migrations.
- **HA-managed guests** migrate through the same API endpoint (PVE routes
  the request through the HA stack). If you use HA extensively, consider
  also enabling node maintenance mode (`ha-manager crm-command
  node-maintenance enable <node>`) as a belt-and-braces measure.
- Ceph major-version upgrades (e.g. Reef → Squid) need repo changes and a
  specific daemon-restart order — that is beyond a rolling `dist-upgrade`;
  follow the official Proxmox Ceph upgrade guide for those.
