# QEMU E2E Tests

End-to-end tests for the miroir CSI driver against a local Talos cluster, booted by
[talosctl-cluster-action][action] on top of `talosctl cluster create qemu`.

## Overview

Almost every CI leg boots the same `cluster.yaml` -- a controller node and two storage
workers, with the DRBD, ZFS, and btrfs kernel modules baked in by an Image Factory
schematic -- and drives the tests against it. The action boots the shape the document
describes, exports a kubeconfig and talosconfig, and destroys the cluster in its post
step; `test.sh` then installs the driver from a packaged Helm chart and runs the
tests.

The legs mostly run the same document and differ in what `test.sh` drives against it,
so a failure names the path that broke:

| Leg                              | Runs                                                   | Class               |
| -------------------------------- | ------------------------------------------------------ | ------------------- |
| `specs`                          | miroir's own Go specs, except the two below            | `miroir-local`      |
| `specs-unreachability`           | the agent-eviction Go spec                             | `miroir-replicated` |
| `specs-orphanhold`               | the orphaned-hold reclaim Go spec                      | `miroir-replicated` |
| `local-1` to `local-3`           | the parallel upstream block/filesystem suite, sharded  | `miroir-local`      |
| `replicated-1` to `replicated-3` | the parallel upstream block/filesystem suite, sharded  | `miroir-replicated` |
| `zfs-1` to `zfs-3`               | the parallel upstream block/filesystem suite, sharded  | `miroir-zfs`        |
| `btrfs-1` to `btrfs-3`           | the parallel upstream filesystem suite, sharded        | `miroir-btrfs`      |
| `rwx`                            | the RWX Go spec, then the upstream RWX/ROX suite       | `miroir-replicated` |
| `serial`                         | upstream `[Serial]` specs, one process                 | `miroir-replicated` |
| `autodiskful`                    | the auto-diskful Go spec only, on `cluster-spare.yaml` | `miroir-replicated` |

miroir's Go specs (`test/e2e`) assert the local lifecycle, snapshot/restore, block and
placement behaviour the upstream suite does not; the specs legs run them
(`RUN_SPECS=1`, `RUN_CONFORMANCE=0`) mostly against the miroir-local (lvmthin,
replicas: 1) class, and the local legs drive the upstream suite against that same class. The
replicated legs drive that upstream suite against the DRBD (replicas: 2) class, group
snapshots included; the zfs legs drive it against the same DRBD shape backed by the
zfs pool instead, so replication pairs zvol with zvol and the zfs snapshot/restore
path runs under the suite. The btrfs legs drive it against a replicated class that
formats btrfs. The suite has no btrfs patterns of its own, so these legs run only the
patterns that format with the class's filesystem type. The rwx leg enables the NFS gateway and advertises only
filesystem volume modes. It is the only leg with the gateway, so it also runs the Go
spec with the `rwx` Ginkgo label, which the other specs legs exclude. The serial leg
gives exclusive-cluster specs a single Ginkgo process.

A fresh cluster costs each leg about six minutes, so CI splits a suite only while each
share takes longer than that. The two slowest Go specs take about six minutes each.
Each of them has a Ginkgo label and a leg of its own. The local, replicated, zfs and
btrfs suites each run in three shards, which `SHARD` selects in
`test/conformance/run.sh`.
The shards split a suite by the upstream test suite name. Shard 3 skips what shards 1
and 2 select, so a suite that upstream adds still runs.

The autodiskful leg is the one that boots a different shape. Auto-diskful converts a
settled diskless leg into a local replica, and a 2-replica volume only gets a diskless
tie-breaker when some storage node carries no replica -- so this leg boots
`cluster-spare.yaml` (a third worker) and installs the chart with `autoDiskfulAfter`
set. Its spec is the only one with the `autodiskful` Ginkgo label. The other specs
legs exclude it through `SPEC_LABELS`. This leg selects it and skips the upstream
suite (`RUN_CONFORMANCE=0`) rather than replaying it on a third cluster.

The specs, local and zfs legs enable CSI storage capacity publication (the replicated
block lane keeps it off, where DRBD's full-size reservation on every replica starves
the scheduler during parallel-clone specs); the upstream definitions exercise ext4,
xfs, topology and mount options. Real per-node kernels and real block devices are the
point: the DRBD path needs the DRBD 9 module, which only a real Talos node has.

```text
cluster.yaml              the cluster shape every leg but autodiskful boots
cluster-spare.yaml        the same plus a third worker, for the autodiskful leg
schematic.yaml            the drbd + zfs + btrfs system extensions (referenced by both)
patches/modules.yaml      shared: the DRBD / dm-thin / zfs kernel modules
patches/registry.yaml     shared: where the nodes pull the miroir images
classes.yaml              the StorageClasses / snapshot classes under test
common.sh                 shared configuration for the scripts
image.sh                  builds and pushes the controller + agent images
test.sh                   installs the driver and runs the suite
diagnostics.sh            dumps cluster state on failure
```

When a leg fails or times out, CI also uploads the serial console of each node as the
`node-console-<suite>` artifact. Look there first for a node that rebooted: its `dmesg`
starts over, but the console log keeps the panic.

## Requirements

- KVM (`/dev/kvm`) and `qemu-system-x86_64`
- Passwordless `sudo`, for the bridge and NAT the provisioner sets up
- `talosctl` v1.13 or newer, which mise pins
- Docker, to build and push the images (skipped if you set `CONTROLLER_IMAGE` and
  `AGENT_IMAGE`)

## Running it locally

`test.sh` runs against a cluster that already exists; the action is only how CI gets
one. Boot the shape `cluster.yaml` describes with `talosctl` directly, then point the
script at it:

```fish
# The schematic id is a content hash, so re-POSTing it is idempotent.
set -gx SCHEMATIC_ID (curl -sfX POST \
    --data-binary @schematic.yaml https://factory.talos.dev/schematics | jq -r .id)

sudo -E (mise which talosctl) cluster create qemu \
    --name miroir-e2e \
    --schematic-id "$SCHEMATIC_ID" \
    --controlplanes 1 --workers 2 --memory-workers 5GiB \
    --disks virtio:8GiB,virtio:20GiB,virtio:20GiB \
    --config-patch @patches/modules.yaml \
    --talosconfig-destination /tmp/miroir-e2e/talosconfig
sudo chown -R (id -u):(id -g) /tmp/miroir-e2e

talosctl kubeconfig /tmp/miroir-e2e/kubeconfig --nodes 10.5.0.2 --force

set -gx CLUSTER_NAME miroir-e2e
set -gx KUBECONFIG /tmp/miroir-e2e/kubeconfig
set -gx TALOSCONFIG /tmp/miroir-e2e/talosconfig
set -gx TESTDRIVER testdriver.yaml # or testdriver-{local,zfs,btrfs,rwx}.yaml
set -gx RUN_SPECS 1                # also run the Go specs (CI gives them legs of their own)
set -gx STORAGE_CAPACITY_ENABLED true
# Required with testdriver-rwx.yaml:
set -gx GATEWAY_ENABLED true
set -gx SPEC_LABELS rwx            # the Go spec that needs the gateway
./test.sh

# The autodiskful leg, against a cluster booted from cluster-spare.yaml
# (a third worker, and 3GiB of memory each rather than 5GiB).
# The exports above are global and would otherwise install a different
# chart than the CI leg does — clear the ones it does not set first.
set -e STORAGE_CAPACITY_ENABLED
set -e GATEWAY_ENABLED
set -gx TESTDRIVER testdriver.yaml
set -gx RUN_SPECS 1
set -gx SPEC_LABELS autodiskful     # the label every other leg excludes
set -gx AUTO_DISKFUL_AFTER 2m       # installs the chart with the conversion on
set -gx RUN_CONFORMANCE 0           # one spec is the whole leg
./test.sh

sudo -E (mise which talosctl) cluster destroy --name miroir-e2e -f
```

That is `cluster.yaml` spelled out as flags, minus the ephemeral profile the action
applies for you (see below) and minus `patches/registry.yaml`, whose `${GATEWAY}`
placeholder only the action substitutes -- the CI-only mirror it configures is dead
weight locally anyway. The document stays the source of truth for the shape.

`test.sh` refuses to run unless `CLUSTER_NAME` looks like an e2e cluster and both the
kubectl context and the node names agree with it, so it cannot be pointed at a real
cluster by accident.

When `CONTROLLER_IMAGE` and `AGENT_IMAGE` are unset, `test.sh` builds and pushes both
itself via `image.sh`, which uses ttl.sh so a local run needs no registry of its own:

```fish
set -gx CONTROLLER_IMAGE ghcr.io/you/miroir-controller:dev
set -gx AGENT_IMAGE ghcr.io/you/miroir-agent:dev
```

CI instead builds all three once, in the `e2e-images` job that runs ahead of the
matrix, and hands them to every leg as a single `docker save` tarball (~135MB, since
gateway shares every agent layer). Each leg loads that tarball while its VMs boot and
pushes it into its own registry, so the legs install identical bytes rather than
whatever each rebuild produced, and one job owns each GitHub Actions cache scope
instead of every leg racing for it. `test.sh` finds the images already tagged and
skips straight to installing them. CI builds through `docker/build-push-action` rather
than `image.sh` so the layers land in that cache, which `image.sh` has no way to reach.

Each leg still runs its own registry on the runner, so the images never cross the
internet. The nodes reach them as `registry.e2e`, which the mirror in
`patches/registry.yaml` points at port 5000 on the QEMU bridge gateway through the
action's `${GATEWAY}` substitution. That mirror entry is CI-only: a local run has no
substitution and nothing references `registry.e2e` anyway, so leave the patch out.

## How the chart is installed

`test.sh` always packages `charts/miroir` with `helm package`, so the run installs a
real chart artifact rather than the working tree. Where it installs it from depends on
`CHART_REGISTRY`:

- **CI** sets it to the runner-local registry (`oci://localhost:5000/charts`). The
  chart is pushed there and installed straight back over OCI, exercising the same
  push/pull path a release uses. It is the same registry the images go to; helm talks
  to it as plain HTTP because it is on loopback.
- **A local run** leaves it unset and installs the packaged `.tgz` directly, which
  still tests the artifact without needing a registry of your own.

The image overrides (`image.*`, `agent.image.*`) and `groupSnapshots.enabled` are
passed as `--set` either way, so they win over the chart's defaults.

The install is CR-first: the CRDs, the StorageClasses, and a labelled MiroirNodeGroup
pointing the lvmthin pool at the workers' `/dev/vdb` and the zfs pool at a dataset on
the `tank` zpool all land before the driver, so the agent boots straight into storage
mode. The zpool itself is the one piece of node state the agent deliberately leaves
to the operator, so `test.sh` creates it first: one privileged pod per worker,
running the agent image's own `zpool create` against `/dev/vdc`. The namespace is
labelled `pod-security.kubernetes.io/enforce=privileged` before any of this, because
Talos enforces the baseline standard and would otherwise reject the privileged zpool
pods and agent DaemonSet.

## What the action's profile supplies

The document is small because the action's default `ephemeral` profile already applies
what a throwaway cluster wants, ahead of the patches here: the kernel args that turn
off the dashboard and auditd and side-channel mitigations, kubelet's image GC and
eviction thresholds (so a full disk reads as itself rather than as a flaky test), etcd
`unsafe-no-fsync`, and an apiserver audit policy of `None`. miroir used to patch every
one of these in by hand; they are the profile's job now. Every run logs what it
applied.

Because a schematic is in play, the profile also pins `.machine.install.image` to the
matching Factory installer, so the drbd extension would survive a `talosctl upgrade`.
The e2e never upgrades, so this is inert here, but it is the correct default and costs
nothing.

What is left in `patches/` is only what the profile has no opinion about: the DRBD,
dm-thin, and zfs kernel modules the agent needs, and the `registry.e2e` mirror that
feeds the nodes their images.

## Configuration

The Talos and Kubernetes versions the cluster boots on are talosctl's own defaults,
which mise pins through the `talos` tool. Everything else about the shape -- node
counts, the worker memory ceiling that bounds how many VMs fit on a runner, the disks
-- lives in `cluster.yaml`.

Keep `metadata.name` short: it appears twice in the QEMU monitor socket path, and QEMU
refuses to start when a UNIX socket path exceeds 108 bytes. The action checks this
before it provisions anything.

[action]: https://github.com/home-operations/talosctl-cluster-action
