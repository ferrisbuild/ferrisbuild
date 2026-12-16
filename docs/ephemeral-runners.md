# Ephemeral runners

The runners today are StatefulSets: one pod per role, one job at a time, and a
volume that outlives the pod so `ferris-runner checkpoint|resume` brings the Bazel
server back over the same files ([snapshot.md](snapshot.md)). That keeps every
job warm but queues them: with 40 merge request pipelines at once, `quality:test`
waited 21 minutes on average.

An ephemeral runner is a pod per job that starts warm. CRIU gives it the
server's memory; what it also needs is the files that server saw, with the
same inodes and change times, because Bazel identifies a file by
`(ctime, inode)`. Files that are copied, even unchanged, make the first command
reload every package.

## What keeps a restored server warm

Measured with [`local/ephemeral`](../local/ephemeral/run.sh) in `podman
machine` (Bazel 8.8.0, CRIU 4.2.1, a synthetic workspace of 2,006 packages and
62,000 targets). A golden volume holds the workspace, the output user root and
the server's CRIU dump; each variant is mounted at the same path in a new
container, with its own PID and network namespaces, and restored there:

| Volume of the new container                     | Restore | First build | Packages loaded |
| ----------------------------------------------- | ------- | ----------- | --------------- |
| dm-thin snapshot of the golden volume           | 1.5 s   | 1.0 s       | 0               |
| `cp -a` of the golden volume                    | 1.1 s   | 4.5 s       | 2,006           |
| overlayfs, golden as lower layer, `xino=on`     | 1.5 s   | 4.9 s       | 2,006           |
| overlayfs, golden as lower layer, `xino=off`    | 1.3 s   | 1.1 s       | 0               |
| three dm-thin snapshots restored at once (each) | 3.6 s   | 1.9–2.1 s   | 0               |

For reference, the golden server analyzed the workspace cold in 14.9 s and
warm in 2.1 s; its dump took 1.6 s and 1.2 GB (RSS 1.2 GB). After a change to
one `BUILD` file every variant reloaded 1 package.

- A block-level snapshot (dm-thin here, which LVM thin and ZFS clones also
  are) keeps inodes and change times.
- overlayfs keeps them for files of the lower layer that are not copied up,
  but only with `xino=off`: `xino=on` puts the layer number in the high bits of
  the inode. `st_dev` changes either way, and Bazel does not compare it.
- A copy reloads everything but fetches nothing: on cosmos that is the 15 s
  cold analysis with externals on disk, against about 1 s.
- `server/server.starttime` must hold field 22 of `/proc/<pid>/stat` without a
  trailing newline, as `ferris-runner resume` writes it; the client compares the
  bytes and otherwise starts a new server.

## Cosmos at scale

Measured with `local/ephemeral/scale` (kept in Cosmos) on an
`m7g.8xlarge` (32 vCPU, 128 GB) with an LVM thin pool on a gp3 volume, the
same pod image (Ubuntu 22.04, CRIU 4.2.1, Bazel 8.8.0) and `bazel build
--nobuild //...` of cosmos (3,259 targets, 11,203 packages). The golden
analysis took 109–150 s cold, fetching every external, and 2.0 s warm; its
server had a 4.5 GB RSS and dumped in 2.3 s to 4.4 GB, 897 MB with zstd.

| Pod volume and dump                                       | Restore   | First analysis | RSS    |
| --------------------------------------------------------- | --------- | -------------- | ------ |
| LVM thin snapshot, dump decompressed in the pod           | 2.3 s     | 27.6 s         | 4.6 GB |
| the same after reading every inode first (50 s)           | 2.3 s     | 2.0 s          | 3.7 GB |
| overlay on the golden mounted once, first pod on the node | 2.3 s     | 27.7 s         | 4.6 GB |
| the same, every later pod                                 | 2.2 s     | 1.9 s          | 4.6 GB |
| overlay, images decompressed once on the node, 8 at once  | 1.7–1.9 s | 2.2–2.6 s      | 4.6 GB |
| the same with a shrunk heap, 8 at once                    | 1.1–1.3 s | 1.6–2.8 s      | 3.0 GB |

Every pod loaded 0 packages; after a change to one `BUILD` file each analyzed
1 package in 1.3–2.6 s.

- A thin snapshot is its own block device with its own page cache, so every
  pod reads 433k inodes from the volume. An overlay over one read-only mount of
  the golden shares that page cache: only the first pod on the node pays it.
- Decompressing the dump in each pod took 6.5–7 s. Decompressed once on the
  node, with an overlay per pod on top in case CRIU writes there, it costs
  nothing.
- The shrunk heap is `--host_jvm_args=-XX:MinHeapFreeRatio=10
--host_jvm_args=-XX:MaxHeapFreeRatio=20` plus Bazel's idle full GC before the
  dump: the dump drops to 2.8 GB (595 MB with zstd) and each pod to about 3 GB.
  Eight of them used 24.6 GB of the node.
- The first analysis burns 9–14 CPU seconds in about 2 s, then the server
  idles; with `build` and `test` executing on the rbe-worker pool, a pod needs
  a small CPU request and a high limit, and memory for its server.
- Fetch failures are not cached: Bazel retries them on every command. An
  unreachable `cosmo.zip` cost about 110 s per command until the scale run
  blocked it in `block.cfg`, so the golden must be produced with the same
  proxies as CI (the FerrisBuild remote downloader).

## Across Graviton generations

Measured with `local/ephemeral/cross` (kept in Cosmos) on a
`c6g`, a `c7g` and a `c8g.2xlarge` (Graviton 2, 3 and 4; Fedora 44, kernel
7.2, CRIU 4.2.1). Each instance dumps a warm server; the other two restore it
over a copy of the volume and run `build --nobuild` 20 times.

| CPU       | Core | Features the others may lack   | JVM              |
| --------- | ---- | ------------------------------ | ---------------- |
| Graviton2 | N1   | none: no SVE, no pointer auth  | `UseSVE=0`, 16 B |
| Graviton3 | V1   | SVE (32 B), sha3, sm3/sm4, PAC | `UseSVE=1`, 32 B |
| Graviton4 | V2   | SVE2 (16 B), PAC; no sm3/sm4   | `UseSVE=2`, 16 B |

On a synthetic workspace (4,000 packages, 124,000 targets):

| Dumped on | Graviton2           | Graviton3 | Graviton4           |
| --------- | ------------------- | --------- | ------------------- |
| Graviton2 | works               | works     | works               |
| Graviton3 | refused, then hangs | works     | server dies, pass 1 |
| Graviton4 | refused, then hangs | works     | works               |

- Every working restore gives the same `query` and `outputs` hashes as a fresh
  server.
- Restoring a Graviton3 or 4 dump on a Graviton2 stops on
  `PACG support is required from the source system` (the message has source
  and target swapped), and `criu restore` then hangs 14–22 minutes until it is
  killed. Upstream fixed the hang in `6fa31bb2b`, after 4.2.1.
- CRIU checks nothing else of the CPU on aarch64 and does not save SVE
  registers. Graviton4 on Graviton3 worked, but only because the JIT had not
  emitted an instruction the Graviton3 lacks; Graviton3 on Graviton4 crashed
  because of the vector length. `ferris-runner resume` therefore refuses a CPU that
  lacks a recorded feature or has another SVE vector length ([snapshot.md](snapshot.md)).

On cosmos (11,184 packages, golden cold in 1,471–1,622 s, shrunk heap, RSS
3.2 GB, dump 3.2 GB or about 720 MB with zstd), a dump from the Graviton2:

| Restored on | Restore | First analysis         | Later analyses |
| ----------- | ------- | ---------------------- | -------------- |
| Graviton2   | 4.2 s   | 1.9 s, 0 packages      | 1.1–2.2 s      |
| Graviton3   | 1.3 s   | 17–24 s, every package | 1.1–2.2 s      |
| Graviton4   | 1.0 s   | 17–24 s, every package | 1.1–2.2 s      |

The Graviton3 and 4 reload every package because their volume is a copy, not
because of the CPU. All three compute the same action keys as a fresh server
that analyzed `//...`. One producer on Graviton2 can serve every node type of
the pool.

Three dumps of one live server (about 2.5 GB each) share little: GC moves the
heap between them.

| Dump against the first           | 4 KiB blocks shared | 64 KiB | 1 MiB  |
| -------------------------------- | ------------------- | ------ | ------ |
| after the same analysis again    | 58.8 %              | 41.0 % | 27.4 % |
| after a change to one BUILD file | 37.4 %              | 20.2 % | 10.0 % |

Incremental dumps and chunking the images in the CAS would save less than
they cost; a node takes the whole compressed dump (about 700 MB) and a block
image of the volume.

## A generation reaching a new node

`local/ephemeral/blockimg` (kept in Cosmos) measures how a node that never warmed anything
gets a warm generation. A `c6g.4xlarge` producer analyzes cosmos (3,333
targets, 11,403 packages) cold on its own ext4 data volume in 194 s and dumps
the server (713 MB with zstd). That volume then reaches fresh nodes two ways:
`e2image -ra` split into 256 MiB zstd chunks fetched 16 at a time over the
VPC, and an EBS snapshot turned into a new volume. Each node restores the
server and analyzes `//...` three times.

Every destination analyzed with `0 packages loaded`: a block image keeps the
inodes and ctimes Bazel compares, so passes 2 and 3 take about 1 s, and
`e2fsck -fn` found every image clean. A production generation, with three
output bases, holds 53 GB; the one measured holds one output base, which is
what a node dedicated to one job type needs.

| Destination                                        | Volume               | Transfer                 | Dump + restore | Pass 1 | Until a warm job |
| -------------------------------------------------- | -------------------- | ------------------------ | -------------- | ------ | ---------------- |
| `c7g.2xlarge`, gp3 6,000 IOPS 500 MB/s, ext4       | 27 GB (17.1 GB zstd) | 57 s                     | 5.6 + 1.4 s    | 23.8 s | ~1.5 min         |
| `c7gd.2xlarge`, instance NVMe, ext4                | 27 GB                | 101 s                    | 8.2 + 7.9 s    | 6.9 s  | ~2 min           |
| `c7g.2xlarge`, gp3, without the repository cache   | 19 GB (9.6 GB zstd)  | 44 s                     | 5.6 + 2.6 s    | 20.1 s | ~1.2 min         |
| `c7gd.2xlarge`, NVMe, without the repository cache | 19 GB                | 73 s                     | 5.9 + 4.3 s    | 4.8 s  | ~1.5 min         |
| `c7g.2xlarge`, volume from an EBS snapshot (lazy)  | 27 GB                | 17 s create + 3 s attach | 103 + 2.3 s    | 13.5 s | ~2.3 min         |

- **The node's disk is the limit, not the network.** Fetching the 17.1 GB of
  chunks into `/dev/null` takes 14.5 s (about 1.2 GB/s), and 14.5 s with zstd
  decompression too. The rest is writing: gp3 at 500 MB/s beats the
  instance NVMe of a `c7gd.2xlarge`. Fedora's btrfs root, with zstd
  compression, took 238 s for the same image, so the harness writes to an ext4
  spare disk. A `c7g.2xlarge` sustains 312.5 MB/s of EBS after its daily
  30-minute burst at 1,250 MB/s.
- **The repository cache can stay behind.** A restored server reloads nothing,
  and its 8 GB of downloaded archives are only read when a repo is fetched
  again, which then downloads it. Without it the image shrinks by 44%.
- **Pass 1 pays for cold metadata.** On 16 GB nodes the written image pushes
  the inode tables out of the page cache, so the first analysis stats from
  disk: 20–24 s on gp3, 5–7 s on NVMe.
- **A snapshot volume is ready in 20 s but reads lazily.** Every block not yet
  read comes from S3: decompressing the dump took 103 s at about 7 MB/s,
  analysis then only 13.5 s, and reading every used block took 1,161 s. A job
  that reads much of the disk would pay that rate. Shipping the dump over the
  network and taking only the files from the snapshot would put a warm job at
  about 45 s, not measured. The producer's snapshot took 263 s.

## Cold start of a CI node

Since 2026-12-01 11:59 UTC a new node opens with one image, the one most
waiting pods need, and takes the rest afterwards
([snapshot.md](snapshot.md#node-prefetch-ferris-runner-prefetch)). Every node that
joined that day and finished its prefetch, with a gp3 volume at 500 MB/s (six
`x2gd.4xlarge`, and in `ci-ephemeral` after it an `r6gd.8xlarge` and an
`x2gd.8xlarge`), from Prometheus (`kube_node_created`, the `ferris-generation`
taint, the prefetch pods), to a scrape of 15 s. Seconds since the node joined;
the request for it takes about 50 s more.

| Group        | When   | Nodes | Open to jobs | Every image there |
| ------------ | ------ | ----: | ------------ | ----------------- |
| ci-ephemeral | before |     1 | 358          | 336               |
| ci-ephemeral | after  |     3 | 160–175      | 348–368           |
| ci-protected | before |     1 | 452          | 427               |
| ci-protected | after  |     3 | 157–165      | 440–459           |

- **The first jobs start in less than half the time**, 161 to 179 s after the
  node joins, and **the last image arrives 12 to 32 s later than before**: the
  leader looks every 30 s, so it passes between the two prefetches. A pipeline
  that asks for all five images at once waits about as long as it did.
- **The volume is the limit.** During a prefetch it writes at 481 MB/s on
  average and 511 at most, of the 500 it is configured for (57.7 GB in two
  minutes), at 70 to 76 % busy, while the network brings 145 MB/s, the CPU is
  75 % idle and the instance's own NVMe is unused. The `r6gd.8xlarge`,
  whose EBS goes to 1,187 MB/s, took as long as the others: it is the
  volume's setting and not the instance. `x2gd.4xlarge` takes
  594 MB/s of EBS at most, so a faster volume there gives a fifth at best; what
  is left is the instance's disk, and the `c7gd.2xlarge` measured above was slower
  on it than on gp3, so it has to be measured on `x2gd` first.
- Two more nodes went before their first prefetch finished, and one whose
  address a later node took had its times mixed; they are not in the table. Why
  the two went was not looked at.
- The tie is the usual case: a pipeline has one pod of each job waiting, so
  the image that comes first is the first of `FERRIS_PREFETCH_JOBS`.

## Central producers from warm profiles

Which servers to keep warm is learned, not configured. `GET
/api/warm-profiles` (and the MCP tool `rbe_warm_profiles`) groups the CI
builds of the last day by what decides whether a restored server serves them:
Bazel binary, workspace, startup options and every option that shapes the
analysis. When the producers were designed, cosmos gave three profiles, and
showed `quality:format` and `quality:gazelle` served by the lint server
(today there are four main ones: format/gazelle, lint, build and test):

| Profile | Jobs                                                | Builds a day |
| ------- | --------------------------------------------------- | ------------ |
| lint    | `quality:lint`, `quality:format`, `quality:gazelle` | ~590         |
| build   | `quality:build`                                     | ~260         |
| test    | `quality:test`                                      | ~265         |

`build` and `test` differ only in test options: alternating them on one server
discards the analysis (5–7 s instead of 1–2 s) but reloads no package, so one
image could serve both at about 5 s a job. They stay apart.

The leader of rbe-cache launches one Job per profile whose image is behind
the newest build of the default branch (`.k8s/ferrisrbe/rbe-snapshot-job.yaml`)
on the Graviton2 node group `rbe-snapshot-arm64-g2-1f`, and each Job runs one
round of `ferris-runner produce --once`. It leases its profile of a repository it
may clone (see [Leases and images](#leases-and-images)),
replays it (`bazel --ignore_all_rc_files <startup options> <command>
<reporting flags> <options> -- <patterns>`, tagged
`--build_metadata=FERRIS_PROFILE=<id>`) in its own thin volume mounted where
the jobs have their cache, and on every new commit of the default branch
checkpoints the server, snapshots the volume and pushes it with `snapshot
image push --name warm/<profile>/<generation>`, then announces the image
with a lease call right away. The profile's `warmed.replays` in
`/api/warm-profiles` tells whether a replay really falls in it; when it does
not, the jobs' clients would start another server.

The runner's `pre_build_script` runs `ferris-runner job-warm <type>` as root
([snapshot.md](snapshot.md#job-pods-ferris-runner-job-warm-type)). It asks `GET /api/warm-images` for
the job's `JOB_NAME` (`CI_JOB_NAME` until the next release) and pulls that image once per node, unless the
leader's prefetch on the node already did
([snapshot.md](snapshot.md#node-prefetch-ferris-runner-prefetch)). It mounts the
image read-only as the overlay's lower layer and resumes the server from it.

### Block images in the CAS

`ferris-runner image push --name <name> <device>` keeps a volume in FerrisBuild
itself, without a bucket of its own: `e2image -ra` copies the used blocks
into a sparse file, which is cut into 64 MiB chunks at fixed offsets, and
each chunk holding data is compressed and stored in the CAS unless it is
already there. A block nobody wrote since the last generation lands in the
same chunk with the same bytes, so a generation uploads only the chunks that
changed; the push reports how many. The manifest is recorded in the Action
Cache under the name, so it stays within the caller's tenant. With
`FERRIS_API_URL` the chunks go to S3 directly (`PUT /api/cas/blobs`), not
through the server's disk, and the manifest is recorded only once S3 holds
every chunk it names (docs/snapshot.md).

`ferris-runner image pull --name <name> <file>` rebuilds the sparse file,
verifying each chunk against its digest, and prints the metadata given to
`push --meta`. With `FERRIS_API_URL` it reads the chunks straight from S3
through `POST /api/cas/urls`, so twenty nodes fetching a 10 GB image do not
share the server's bandwidth with every build; a chunk without a URL, or
whose URL fails, comes over ByteStream.

### Leases and images

Producers take their profiles from FerrisBuild instead of by ordinal. `POST
/api/warm-leases` with `{"producer", "current", "repos", "cache_dir",
"published"}` leases one of the profiles the caller may see whose repository
is in `repos` and whose workspace and output base lie under `cache_dir`. A
producer keeps `current` while it ranks within as many places as there are
live producers, so a reordering among the warmed profiles makes nobody throw
away a warm volume; one that drops out gives way to the best ranked profile
nobody holds. A lease lasts 15 minutes and producers renew it with every
round, sending in `published` the image of their newest generation
(`{"image", "commit", "generation"}`).

`GET /api/warm-images?job=<JOB_NAME>&repo=<REPO_URL>` answers the
published image of the profile that served most of that job's builds, with
the profile, so the job pod knows what to pull and where it mounts; `404`
when no image serves it. With `&fallback=true` a job no profile serves gets
the repository's newest image instead, marked `"fallback": true`: its
checkout and external repos save the job a clone and the fetches, but its
servers are another job's, so the job pod resumes none. Profiles are recomputed from the builds at most
every 5 minutes. Leases and images live in the leader's memory: a new leader,
or one whose producers all stopped, lets each producer keep what it names for
one lease period, and their renewals publish their images again.

## Proposed design

What was built differs in its details; [snapshot.md](snapshot.md) documents
it: generations live in `/var/lib/ferris/gen/<id>` with their dumps
decompressed in `images/<id>`, the thin volumes are dm-thin driven directly
(no LVM), and producers dump with `--leave-running` instead of resuming.

- **Generations on the node.** `/var/lib/ferris/generations/<id>` holds the
  output user root, the repo contents cache, the checkout and the compressed
  dump of one warm server, never changes once published, and is mounted
  read-only once. Next to it, the dump decompressed once for that generation.
- **A producer per node.** A long-lived runner keeps a warm server on an LVM
  thin volume on the node's disk and publishes a generation from time to time:
  it takes the output base lock, checkpoints, takes a thin snapshot of the
  volume and resumes.
- **A pod per job, with no runner tags.** Privileged, on a node that has a
  generation. It mounts an overlay with the generation as lower layer
  (`xino=off`) and an `emptyDir` as upper layer at the paths the server had,
  restores from the node's decompressed images, then runs the job and is
  discarded. GitLab's Kubernetes executor creates it.
- **Memory.** About 3 GB per pod with the shrunk heap, plus what the job uses.
- **New nodes.** A spot node starts without a generation and takes one as a
  block image (see above) once; pods on it then start warm.

## Still to measure

- Bazel writing into the overlay over a whole job: a copied-up file gets a new
  inode, which is correct for a file Bazel itself rewrote, and with `xino=off`
  inode numbers are not unique across layers, which Bazel does not rely on.
- Pod start-up with the Kubernetes executor: scheduling, the overlay mount,
  the resume.
- How often to publish a generation, and what an older generation costs a job
  (the packages and actions that changed since).

## Lazy block device canary (`nbd-daemon`, 1 MiB chunks)

With eager pulls, opening a fresh CI node is bottlenecked by writing 25–45 GB
of warm ext4 images to the node's gp3 volume at 500 MB/s (160–175 s to open for
the first job, ~350 s for all images). The lazy block device (`ferris-runner
nbd-daemon`) serves each warm image read-only over `/dev/nbdX` backed by a
sparse cache in `FERRIS_CENTRAL_DIR`, hydrates the CRIU dump extents first so
`prefetch` can lift `ferris-generation` in seconds, and fetches the remaining
working set on demand while hydrating in the background.

### Chunk size transition (64 MiB → 1 MiB)

`ferris-runner produce` publishes with **1 MiB** chunks by default
(`--chunk-bytes 1048576` / `FERRIS_CHUNK_BYTES`), chosen from working-set
traces (with 64 MiB chunks a cold node fetches nearly the whole image, while
1 MiB cuts cold-node bytes 3–7x and producer upload bytes 4–6x per round):

- **Backward compatibility:** `ImageManifest` records `chunk_bytes`. Eager
  `ferris-runner image pull` reads both 64 MiB and 1 MiB generations without
  change (`BaseImage::open` skips reflink reuse when `chunk_bytes` differs and
  pulls the new layout cleanly).
- **`push --base` across layouts:** the first 1 MiB producer round per profile
  sees a 64 MiB base, logs `pushing without the base ...: another layout`, and
  uploads one full 1 MiB generation; every subsequent 1 MiB round inherits
  unchanged 1 MiB chunks via FIEMAP reflinks.

### Canary scope and isolation

The canary is restricted to the `ci-ephemeral` node group; `ci-protected` stays
on eager pulls:

1. **DaemonSet (`.k8s/ferrisrbe/rbe-nbd-daemonset.yaml`):** scheduled only on
   `workload=ci-ephemeral` (`arm64`), tolerating `ci-ephemeral` and
   `ferris-generation`. Its privileged `load-nbd` `initContainer` (`hostPID:
   true`) loads `nbd.ko` via `nsenter --target 1 --mount -- modprobe nbd` on
   AL2023 nodes without touching AWS launch templates, and waits for `/dev/nbd0`
   before starting `nbd-daemon`. Not listed in `.k8s/ferrisrbe/kustomization.yaml`
   during the canary so it is applied and removed explicitly.
2. **Job pods (`.k8s/gitlab/ephemeral/runner.yaml`):** sets `FERRIS_LAZY_BLOCKS=1`
   only in the `ephemeral-arm64` runner config (`protected-arm64` is unchanged).
3. **Prefetch (`.k8s/ferrisrbe/rbe-cache-statefulset.yaml`):** sets
   `FERRIS_PREFETCH_LAZY_BLOCKS=1` on `rbe-cache`. On `ci-ephemeral`, prefetch
   Jobs register the image with `nbd-daemon` and wait only for CRIU dump extents.
   On `ci-protected` (where `rbe-nbd-daemon` is absent), `ferris-runner prefetch`
   waits once for `nbd.sock` (`FERRIS_NBD_CONNECT_WAIT_SECS`, 15 s default) and
   falls back to eager `image pull` for every image in the batch.

### Pre-canary baseline (2026-12-02 to 2026-12-09, 64 MiB eager)

Recorded from production Prometheus before enabling the canary (panels live in
the `Lazy blocks (NBD canary)` row of `ferrisrbe-cache.json`):

| Signal | Series | 7-day baseline |
| --- | --- | --- |
| Node cold start (`rbe-snapshot-arm64-g2-1f`) | `rbe_node_group_cold_start_duration_seconds` | p50 **43.9 s**, p90 **113.9 s**, mean **58.4 s** (21 starts) |
| Node cold start (`rbe-workers-arm64-spot-v4`) | `rbe_node_group_cold_start_duration_seconds` | p50 **45.0 s**, p90 **57.0 s**, mean **45.1 s** (23 starts) |
| Node cold start (`ci-ephemeral-arm64-spot-v6`) | `gitlab_runner_scaler_node_group_cold_start_duration_seconds` | p50 **90.0 s**, p90 **114.0 s** (1 recorded start) |
| Job wait + warm-up (`ephemeral-arm64`, `0CrMvarFj`) | `gitlab_runner_job_stage_duration_seconds{stage="prepare_script"}` | p50 **8.6 s**, p90 **159.4 s**, p95 **244.6 s**, mean **40.2 s** (5,930 jobs) |
| Job wait + warm-up (`protected-arm64`, `xO9r42iTn`) | `gitlab_runner_job_stage_duration_seconds{stage="prepare_script"}` | p50 **7.8 s**, p90 **163.7 s**, p95 **251.7 s**, mean **40.9 s** (1,330 jobs) |
| Job queue wait (`ephemeral-arm64`) | `gitlab_runner_job_queue_duration_seconds` | p50 **1.4 s**, p90 **3.5 s** |
| Warm build duration (`image="warm"`, `status="success"`) | `rbe_bes_build_duration_seconds` | p50 **16.4 s**, p90 **214.6 s** (390 builds) |
| Cold build duration (`image="cold"`, `status="success"`) | `rbe_bes_build_duration_seconds` | p50 **147.0 s**, p90 **284.7 s** (129 builds) |
| Mean `job-warm` time (`build` / `lint` / `test`) | `ferris_job_warmup_seconds_total / ferris_job_warmups_total` | **9.0 s** / **11.3 s** / **4.6 s** (8 failures / 6,098 warm-ups = 0.13%) |
| Producer round upload per profile | `rbe_warm_round_bytes_total / rbe_warm_rounds_total` | **0.88–6.93 GB/round** (64 MiB chunks) |
| S3 CAS tier ops/day | `rbe_cas_tier_op_seconds_count` | `read` 20.4 M/d, `find_missing` 1.56 M/d, `renew` 369 k/d, `upload` 17.8 k/d |

### Activation criteria and rollout order

1. **Wait for 1 MiB images:** after the `gitlab-runner` image deploys, verify at
   least one producer round per main profile (`build`, `test`, `lint`) has
   published a 1 MiB generation (`rbe_warm_round_bytes_total` drops to ~1/4–1/6
   of the 64 MiB baseline on subsequent rounds, and eager jobs continue with
   `0 packages loaded`).
2. **Apply the canary DaemonSet** on `ci-ephemeral` (`kubectl apply -f
   .k8s/ferrisrbe/rbe-nbd-daemonset.yaml`) and verify `rbe-nbd-daemon` pods pass
   `load-nbd` and `/healthz`, exporting `ferris_nbd_*` metrics to Prometheus.
3. **Evaluate over 24–48 h of real traffic** in the `Lazy blocks (NBD canary)`
   row of `ferrisrbe-cache.json`:
   - `prepare_script` p90/p95 on `ephemeral-arm64` drops well below the
     159 s / 245 s baseline on cold nodes (target: node open in < 45 s).
   - `ferris_nbd_eio_total` stays **0**, and no node shows processes stuck in
     uninterruptible sleep (`D` state) on `/dev/nbd*`.
   - `rbe_bes_build_duration_seconds{image="warm",status="success"}` p50/p90
     stays within ~10% of the 16.4 s / 214.6 s baseline (no regression from
     on-demand chunk faults).
   - `ferris_job_warmups_total{result="failed"}` does not rise above baseline
     (0.13%), and `ferris_nbd_disk_full_skips_total` stays low (no node runs
     short of `FERRIS_CENTRAL_MIN_FREE`).
   - `rbe_cas_tier_op_seconds_count` / `image_gc` renewal time remains within
     the budget modeled in `local/lazy/INFORME.md`.
4. **Promote beyond canary:** only after all criteria above hold, add
   `rbe-nbd-daemonset.yaml` to `.k8s/ferrisrbe/kustomization.yaml` and decide
   whether to extend the DaemonSet and `FERRIS_LAZY_BLOCKS=1` to `ci-protected`.

### Rollback procedure

Rollback requires **removing the two environment variables and deleting the
DaemonSet** (1 MiB images stay valid for eager `pull`, so reverting the producer
chunk size is not required for an emergency rollback):

1. Remove `FERRIS_LAZY_BLOCKS=1` from `.k8s/gitlab/ephemeral/runner.yaml` (bump
   `gitlab-runner-ephemeral/config-revision`) and `FERRIS_PREFETCH_LAZY_BLOCKS`
   from `.k8s/ferrisrbe/rbe-cache-statefulset.yaml` (or unset both live while
   the revert MR merges). New job pods and prefetch Jobs immediately switch back
   to eager `image pull`.
2. Delete the canary DaemonSet: `kubectl -n gitlab delete daemonset rbe-nbd-daemon`.
   `SIGTERM` triggers a clean drain (`terminationGracePeriodSeconds: 60`),
   disconnecting idle `/dev/nbdX` devices without disrupting running jobs whose
   mounts remain active until pod exit.
3. Optional: if 1 MiB chunk GC/S3 overhead ever becomes an issue, pass
   `--chunk-bytes 67108864` (or `FERRIS_CHUNK_BYTES=67108864`) in
   `.k8s/ferrisrbe/rbe-snapshot-job.yaml`; the next producer round transitions
   back to 64 MiB cleanly without base reuse.
