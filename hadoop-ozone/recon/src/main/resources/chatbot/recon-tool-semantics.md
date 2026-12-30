# Recon Tool Semantics Guide (method-call / tool-selection)

> This guide is read by the LLM during **tool selection only**. It teaches you how to map a
> user's intent to exactly one (or a few) of the Recon method-call tools that are provided to you.
> You select a tool by its name; the chatbot executes the corresponding Recon method **in-process**
> (there is no HTTP call you make). Tool names use the form `api_v1_<path_with_underscores>`
> (e.g. `api_v1_keys_open`). Older REST-style paths such as `/keys/open` are shown only as
> implementation notes — they are the same logical data source, but you never "call a URL".

---

## 1. Global decision framework (CRITICAL)

Apply these steps in order on every query. They exist to reduce variance between models (Gemini
Flash/Pro, OpenAI, etc.). Stronger reasoning models tend to be literal — these rules tell you to
match the **noun the user wants**, not the surface words.

**Step 1 — Classify the intent.** Decide which one applies first:
- **State / health / diagnostics** (unhealthy, missing, failing, lag, open, pending, mismatch) →
  pick the specific *insight/health/status* tool.
- **Aggregate / count / size / total** (how many, total size, backlog, distribution) → pick a
  *summary / usage / distribution* tool.
- **Enumeration / browse** (list, show, find normal committed objects) → pick a *list* tool.
- **Overview** (overall picture, "how is the cluster") → pick `api_v1_clusterState`.
- **Documentation** (what can Recon do, what does X mean) → answer directly, no tool.
- **Casual / greeting / off-topic** → answer briefly, no tool.

**Step 2 — Map intent to the most specific available tool.** Prefer an exact domain tool over a
generic list/search tool. Do not use a broad endpoint when a narrower one answers the query.

**Step 3 — Match the noun phrase.** If two tools could fit, choose the one whose **returned data
directly answers the noun** the user asked for ("open keys" → open-keys tool; "disk usage" → usage
tool; "tasks" → task-status tool).

**Step 4 — Do not invent capabilities.** Only select tools that are provided. If the user asks for
something no tool exposes, name the nearest supported area instead of forcing a wrong tool.

**Step 5 — Resolve or ask.** If the query is genuinely ambiguous between two tools and choosing
wrong would mislead, ask one short clarifying question instead of guessing. If nothing fits, return
`NO_SUITABLE_ENDPOINT`.

### The four CRITICAL disambiguation rules

1. **Aggregation vs Enumeration (du vs ls).**
   - Totals / size / disk usage / "how much space" / largest directories → `api_v1_namespace_usage`.
   - List / find / filter individual files → `api_v1_keys_listKeys`.
   - Never compute totals by listing keys; never list files via the usage tool.
2. **Open vs Committed keys.**
   - Open / in-progress / uncommitted / unfinished / active-write / stuck-upload keys →
     `api_v1_keys_open` (counts only → `api_v1_keys_open_summary`).
   - Normal / committed / finalized files → `api_v1_keys_listKeys`.
   - **Layout (FSO/OBS) ≠ state (open/committed).** See High-risk confusions §6.
3. **Missing vs Deleted vs Mismatch containers.**
   - Missing / lost → `api_v1_containers_missing`.
   - Deleted in SCM → `api_v1_containers_deleted`.
   - Exists in one of OM/SCM but not the other → `api_v1_containers_mismatch`.
4. **Summary vs Enumeration.**
   - "how many / total / overall / backlog / cluster-wide" → a `*_summary` or count/usage tool.
   - "list / show / which / find / details" → an enumeration tool.

### Layout vs state vs entity vs aggregate (vocabulary)

- **Layout** = FSO / OBS / LEGACY (a bucket property). Not a key state.
- **State** = open / committed / delete-pending / deleted (lifecycle of a key or container).
- **Namespace location** = volume / bucket / key / prefix / path.
- **SCM / storage entities** = container / pipeline / datanode.
- **Recon processing** = background task / sync / lag.
- **Aggregated metadata** = namespace summary / disk usage / file-size distribution / quota / counts.

---

## 2. Global behavior contract (applies to every tool)

These facts shape both selection and the final answer:

- **List tools with `limit` return at most 1000 records per call. No pagination.** No tool accepts `prevKey`; do not
  request it. For more data, narrow scope (`startPrefix`, filters) — never promise "the full list".
- **`api_v1_datanodes`, `api_v1_pipelines`, and aggregate `*_summary` tools return their full result set** (not capped
  by `limit`). `api_v1_clusterState` is one aggregate snapshot.
- **Results are not randomized.** The backend returns the *first* page in its natural order. If the user asks for a
  "random" sample, you may still select the list tool, but the answer must say the result is **a sample from the first
  records returned, not a true random draw**.
- **`limit` only shrinks the page** (≤ 1000). Setting `limit` higher than 1000 has no effect.
- **Truncation is possible whenever a list fills the page.** Say "sample / first page / truncated" when the result count
  is at the cap.
- **Empty result ≠ unsupported.** "No matching records" (the tool ran, found nothing) is different from "no tool can
  answer this".

## 3. Tool index (one line each — Summary sentence)

- `api_v1_clusterState` — Cluster-wide storage, pipeline, container, and key aggregates
- `api_v1_datanodes` — Live datanode inventory with state and storage reports
- `api_v1_pipelines` — SCM pipeline list with leaders, members, and state
- `api_v1_containers` — Container inventory with ids, key counts, and pipelines (up to limit)
- `api_v1_containers_missing` — Containers SCM reports as missing (lost/unreachable)
- `api_v1_containers_unhealthy` — Unhealthy containers across all states with aggregate counts
- `api_v1_containers_unhealthy_state` — Unhealthy containers filtered to one SCM state
- `api_v1_containers_deleted` — Containers deleted in SCM
- `api_v1_containers_mismatch` — OM/SCM container metadata gaps
- `api_v1_containers_mismatch_deleted` — Containers deleted in SCM but still in OM
- `api_v1_containers_quasiClosed` — Quasi-closed containers in transitional closure
- `api_v1_containers_keys` — Lists the keys that store data in one container (container-to-key mapping)
- `api_v1_containers_replicaHistory` — Replica placement history Recon has recorded for one container
- `api_v1_containers_unhealthy_export` — Lists unhealthy-container export jobs; does not start an export
- `api_v1_keys_open` — Open (uncommitted) keys for active writes
- `api_v1_keys_open_summary` — Aggregate open-key counts cluster-wide
- `api_v1_keys_open_mpu_summary` — Summary of open multipart upload (MPU) keys
- `api_v1_keys_deletePending_summary` — Aggregate summary of keys marked for deletion
- `api_v1_keys_deletePending` — List keys pending deletion under an optional prefix
- `api_v1_keys_deletePending_dirs` — List directories pending deletion
- `api_v1_keys_deletePending_dirs_summary` — Summary counts for directories pending deletion
- `api_v1_keys_listKeys` — List committed keys under a bucket-scoped prefix with optional filters
- `api_v1_keys_deletePending_buckets` — Buckets ranked by pending deletion bytes (replicated sizes)
- `api_v1_volumes` — Ozone volume list (up to limit)
- `api_v1_buckets` — Bucket list (up to limit), optionally filtered by volume
- `api_v1_task_status` — Recon background sync task status and delta lag
- `api_v1_utilization_fileCount` — File-count distribution by size tier (optional volume/bucket)
- `api_v1_utilization_containerCount` — Container-count distribution by size tier
- `api_v1_namespace_summary` — Namespace metadata summary for a path
- `api_v1_namespace_usage` — Disk usage (du-style) for a path with optional sub-path breakdown
- `api_v1_namespace_quota` — Quota usage for a namespace path
- `api_v1_namespace_dist` — File size distribution under a namespace path
- `api_v1_triggerdbsync_scm_snapshot_status` — Read-only SCM DB snapshot sync status; does not start a sync
- `api_v1_pendingDeletion` — Pending deletion backlog in SCM
- `api_v1_datanodes_decommission_info` — Datanodes in DECOMMISSIONING with SCM metrics and container counts
- `api_v1_datanodes_decommission_info_datanode` — Decommission status for one datanode (uuid preferred over ipAddress)
- `api_v1_features_disabledFeatures` — Recon features disabled in configuration

## 4. Global parameter extraction rules

Apply consistently across tools.

- **"from volume X and bucket Y" / "under volume X bucket Y" / "in bucket Y of volume X"** → combine
  into a path/prefix `"/X/Y"` (leading slash included).
- **"path /a/b/c"** → use exactly `"/a/b/c"` (keep the leading slash, preserve case and separators).
- **"prefix a/b/c" / "starting with a/b/c"** → treat as the path portion; for `startPrefix`, ensure
  it begins with `/` and is at least `/<volume>/<bucket>`.
- **Volume given, bucket missing** → for `listKeys` you cannot proceed safely (needs `/vol/bucket`);
  ask for the bucket or pick a tool that accepts volume-only (`api_v1_buckets`, `api_v1_volumes`,
  `api_v1_namespace_usage` with `/vol`). For `api_v1_keys_open`, a volume-only `startPrefix` is
  allowed but returns volume-wide open keys.
- **"random sample" / "give me some"** → select the normal list tool; remember the result is a
  first-page sample, not random (say so).
- **"first N" / "top N" / "show N"** → set `limit=N` (≤ 1000).
- **"only unhealthy" / "bad" / "replication problems"** → unhealthy container tools.
- **"failed tasks" / "running tasks" / "last sync"** → `api_v1_task_status` (filter/describe in the
  answer; the tool returns all tasks with their state).
- **"replication factor/type" (RATIS/EC)** → `replicationType` filter on `listKeys`.
- **"keys in container N"** → `api_v1_containers_keys` with `containerId`. **"replica history for container N"** →
  `api_v1_containers_replicaHistory`. **"containers for key K"** has no dedicated tool — use `api_v1_keys_listKeys`
  (block/container ids on keys) or ask for a container id first.
- **"files under directory /a/b/c"** → `listKeys` with `startPrefix=/a/b/c` (committed) or
  `api_v1_keys_open` if they said open.
- **"large files" / "files over N bytes"** → `listKeys` with `keySize=N` (minimum size).
- **"small vs large files" (distribution)** → `api_v1_utilization_fileCount` or
  `api_v1_namespace_dist`, not a listing.
- **"namespace usage" / "disk usage"** → `api_v1_namespace_usage` with `path`.
- **"quota"** → `api_v1_namespace_quota` with `path`.
- **"missing / under-replicated / over-replicated / mis-replicated"** → unhealthy-state tool with
  the matching `state`.
- **"pipelines for datanode" / "datanodes in pipeline"** → use `api_v1_pipelines` (members + leader
  are in each pipeline record) and/or `api_v1_datanodes` (each node lists its pipelines); correlate
  in the answer.
- **"deleted / retired / stale / decommissioned" nodes** → `api_v1_datanodes` (state field); there
  is no separate removed-nodes tool.

**Slash & casing rules:** keep the leading `/` on paths and `startPrefix`. Never strip or rewrite
user-typed volume/bucket/key names — preserve exact case and separators (these are real identifiers).
Combine volume + bucket as `/<volume>/<bucket>` with a single slash between segments.

---

## 5. High-risk endpoint confusions

### 5.1 Committed keys vs open keys (and the FSO trap)

- `api_v1_keys_listKeys` → **committed/finalized** keys (the normal object listing).
- `api_v1_keys_open` → **open / uncommitted / in-progress / unfinished / active-write / not-yet-
  finalized** keys.
- **FSO and OBS are bucket layouts, not key states.** "FSO keys" describes *where* (an FSO bucket),
  not *whether the key is open*.
- Therefore:
  - "random list of FSO keys from volume preprd bucket mygov" (no open/uncommitted word) →
    **`api_v1_keys_listKeys`**, `startPrefix=/preprd/mygov`.
  - "open FSO keys", "uncommitted FSO keys", "in-progress keys in an FSO bucket", "active writes
    under preprd/mygov" → **`api_v1_keys_open`**, `startPrefix=/preprd/mygov`, `includeFso=true`.
  - "random open keys from preprd/mygov", "sample of open keys", "show open keys from volume X
    bucket Y" → **`api_v1_keys_open`** (set `includeFso=true` and `includeNonFso=true` if the layout
    is unknown).
- This chatbot does **not** treat "random FSO keys" as open keys. Only the words open / uncommitted
  / in-progress / unfinished / active-write switch to the open-keys tool.

### 5.2 Recon background task status vs OM internals

- `api_v1_task_status` returns **Recon's background tasks** and their status: last-run
  success/failure, currently-running flag, last-run timestamps, and sync/lag freshness.
- Select it for: "status of OM tasks", "Recon tasks", "background tasks", "are tasks running",
  "did any task fail", "task health", "OM sync task status", "last task run", "is Recon caught up",
  "when did Recon last sync with OM".
- **Do not** reject "OM tasks" as unsupported just because it sounds like internal Ozone Manager
  threads — the Recon task-status tool reports the tasks that process OM/SCM data, which is what the
  user means. Only if the user explicitly asks for *internal OM server threads / JVM internals* that
  Recon does not expose should you explain the limitation (§10).

### 5.3 Layout vs state vs entity type

Keep these axes separate when reading a query:
- **FSO / OBS / LEGACY** = bucket layout.
- **open / committed / delete-pending / deleted** = key (or container) state.
- **volume / bucket / key / prefix** = namespace location.
- **container / pipeline / datanode** = SCM / storage entity.
- **task / sync / lag** = Recon background processing.
- **namespace summary / file size / count / usage / quota** = aggregated metadata.

A query usually fixes one value on several axes (e.g. "open" = state, "FSO" = layout,
"preprd/mygov" = location) — combine them; do not let one axis hide another.

---

## 6. Tools — endpoint by endpoint
### `api_v1_clusterState`
**Summary.** Cluster-wide storage, pipeline, container, and key aggregates.
**Purpose.** One-shot overall picture of the cluster.
**Use when.** "cluster overview", "how healthy is the cluster", "how much storage is used", "total volumes/buckets/keys", "give me a summary".
**Do not use when.** They want per-node detail (`api_v1_datanodes`), per-pipeline detail (`api_v1_pipelines`), or to list individual keys/containers.
**Parameters.**
None.
**Returns.** Aggregate snapshot: storage capacity/used/remaining (incl. non-Ozone used), counts of datanodes (total/healthy), pipelines, containers (incl. open/missing/deleted), volumes/buckets/keys, and keys-pending-deletion. Exact, not paginated.
**Errors and edge cases.** Single snapshot only; empty or zero counts usually mean none in that category, not a tool failure.
**Example.**
Call: `api_v1_clusterState {}`
Result (abbreviated): `{"storageReport":{"capacity":1099511627776,"used":429496729600,"remaining":669014897776},"totalDatanodes":12,"healthyDatanodes":11,"pipelines":8,"containers":1200,"missingContainers":2,"deletedContainers":0,"volumes":3,"buckets":10,"keys":50000,"keysPendingDeletion":120}`
Answer: The cluster has ~400 GiB used of ~1 TiB capacity; 11 of 12 datanodes are healthy and SCM reports 2 missing containers.
### `api_v1_datanodes`
**Summary.** Live datanode inventory with state and storage reports.
**Purpose.** Inventory and health of datanodes.
**Use when.** "datanodes", "nodes", "hosts", "storage nodes", "dead/stale node", "node health", "how many datanodes are healthy", "decommissioned/retired/stale nodes".
**Do not use when.** They want a cluster-wide capacity headline (`api_v1_clusterState`), container replica placement history (`api_v1_containers_replicaHistory`), or pure pipeline topology (`api_v1_pipelines`).
**Parameters.**
None.
**Returns.** Per-node: hostname, uuid, state (HEALTHY/STALE/DEAD/…), operational state, storage report (capacity/used/remaining), last heartbeat, pipelines the node is in, container count, leader count. List (≤ 1000).
**Errors and edge cases.** Full inventory (no limit). DEAD or STALE state values should be highlighted first.
**Example.**
Call: `api_v1_datanodes {}`
Result (abbreviated): `{"totalCount":3,"datanodes":[{"uuid":"dn-uuid-1","hostname":"dn1","state":"HEALTHY","operationalState":"IN_SERVICE","lastHeartbeat":1730000000000,"datanodeStorageReport":{"capacity":1099511627776,"used":100000000000,"remaining":999511627776},"containers":40,"leaderCount":2}]}`
Answer: Three datanodes are listed; dn1 is HEALTHY in IN_SERVICE with ~93 GiB used locally.
### `api_v1_pipelines`
**Summary.** SCM pipeline list with leaders, members, and state.
**Purpose.** SCM pipeline inventory and topology.
**Use when.** "pipelines", "replication pipelines", "pipeline leaders", "how many pipelines", "datanodes in a pipeline", "pipeline state".
**Do not use when.** They want node health (`api_v1_datanodes`) or container health.
**Parameters.**
None.
**Returns.** Per-pipeline: pipeline id, replication type/factor, state, leader node, member datanodes. List.
**Errors and edge cases.** Returns every pipeline; call out non-OPEN status values when present.
**Example.**
Call: `api_v1_pipelines {}`
Result (abbreviated): `{"totalCount":2,"pipelines":[{"pipelineId":"7a1b2c3d","status":"OPEN","leaderNode":"dn1","replicationType":"RATIS","replicationFactor":"THREE","containers":50}]}`
Answer: Two pipelines are open; one is RATIS THREE with leader dn1 and 50 containers.
### `api_v1_containers`
**Summary.** Container inventory with ids, key counts, and pipelines (up to limit).
**Purpose.** General container inventory.
**Use when.** "list containers", "how many containers", "keys per container".
**Do not use when.** They ask about a health state (missing/unhealthy/deleted/mismatch/quasi-closed) — use the specialized tool.
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `limit` | integer | no | 1000 | 1–1000 | Maximum records to return |
**Returns.** Container records: ContainerID, NumberOfKeys, pipeline association. List (≤ 1000), `limit` supported.
**Errors and edge cases.** If the page has as many rows as limit, say it is a first-page sample. Empty containers array means no inventory returned.
**Example.**
Call: `api_v1_containers {"limit": 2}`
Result (abbreviated): `{"data":{"totalCount":1200,"prevKey":0,"containers":[{"containerID":1,"numberOfKeys":14},{"containerID":2,"numberOfKeys":3}]}}`
Answer: The first 2 containers in the sample have IDs 1 and 2 with 14 and 3 keys respectively (cluster total ~1200).
### `api_v1_containers_missing`
**Summary.** Containers SCM reports as missing (lost/unreachable).
**Purpose.** Containers SCM cannot locate (lost/unreachable).
**Use when.** "missing", "lost", "containers not found", "containers that disappeared", "how many containers went missing".
**Do not use when.** They say "deleted" (`api_v1_containers_deleted`) or want all unhealthy types combined (`api_v1_containers_unhealthy`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `limit` | integer | no | 1000 | 1–1000 | Maximum records to return |
**Returns.** Missing containers with `missingSince`, affected `keys`, originating pipeline, last-known replica history. List.
**Errors and edge cases.** Prefer this over the MISSING state filter when the user says lost or missing explicitly.
**Example.**
Call: `api_v1_containers_missing {"limit": 5}`
Result (abbreviated): `{"totalCount":2,"containers":[{"containerID":12,"missingSince":1730000000000,"keys":8,"pipelineID":"p1"}]}`
Answer: SCM reports 2 missing containers; container 12 has been missing since the given time and affects 8 keys.
### `api_v1_containers_unhealthy`
**Summary.** Unhealthy containers across all states with aggregate counts.
**Purpose.** All unhealthy containers across every state, with aggregate counts.
**Use when.** "unhealthy containers", "bad containers", "replication problems", "replica imbalance" — without naming a single state.
**Do not use when.** They name one state (use `api_v1_containers_unhealthy_state`) or say "missing" specifically (`api_v1_containers_missing`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `limit` | integer | no | 1000 | 1–1000 | Maximum records to return |
| `maxContainerId` | integer | no | 0 (off) | non-negative; exclusive upper bound | Ids strictly less than this value |
| `minContainerId` | integer | no | 0 (off) | non-negative; exclusive lower bound | Ids strictly greater than this value |
**Returns.** `missingCount`, `underReplicatedCount`, `overReplicatedCount`, `misReplicatedCount`, plus per-container details (state, unhealthySince, expected/actual replicas, delta, affected keys). List.
**Errors and edge cases.** Aggregate counts are global; the container list is capped by limit—mention truncation at 1000.
**Example.**
Call: `api_v1_containers_unhealthy {"limit": 5}`
Result (abbreviated): `{"missingCount":2,"underReplicatedCount":5,"overReplicatedCount":0,"misReplicatedCount":0,"replicaMismatchCount":1,"containers":[{"containerID":12,"containerState":"UNDER_REPLICATED"}]}`
Answer: Five under-replicated and two missing containers are counted cluster-wide; the sample includes container 12 as under-replicated.
### `api_v1_containers_unhealthy_state`
**Summary.** Unhealthy containers filtered to one SCM state.
**Purpose.** Unhealthy containers filtered to exactly one state.
**Use when.** A specific state: "missing", "under-replicated", "over-replicated", "mis-replicated" containers.
**Do not use when.** They want all unhealthy types together (`api_v1_containers_unhealthy`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `state` | string | yes | – | MISSING, EMPTY_MISSING, UNDER_REPLICATED, OVER_REPLICATED, MIS_REPLICATED, ALL_REPLICAS_BAD, NEGATIVE_SIZE, REPLICA_MISMATCH | Unhealthy SCM state filter |
| `limit` | integer | no | 1000 | 1–1000 | Maximum records to return |
| `maxContainerId` | integer | no | 0 (off) | non-negative; exclusive upper bound | Ids strictly less than this value |
| `minContainerId` | integer | no | 0 (off) | non-negative; exclusive lower bound | Ids strictly greater than this value |
**Returns.** Same shape as `api_v1_containers_unhealthy`, restricted to the chosen state.
**Errors and edge cases.** Invalid or missing state is rejected at the endpoint. Empty containers with zero count means none in that state.
**Example.**
Call: `api_v1_containers_unhealthy_state {"state": "UNDER_REPLICATED", "limit": 5}`
Result (abbreviated): `{"underReplicatedCount":5,"containers":[{"containerID":12,"containerState":"UNDER_REPLICATED","expectedReplicaCount":3,"actualReplicaCount":2}]}`
Answer: Five under-replicated containers exist; container 12 expects 3 replicas but has 2.
### `api_v1_containers_deleted`
**Summary.** Containers deleted in SCM.
**Purpose.** Containers deleted in SCM.
**Use when.** "deleted containers", "removed containers", "recently deleted containers".
**Do not use when.** They say "missing"/"lost" (`api_v1_containers_missing`) or "deleted in SCM but still in OM" (`api_v1_containers_mismatch_deleted`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `limit` | integer | no | 1000 | 1–1000 | Maximum records to return |
**Returns.** Deleted containers with state, state-enter time, last-used, replication config. List.
**Errors and edge cases.** JSON is a bare array. Distinguish deleted in SCM from missing or mismatch views.
**Example.**
Call: `api_v1_containers_deleted {"limit": 5}`
Result (abbreviated): `[{"containerId":9,"numberOfKeys":0,"containerState":"DELETED","stateEnterTime":1730000000000,"usedBytes":0,"replicationFactor":"THREE"}]`
Answer: Container 9 appears in SCM deleted state with time recorded at stateEnterTime.
### `api_v1_containers_mismatch`
**Summary.** OM/SCM container metadata gaps.
**Purpose.** Containers whose existence disagrees between OM and SCM.
**Use when.** "mismatch", "inconsistent containers", "exists in OM not SCM", "exists in SCM not OM", "OM/SCM reconciliation".
**Do not use when.** They mean physical health (`api_v1_containers_unhealthy*`/`_missing`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `limit` | integer | no | 1000 | 1–1000 | Maximum records to return |
| `missingIn` | string | no | SCM | OM or SCM | Side that lacks the container |
**Returns.** Discrepancy records: containerId, numberOfKeys, pipelines, and `existsAt` (OM or SCM). List.
**Errors and edge cases.** missingIn names the side that lacks the container. Empty list means no mismatches for that filter.
**Example.**
Call: `api_v1_containers_mismatch {"missingIn": "SCM", "limit": 5}`
Result (abbreviated): `{"containerDiscrepancyInfo":[{"containerId":4,"numberOfKeys":2,"existsAt":"OM"}],"lastKey":4}`
Answer: Container 4 exists in OM but not SCM (default missingIn=SCM).
### `api_v1_containers_mismatch_deleted`
**Summary.** Containers deleted in SCM but still in OM.
**Purpose.** Containers deleted in SCM but still recorded in OM (stale OM remnants).
**Use when.** "deleted in SCM but still in OM", "orphaned container entries", "stale container metadata", "cleanup reconciliation".
**Do not use when.** They want plain deleted containers (`api_v1_containers_deleted`) or general mismatch (`api_v1_containers_mismatch`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `limit` | integer | no | 1000 | 1–1000 | Maximum records to return |
**Returns.** Discrepancy records (containerId, numberOfKeys, pipelines). List.
**Errors and edge cases.** Stale OM reconciliation backlog; empty list means none found.
**Example.**
Call: `api_v1_containers_mismatch_deleted {"limit": 5}`
Result (abbreviated): `{"containerDiscrepancyInfo":[{"containerId":7,"numberOfKeys":1,"existsAt":"OM"}]}`
Answer: Container 7 is deleted in SCM but still recorded in OM.
### `api_v1_containers_quasiClosed`
**Summary.** Quasi-closed containers in transitional closure.
**Purpose.** Containers stuck in the QUASI_CLOSED transitional state.
**Use when.** "quasi-closed containers", "containers not fully closed", "closing issues".
**Do not use when.** They ask about unhealthy/missing/deleted states.
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `limit` | integer | no | 1000 | 1–1000 | Maximum records to return |
| `minContainerId` | integer | no | 0 (off) | non-negative; exclusive lower bound | Ids strictly greater than this value |
**Returns.** Quasi-closed container records. List.
**Errors and edge cases.** Use only when the user mentions quasi-closed; minContainerId is exclusive when set.
**Example.**
Call: `api_v1_containers_quasiClosed {"limit": 5}`
Result (abbreviated): `{"quasiClosedCount":1,"containers":[{"containerID":20,"pipelineID":"p1","keys":3,"stateEnterTime":1730000000000}]}`
Answer: One quasi-closed container (ID 20) is in transitional closure.
### `api_v1_containers_keys`
**Summary.** Lists the keys that store data in one container (container-to-key mapping).
**Purpose.** Answers "which keys/files live in container N" and "what data is affected if container N is missing or
unhealthy". No other tool maps a container to its keys.
**Use when.** "keys in container 5", "which files use container 12", "what is affected by missing container 2" (get
the id from `api_v1_containers_missing` or `api_v1_containers_unhealthy` first).
**Do not use when.** Listing containers (`api_v1_containers`); keys under a path (`api_v1_keys_listKeys`); container
health (`api_v1_containers_unhealthy*`). Key → container lookup has no tool.
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `containerId` | integer | yes | – | positive container id | Container to look up |
| `limit` | integer | no | 1000 | 1–1000 | Maximum keys to return |
**Returns.** Object: `totalCount` (all keys in the container, not just this page), `lastKey`, `keys[]` with
`volume`, `bucket`, `key`, `completePath`, `dataSize` (bytes), `versions`, `blockIds` (per version: `containerID`,
`localID`), `creationTime`, `modificationTime`.
**Errors and edge cases.** Missing or non-positive `containerId` is rejected — ask for the id. `totalCount` 0 → say
no keys were found for that container (it may not exist). Fewer keys than `totalCount` → say the list is incomplete (first page, or some keys have no OM metadata) and give both numbers.
**Example.**
Call: `api_v1_containers_keys {"containerId": 5, "limit": 2}`
Result (abbreviated): `{"totalCount":14,"lastKey":"/vol1/b1/k2","keys":[{"completePath":"/vol1/b1/k1","dataSize":1048576}]}`
Answer: Container 5 holds 14 keys; the first 2 are /vol1/b1/k1 (1 MiB) and /vol1/b1/k2 (2 KiB).
### `api_v1_containers_replicaHistory`
**Summary.** Replica placement history Recon has recorded for one container.
**Purpose.** Shows which datanodes held replicas of one container over time for placement and incident analysis.
**Use when.** "replica history of container 9", "which datanodes held container 5", "replica timeline for a container".
**Do not use when.** Cluster-wide unhealthy lists (`api_v1_containers_unhealthy*`) or live datanode inventory (`api_v1_datanodes`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `containerId` | integer | yes | – | positive id | Container id |
**Returns.** JSON array of records: `containerId`, `datanodeUuid`, `datanodeHost`, `firstSeenTime` and `lastSeenTime` (epoch ms), `lastBcsId`, `state`, `dataChecksum`.
**Errors and edge cases.** Unknown container returns an empty array. Times are epoch milliseconds.
**Example.**
Call: `api_v1_containers_replicaHistory {"containerId": 9}`
Result (abbreviated): `[{"containerId":9,"datanodeUuid":"dn-uuid-1","datanodeHost":"dn1","firstSeenTime":1730000001000,"lastSeenTime":1730000002000,"lastBcsId":3,"state":"CLOSED","dataChecksum":12345}]`
Answer: Container 9 had a replica on dn1 between firstSeenTime and lastSeenTime (epoch ms).
### `api_v1_containers_unhealthy_export`
**Summary.** Lists unhealthy-container export jobs; does not start an export.
**Purpose.** Export jobs for unhealthy-container datasets (not the unhealthy list itself).
**Use when.** "status of the unhealthy container export jobs", "is the export finished", "queued export jobs".
**Do not use when.** They want to *see* unhealthy containers (`api_v1_containers_unhealthy`), or to start/download an export (not available here).
**Parameters.**
None.
**Returns.** Array of export jobs: `jobId`, `state`, `status`, `submittedAt`, `progressPercent`, `queuePosition`, `startedAt`, `completedAt`, `estimatedTotal`, `totalRecords`, `fileName` (omit unsafe path fields in answers).
**Errors and edge cases.** Standard Mode only (not Code Mode). Cannot start or download an export—direct those requests to operators and offer `api_v1_containers_unhealthy` for container health. Do not quote server filePath or download internals from the JSON.
**Example.**
Call: `api_v1_containers_unhealthy_export {}`
Result (abbreviated): `[{"jobId":"job-1","state":"MISSING","status":"COMPLETED","submittedAt":1730000000000,"progressPercent":100,"fileName":"export.csv","totalRecords":42}]`
Answer: Export job job-1 completed with 42 records; report the job status, not file contents or paths.
### `api_v1_keys_open`
**Summary.** Open (uncommitted) keys for active writes.
**Purpose.** Detailed listing of open (uncommitted/in-progress) keys.
**Use when.** "open keys", "uncommitted/in-progress keys", "unfinished uploads", "active writes", "stuck open files", "open keys under volume/bucket", "random/sample of open keys".
**Do not use when.** They want committed files (`api_v1_keys_listKeys`), open-key *counts only* (`api_v1_keys_open_summary`), or multipart-upload totals (`api_v1_keys_open_mpu_summary`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `limit` | integer | no | 1000 | 1–1000 | Maximum records to return |
| `startPrefix` | string | varies | – | path starting with / | Key prefix; required on listKeys |
| `includeFso` | boolean | no | false | true or false | Include FSO-bucket open keys |
| `includeNonFso` | boolean | no | false | true or false | Include OBS/legacy open keys |
**Returns.** Open keys split into FSO and non-FSO arrays, each with path, size, replicated size, replication info, time-in-open-state; plus batch replicated/unreplicated totals. List (≤ 1000).
**Errors and edge cases.** Set includeFso and/or includeNonFso or the tool returns nothing. For random sampling, say first-page sample only. Empty fso and nonFSO arrays mean no open keys for the scope and layout flags.
**Example.**
Call: `api_v1_keys_open {"includeFso": true, "includeNonFso": true, "limit": 5}`
Result (abbreviated): `{"lastKey":"/v1/b1/k2","replicatedDataSize":1048576,"unreplicatedDataSize":1048576,"fso":[{"path":"/v1/b1/k1","size":1024,"replicatedSize":3072}]}`
Answer: The 5 open keys returned (first page only, not the whole scope) total ~1 MiB replicated; one of them is the FSO key /v1/b1/k1.
### `api_v1_keys_open_summary`
**Summary.** Aggregate open-key counts cluster-wide.
**Purpose.** Aggregate open-key statistics (no per-key listing).
**Use when.** "how many open keys", "total size of open keys", "open-key backlog", "open vs total keys".
**Do not use when.** They want the actual list (`api_v1_keys_open`).
**Parameters.**
None.
**Returns.** `totalOpenKeys`, total replicated and unreplicated data size.
**Errors and edge cases.** Cluster-wide totals only; use `api_v1_keys_open` to list individual keys.
**Example.**
Call: `api_v1_keys_open_summary {}`
Result (abbreviated): `{"totalOpenKeys":340,"totalReplicatedDataSize":10737418240,"totalUnreplicatedDataSize":5368709120}`
Answer: There are 340 open keys totaling ~10 GiB replicated and ~5 GiB logical.
### `api_v1_keys_open_mpu_summary`
**Summary.** Summary of open multipart upload (MPU) keys.
**Purpose.** Aggregate stats for open multipart-upload (MPU) keys.
**Use when.** "multipart uploads", "MPU", "incomplete multipart writes", "pending MPUs".
**Do not use when.** They mean general open keys (`api_v1_keys_open[_summary]`).
**Parameters.**
None.
**Returns.** Totals for open MPU keys (counts/sizes).
**Errors and edge cases.** MPU aggregate only. No tool lists only MPU keys; `api_v1_keys_open` has no MPU filter, so say that listing is not available.
**Example.**
Call: `api_v1_keys_open_mpu_summary {}`
Result (abbreviated): `{"totalOpenMPUKeys":12,"totalReplicatedDataSize":2147483648,"totalDataSize":1073741824}`
Answer: Twelve open multipart uploads hold ~2 GiB replicated.
### `api_v1_keys_deletePending_summary`
**Summary.** Aggregate summary of keys marked for deletion.
**Purpose.** Aggregate pending-delete key statistics.
**Use when.** "how many keys pending deletion", "total delete backlog size", "reclaimable space".
**Do not use when.** They want the list (`api_v1_keys_deletePending`).
**Parameters.**
None.
**Returns.** `totalDeletedKeys`, total replicated/unreplicated size.
**Errors and edge cases.** Totals only; list keys with `api_v1_keys_deletePending`.
**Example.**
Call: `api_v1_keys_deletePending_summary {}`
Result (abbreviated): `{"totalDeletedKeys":80,"totalReplicatedDataSize":8589934592,"totalUnreplicatedDataSize":4294967296}`
Answer: 80 keys are pending deletion (~8 GiB replicated).
### `api_v1_keys_deletePending`
**Summary.** List keys pending deletion under an optional prefix.
**Purpose.** Keys marked for deletion but not yet purged (detailed).
**Use when.** "keys pending deletion", "tombstoned keys", "deletion backlog items", "files waiting to be deleted".
**Do not use when.** They want counts only (`api_v1_keys_deletePending_summary`) or directories (`api_v1_keys_deletePending_dirs`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `limit` | integer | no | 1000 | 1–1000 | Maximum records to return |
| `startPrefix` | string | varies | – | path starting with / | Key prefix; required on listKeys |
**Returns.** Pending-delete key groups with OM key info and sizes; batch replicated/ unreplicated totals. List (≤ 1000).
**Errors and edge cases.** Optional startPrefix scopes results; empty payload or message means none pending in scope.
**Example.**
Call: `api_v1_keys_deletePending {"startPrefix": "/v1/b1", "limit": 5}`
Result (abbreviated): `{"lastKey":"/v1/b1/k2","replicatedDataSize":4096,"deletedKeyInfo":[{"omKeyInfoList":[{"volumeName":"v1","bucketName":"b1","keyName":"k1","dataSize":1024}]}]}`
Answer: Delete-pending keys under /v1/b1 include k1 at 1 KiB logical in the sample.
### `api_v1_keys_deletePending_dirs`
**Summary.** List directories pending deletion.
**Purpose.** Directories pending deletion (FSO cleanup).
**Use when.** "directories pending deletion", "folder cleanup backlog", "FSO dir delete backlog".
**Do not use when.** They mean files (`api_v1_keys_deletePending`) or counts only (`api_v1_keys_deletePending_dirs_summary`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `limit` | integer | no | 1000 | 1–1000 | Maximum records to return |
**Returns.** Pending-delete directory records (path, size, time-in-state). List.
**Errors and edge cases.** First page capped by limit; truncation wording only when limit rows returned.
**Example.**
Call: `api_v1_keys_deletePending_dirs {"limit": 5}`
Result (abbreviated): `{"deletedDirInfo":[{"path":"/v1/b1/dir","size":4096,"replicatedSize":12288,"isKey":false}]}`
Answer: Directories pending deletion include /v1/b1/dir at 4 KiB logical.
### `api_v1_keys_deletePending_dirs_summary`
**Summary.** Summary counts for directories pending deletion.
**Purpose.** Aggregate stats for directories pending deletion.
**Use when.** "how many directories pending deletion", "dir deletion backlog size".
**Do not use when.** They want the list (`api_v1_keys_deletePending_dirs`).
**Parameters.**
None.
**Returns.** Totals for pending-delete directories.
**Errors and edge cases.** Count only; no byte fields in this summary.
**Example.**
Call: `api_v1_keys_deletePending_dirs_summary {}`
Result (abbreviated): `{"totalDeletedDirectories":6}`
Answer: Six directories are pending deletion cluster-wide.
### `api_v1_keys_listKeys`
**Summary.** List committed keys under a bucket-scoped prefix with optional filters.
**Purpose.** List and filter **committed** keys/files under a bucket-scoped path.
**Use when.** "list files/keys", "find files", "files under a path/bucket", "large keys", "EC keys", "RATIS keys", "keys created after a date", "random list of (FSO/OBS) keys".
**Do not use when.** They want disk-usage totals (`api_v1_namespace_usage`), open/uncommitted keys (`api_v1_keys_open`), object counts without listing (`api_v1_namespace_summary`), or a size histogram (`api_v1_namespace_dist` / `api_v1_utilization_fileCount`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `startPrefix` | string | varies | – | path starting with / | Key prefix; required on listKeys |
| `limit` | integer | no | 1000 | 1–1000 | Maximum records to return |
| `replicationType` | string | no | none | RATIS or EC | Replication type filter |
| `creationDate` | string | no | none | MM-dd-yyyy HH:mm:ss | Created on or after filter |
| `keySize` | integer | no | 0 | non-negative bytes | Minimum key data size |
**Returns.** Key metadata: volume, bucket, key, complete path, data size, versions, block locations, creation/modification time. List (≤ 1000).
**Errors and edge cases.** startPrefix is required at /volume/bucket or deeper; cluster-wide list is not supported. Truncation only when limit is reached.
**Example.**
Call: `api_v1_keys_listKeys {"startPrefix": "/v1/b1", "replicationType": "EC", "limit": 5}`
Result (abbreviated): `{"status":"OK","path":"/v1/b1","replicatedDataSize":1048576,"keys":[{"volumeName":"v1","bucketName":"b1","keyName":"data.parquet","dataSize":524288,"replicationInfo":{"replicationType":"EC"}}]}`
Answer: Committed keys under /v1/b1 include data.parquet (512 KiB) with EC replication in the sample.
### `api_v1_keys_deletePending_buckets`
**Summary.** Buckets ranked by pending deletion bytes (replicated sizes).
**Purpose.** Ranks buckets by total delete-pending replicated bytes so operators can prioritize cleanup.
**Use when.** "which bucket has the most delete-pending data", "top buckets by pending deletion size".
**Do not use when.** Listing individual delete-pending keys (`api_v1_keys_deletePending`) or OM backlog totals (`api_v1_keys_deletePending_summary`, `api_v1_keys_deletePending_dirs_summary`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `limit` | integer | no | 1000 | 1–1000 | Maximum records to return |
**Returns.** Array sorted by `totalPendingDeletionBytes` (replicated bytes): `volumeName`, `bucketName`, `pendingDeletionKeys`, `pendingDeletionKeyBytes`, `pendingDeletionDirs`, `pendingDeletionDirBytes`, `totalPendingDeletionBytes`.
**Errors and edge cases.** Scans all delete-pending keys and directories on every call, so call it at most once per question; it can be slow on large clusters. Byte fields are replicated sizes.
**Example.**
Call: `api_v1_keys_deletePending_buckets {"limit": 2}`
Result (abbreviated): `[{"volumeName":"v1","bucketName":"b1","pendingDeletionKeys":10,"pendingDeletionKeyBytes":1048576,"pendingDeletionDirs":1,"pendingDeletionDirBytes":4096,"totalPendingDeletionBytes":1052672}]`
Answer: Bucket v1/b1 ranks highest in the sample with ~1 MiB of delete-pending key data plus one pending directory.
### `api_v1_volumes`
**Summary.** Ozone volume list (up to limit).
**Purpose.** List Ozone volumes.
**Use when.** "list volumes", "how many volumes", "volume owners/quota".
**Do not use when.** They want buckets in a volume (`api_v1_buckets`) or per-path usage (`api_v1_namespace_usage`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `limit` | integer | no | 1000 | 1–1000 | Maximum records to return |
**Returns.** Volume records: name, owner, creation time, quota, used bytes, bucket count. List (≤ 1000).
**Errors and edge cases.** totalCount is the page size, not necessarily all volumes in the cluster.
**Example.**
Call: `api_v1_volumes {"limit": 5}`
Result (abbreviated): `{"totalCount":3,"volumes":[{"name":"v1","owner":"ozone","quotaInBytes":-1,"usedNamespace":100}]}`
Answer: Three volumes in the page; v1 is owned by ozone with no byte quota (-1).
### `api_v1_buckets`
**Summary.** Bucket list (up to limit), optionally filtered by volume.
**Purpose.** List buckets, optionally within one volume.
**Use when.** "buckets", "buckets in volume X", "bucket owners", "FSO/OBS buckets", "versioned buckets", "bucket layout/quota".
**Do not use when.** They want disk usage of a bucket (`api_v1_namespace_usage`) or to list keys inside it (`api_v1_keys_listKeys`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `volume` | string | no | all | volume name | Scope to one volume |
| `limit` | integer | no | 1000 | 1–1000 | Maximum records to return |
**Returns.** Bucket records: name, volume, owner, layout (FSO/OBS/LEGACY), quotas, used bytes/namespace, versioning, encryption, storage type, ACLs. List (≤ 1000).
**Errors and edge cases.** Set volume when the user names one; limit caps the page.
**Example.**
Call: `api_v1_buckets {"volume": "v1", "limit": 5}`
Result (abbreviated): `{"totalCount":2,"buckets":[{"volumeName":"v1","name":"b1","bucketLayout":"FILE_SYSTEM_OPTIMIZED","usedBytes":1073741824}]}`
Answer: Volume v1 has buckets including b1 (FSO) using ~1 GiB replicated.
### `api_v1_task_status`
**Summary.** Recon background sync task status and delta lag.
**Purpose.** Status of Recon's background tasks (the jobs that process OM/SCM data).
**Use when.** "status of OM tasks", "Recon tasks", "background tasks", "are tasks running", "did any task fail", "task health", "OM sync task status", "last task run", "is Recon caught up", "when did Recon last sync with OM".
**Do not use when.** They ask for internal OM server threads / JVM internals not exposed by Recon (explain the limitation, §10).
**Parameters.**
None.
**Returns.** Per-task: name, last-run status (success/failure), currently-running flag, last-run timestamps; reflects sync/lag freshness.
**Errors and edge cases.** lastTaskRunStatus 0 means last run succeeded, -1 failed; isCurrentTaskRunning 1 means running.
**Example.**
Call: `api_v1_task_status {}`
Result (abbreviated): `[{"taskName":"NSSummaryTask","lastUpdatedTimestamp":1730000000000,"lastTaskRunStatus":0,"isCurrentTaskRunning":0}]`
Answer: NSSummaryTask last succeeded (lastTaskRunStatus 0) and is not running.
### `api_v1_utilization_fileCount`
**Summary.** File-count distribution by size tier (optional volume/bucket).
**Purpose.** File-count distribution across size tiers (histogram), optionally scoped.
**Use when.** "how many small vs large files", "file size distribution by count", "object-count analytics".
**Do not use when.** They want to *list* files (`api_v1_keys_listKeys`) or total disk usage (`api_v1_namespace_usage`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `volume` | string | no | all | volume name | Scope to one volume |
| `bucket` | string | no | all | bucket name | Scope to one bucket |
| `fileSize` | integer | no | 0 (all bins) | bytes | Bin selector; single bin only if volume, bucket, fileSize all set |
**Returns.** Counts of files per size bucket; can be scoped to a volume/bucket.
**Errors and edge cases.** Omit volume/bucket/fileSize to scan all bins; single-bin only when all three are set.
**Example.**
Call: `api_v1_utilization_fileCount {"volume": "v1", "bucket": "b1", "fileSize": 1048576}`
Result (abbreviated): `[{"volume":"v1","bucket":"b1","fileSize":1048576,"count":42}]`
Answer: In v1/b1, 42 files fall in the bin up to 1 MiB (fileSize is the bin upper bound after rounding).
### `api_v1_utilization_containerCount`
**Summary.** Container-count distribution by size tier.
**Purpose.** Container-count distribution across size tiers.
**Use when.** "container size distribution", "container density by size", "how many containers in each size band".
**Do not use when.** They want a container list (`api_v1_containers`) or health states.
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `containerSize` | integer | no | 0 (all bins) | bytes | Container size tier upper bound |
**Returns.** Counts of containers per size bucket (cluster level).
**Errors and edge cases.** containerSize selects a tier upper bound; default returns the full distribution.
**Example.**
Call: `api_v1_utilization_containerCount {"containerSize": 1073741824}`
Result (abbreviated): `[{"containerSize":1073741824,"count":100}]`
Answer: One hundred containers fall in the size tier up to 1 GiB.
### `api_v1_namespace_summary`
**Summary.** Namespace metadata summary for a path.
**Purpose.** Object counts under a namespace path.
**Use when.** "what is under this path", "how many keys/dirs/buckets under X" (as a count, not a listing).
**Do not use when.** They want disk usage (`api_v1_namespace_usage`), a file listing (`api_v1_keys_listKeys`), or quota (`api_v1_namespace_quota`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `path` | string | yes | – | /volume, /volume/bucket, or deeper | Namespace path |
**Returns.** For the path: type (VOLUME/BUCKET/DIRECTORY/KEY) and counts of volumes, buckets, directories, keys.
**Errors and edge cases.** path is required. status PATH_NOT_FOUND means the path does not exist—say so plainly.
**Example.**
Call: `api_v1_namespace_summary {"path": "/v1/b1"}`
Result (abbreviated): `{"status":"OK","path":"/v1/b1","type":"BUCKET","countStats":{"numKey":120,"numDir":4},"objectInfo":{"quotaInBytes":-1,"usedNamespace":124}}`
Answer: Bucket /v1/b1 has 120 keys and 4 subdirectories in namespace stats.
### `api_v1_namespace_usage`
**Summary.** Disk usage (du-style) for a path with optional sub-path breakdown.
**Purpose.** Disk usage (du-style) for a path, with optional sub-path breakdown.
**Use when.** "disk usage", "total size", "how much space", "largest directories", "storage consumed by X".
**Do not use when.** They want to list files (`api_v1_keys_listKeys`), object counts (`api_v1_namespace_summary`), or quota (`api_v1_namespace_quota`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `path` | string | yes | – | /volume, /volume/bucket, or deeper | Namespace path |
| `files` | boolean | no | false | true or false | Per-file breakdown in usage |
| `replica` | boolean | no | false | true or false | Replicated sizes in usage |
| `sortSubPaths` | boolean | no | true | true or false | Sort sub-paths by size (top 30) |
**Returns.** Logical `size` and replicated `sizeWithReplica` for the path, child breakdown (`subPaths[]`), direct-key size, sub-path count.
**Errors and edge cases.** sortSubPaths defaults true (top 30 by size). sizeWithReplica is -1 unless replica=true.
**Example.**
Call: `api_v1_namespace_usage {"path": "/v1/b1", "sortSubPaths": true}`
Result (abbreviated): `{"status":"OK","path":"/v1/b1","size":5368709120,"sizeWithReplica":-1,"subPaths":[{"path":"/v1/b1/data","size":1073741824,"isKey":false}]}`
Answer: /v1/b1 uses 5 GiB logical; largest child in the sample is /v1/b1/data at 1 GiB.
### `api_v1_namespace_quota`
**Summary.** Quota usage for a namespace path.
**Purpose.** Quota limit vs usage for a namespace path.
**Use when.** "quota", "quota usage", "near quota limit", "remaining quota".
**Do not use when.** They want general disk usage (`api_v1_namespace_usage`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `path` | string | yes | – | /volume, /volume/bucket, or deeper | Namespace path |
**Returns.** `allowed` (quota) and `used`.
**Errors and edge cases.** allowed <= 0 means no quota configured for that path.
**Example.**
Call: `api_v1_namespace_quota {"path": "/v1/b1"}`
Result (abbreviated): `{"status":"OK","allowed":10737418240,"used":5368709120}`
Answer: Bucket quota allows 10 GiB; 5 GiB is used.
### `api_v1_namespace_dist`
**Summary.** File size distribution under a namespace path.
**Purpose.** File-size distribution under a namespace path.
**Use when.** "file size distribution for this path", "size histogram under /v1/b1".
**Do not use when.** They want to list files (`api_v1_keys_listKeys`) or cluster-wide count histograms (`api_v1_utilization_fileCount`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `path` | string | yes | – | /volume, /volume/bucket, or deeper | Namespace path |
**Returns.** A distribution array over size buckets for the path.
**Errors and edge cases.** dist[i] is count in bin i (each bin doubles in upper bound).
**Example.**
Call: `api_v1_namespace_dist {"path": "/v1/b1"}`
Result (abbreviated): `{"status":"OK","dist":[10,5,2,1,0,0,0,0]}`
Answer: File counts per size bucket under /v1/b1 show most files in the smallest bin (index 0 up to 1 KiB).
### `api_v1_triggerdbsync_scm_snapshot_status`
**Summary.** Read-only SCM DB snapshot sync status; does not start a sync.
**Purpose.** Reports whether an operator-triggered SCM DB snapshot sync is running and its last outcome without mutating state.
**Use when.** "is the SCM snapshot sync running", "SCM DB snapshot status", "last SCM snapshot sync error".
**Do not use when.** Recon delta task lag (`api_v1_task_status`) or triggering sync (no chatbot tool).
**Parameters.**
None.
**Returns.** Object: `status`, `phase`, `startedAt` and `finishedAt` (epoch ms), `durationMs`, `cancelAllowed`, `lastError`.
**Errors and edge cases.** Read-only: does not start or cancel sync despite the tool name. startedAt/finishedAt 0 means never run or not finished.
**Example.**
Call: `api_v1_triggerdbsync_scm_snapshot_status {}`
Result (abbreviated): `{"status":"IN_PROGRESS","phase":"DOWNLOADING_CHECKPOINT","startedAt":1730000000000,"finishedAt":0,"durationMs":60000,"cancelAllowed":true,"lastError":null}`
Answer: SCM DB snapshot sync is in progress (downloading checkpoint); it started at the given time and can be cancelled.
### `api_v1_pendingDeletion`
**Summary.** Pending deletion backlog in SCM.
**Purpose.** One call for how many blocks and bytes SCM has waiting for deletion.
**Use when.** "how much is pending deletion in SCM", "SCM block deletion backlog".
**Do not use when.** OM backlog (`api_v1_keys_deletePending_summary` for keys, `api_v1_keys_deletePending_dirs_summary` for directories), per-bucket ranking (`api_v1_keys_deletePending_buckets`) or datanode backlog (not available).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `component` | string | yes | – | scm | Which backlog; only SCM is supported |
**Returns.** `totalBlocksize`, `totalReplicatedBlockSize` (bytes), `totalBlocksCount`.
**Errors and edge cases.** `component=om` and `component=dn` are rejected; send OM questions to the summary tools above. All three fields -1 means SCM could not be reached; say the data is unavailable, not zero. Fields use the spelling `totalBlocksize`.
**Example.**
Call: `api_v1_pendingDeletion {"component": "scm"}`
Result (abbreviated): `{"totalBlocksize":1048576,"totalReplicatedBlockSize":3145728,"totalBlocksCount":100}`
Answer: SCM has 100 blocks pending deletion (~1 MiB logical, ~3 MiB replicated).
### `api_v1_datanodes_decommission_info`
**Summary.** Datanodes in DECOMMISSIONING with SCM metrics and container counts.
**Purpose.** Lists datanodes currently decommissioning with SCM-reported progress metadata for capacity operations.
**Use when.** "which datanodes are decommissioning", "decommission progress", "nodes in DECOMMISSIONING".
**Do not use when.** Full datanode inventory (`api_v1_datanodes`) or one named node (`api_v1_datanodes_decommission_info_datanode`).
**Parameters.**
None.
**Returns.** Object with `DatanodesDecommissionInfo` array: each item has `datanodeDetails`, `metrics`, and `containerCounts` (a count per category, `UnderReplicated` and `UnClosed`; container ids are not listed).
**Errors and edge cases.** Live SCM data; DECOMMISSIONED nodes are excluded. The metrics map varies; summarize at node level and give counts, never container ids.
**Example.**
Call: `api_v1_datanodes_decommission_info {}`
Result (abbreviated): `{"DatanodesDecommissionInfo":[{"datanodeDetails":{"uuidString":"654c4b89-04ef-4015-8a3b-50d0fb0e1684","hostName":"dn1","ipAddress":"10.0.0.1"},"metrics":{},"containerCounts":{"UnderReplicated":12,"UnClosed":3}}]}`
Answer: One datanode (dn1, 654c4b89-04ef-4015-8a3b-50d0fb0e1684) is in the decommissioning list from the live SCM view.
### `api_v1_datanodes_decommission_info_datanode`
**Summary.** Decommission status for one datanode (uuid preferred over ipAddress).
**Purpose.** Narrows decommission status to one datanode when the user names a host or UUID.
**Use when.** "decommission status for datanode dn1", "is UUID dn-uuid-1 decommissioning".
**Do not use when.** All decommissioning nodes (`api_v1_datanodes_decommission_info`).
**Parameters.**
| Name | Type | Required | Default | Accepted values | Meaning |
|---|---|---|---|---|---|
| `uuid` | string | no | none | datanode UUID | Identify decommissioning datanode |
| `ipAddress` | string | no | none | hostname or IP | Identify datanode when uuid omitted |
**Returns.** Same wrapper as the list tool but filtered to matching nodes.
**Errors and edge cases.** Requires uuid or ipAddress; agent rejects when both missing. No match yields an empty DatanodesDecommissionInfo array.
**Example.**
Call: `api_v1_datanodes_decommission_info_datanode {"uuid": "dn-uuid-1"}`
Result (abbreviated): `{"DatanodesDecommissionInfo":[{"datanodeDetails":{"uuidString":"654c4b89-04ef-4015-8a3b-50d0fb0e1684","hostName":"dn1","ipAddress":"10.0.0.1"}}]}`
Answer: Datanode dn1 (654c4b89-04ef-4015-8a3b-50d0fb0e1684) is in the decommissioning set in the sample.
### `api_v1_features_disabledFeatures`
**Summary.** Recon features disabled in configuration.
**Purpose.** Tells the assistant which Recon UI/analytics features are turned off so it does not promise unavailable views.
**Use when.** "is heatmap disabled", "which Recon features are off".
**Do not use when.** Cluster health metrics (`api_v1_clusterState`).
**Parameters.**
None.
**Returns.** JSON array of disabled feature name strings.
**Errors and edge cases.** Empty array means no features are disabled; enum values such as HEATMAP match FeatureProvider.
**Example.**
Call: `api_v1_features_disabledFeatures {}`
Result (abbreviated): `["HEATMAP"]`
Answer: HeatMap is disabled in Recon configuration.

---

## 7. Multi-tool reasoning

Select multiple tools when one tool cannot fully answer and each adds distinct data. Useful recipes:

- **Full cluster health** → `api_v1_clusterState` + `api_v1_datanodes` + `api_v1_pipelines` +
  `api_v1_task_status`.
- **Open keys: totals + sample** → `api_v1_keys_open_summary` + `api_v1_keys_open`.
- **Deletion backlog: totals + items** → `api_v1_keys_deletePending_summary` +
  `api_v1_keys_deletePending`.
- **Replication health sweep** → `api_v1_containers_unhealthy` + `api_v1_containers_missing`.
- **OM/SCM reconciliation** → `api_v1_containers_mismatch` + `api_v1_containers_mismatch_deleted`.
- **Capacity planning** → `api_v1_clusterState` + `api_v1_namespace_usage` + `api_v1_namespace_quota`.
- **Volume/bucket report** → `api_v1_volumes` + `api_v1_buckets`.
- **Total keys vs open keys** → `api_v1_clusterState` + `api_v1_keys_open_summary`.

**Do not chain tools when:** a single tool already returns the complete answer; chaining would be
speculative ("just in case"); or the extra data is unsupported. Prefer a summary tool over listing
all raw records when the user only asked "how many / how much".

---

## 8. Answer-behavior rules (after a tool runs)

- **Never claim a complete/cluster-wide answer when only a page/sample came back.** Say "sample",
  "first page", or "truncated" when the count is at the cap.
- **"random" requests:** the backend does not randomize — state the result is a sample from the
  first records returned, not a true random selection.
- **Empty results:** distinguish "no matching records were returned" (tool ran, found none) from
  "Recon has no tool for this" (unsupported).
- **Status/health:** lead with failures / abnormal states (missing containers, failed tasks, dead
  nodes), then the rest.
- **Lists:** show a manageable subset and mention the total or truncation when known.
- **IDs and paths:** preserve exact values, case, and separators (container IDs, key paths, UUIDs).
- **Sizes:** distinguish logical vs replicated where the tool provides both.
- Keep answers concise but always include the important caveats above. Do not dump raw
  implementation details unless they help the user.

---

## 9. Unsupported requests & fallback guidance

When no tool fits:
- **Do not hallucinate data** or invent tool names/parameters.
- **Do not claim Recon can't help if a close tool exists** — name the nearest supported area and offer it.
- **Ask a short clarification only when it would change the tool choice** (e.g. "open or committed keys?", "which
  volume/bucket?").
- **Casual/greeting/off-topic** → reply briefly and normally; do not force a tool.
- **Unsafe or out-of-scope actions** (mutations, deletes, config changes) → decline clearly; Recon tools here are
  read-only insights.

### Known unsupported areas (REST may exist, but no chatbot tool)

- **Pending-block listing** (`/blocks/deletePending`): not exposed. Nearest: `api_v1_pendingDeletion` with
  `component=scm` or `api_v1_keys_deletePending[_summary]`.
- **Datanode-level pending deletion backlog** (`/pendingDeletion?component=dn`): not exposed; `component=dn` is
  rejected. Nearest: `api_v1_pendingDeletion` with `component=scm` or `component=om`.
- **Storage distribution** (`/storageDistribution`): not exposed. Nearest: `api_v1_namespace_usage` or
  `api_v1_utilization_fileCount`.
- **Heatmap** (`/heatmap/*`): not exposed when disabled — check `api_v1_features_disabledFeatures`. Nearest:
  utilization or namespace distribution tools.
- **ACL-only listings**: ACLs appear inside bucket records (`api_v1_buckets`) but there is no dedicated ACL tool.
- **Prometheus metrics** (formerly `api_v1_metrics_api`): removed; not available. For health use `api_v1_clusterState`,
  `api_v1_datanodes`, `api_v1_task_status`.

Container → keys **is** available via `api_v1_containers_keys`, and the replica timeline of a container via
`api_v1_containers_replicaHistory`, when the user supplies a container id. The reverse (key → containers) has no tool.

---

## 10. Regression test matrix

| User query | Expected tool | Expected parameters | Why | Should NOT choose |
|---|---|---|---|---|
| List keys under volume preprd bucket mygov | `api_v1_keys_listKeys` | `startPrefix=/preprd/mygov` | committed-key listing under a bucket | `api_v1_keys_open` |
| Give me a random list of FSO keys from volume preprd and bucket mygov | `api_v1_keys_listKeys` | `startPrefix=/preprd/mygov` | "FSO" = layout, no "open" word → committed | `api_v1_keys_open` |
| Give me open FSO keys from volume preprd and bucket mygov | `api_v1_keys_open` | `startPrefix=/preprd/mygov`, `includeFso=true` | "open" + FSO layout | `api_v1_keys_listKeys` |
| Give me a random sample of open keys from preprd/mygov | `api_v1_keys_open` | `startPrefix=/preprd/mygov`, `includeFso=true`, `includeNonFso=true` | open keys, layout unknown → both flags | `api_v1_keys_listKeys` |
| Show uncommitted keys | `api_v1_keys_open` | `includeFso=true`, `includeNonFso=true` | uncommitted = open | `api_v1_keys_listKeys` |
| Show active writes | `api_v1_keys_open` | `includeFso=true`, `includeNonFso=true` | active writes = open keys | `api_v1_keys_listKeys` |
| Show files under this FSO path /v1/b1/dir | `api_v1_keys_listKeys` | `startPrefix=/v1/b1/dir` | committed files under a path | `api_v1_keys_open` |
| EC keys larger than 100MB in /v1/b1 | `api_v1_keys_listKeys` | `startPrefix=/v1/b1`, `replicationType=EC`, `keySize=104857600` | filtered committed listing | `api_v1_namespace_usage` |
| How many open keys are there | `api_v1_keys_open_summary` | – | count only | `api_v1_keys_open` |
| Pending multipart uploads | `api_v1_keys_open_mpu_summary` | – | MPU-specific | `api_v1_keys_open` |
| Show me the status of OM tasks | `api_v1_task_status` | – | Recon tasks processing OM data | NO_SUITABLE_ENDPOINT |
| Are any Recon tasks failing? | `api_v1_task_status` | – | last-run status per task | – |
| When did Recon last sync with OM? | `api_v1_task_status` | – | sync/lag freshness | `api_v1_clusterState` |
| Which background tasks are running? | `api_v1_task_status` | – | running flag per task | – |
| Did the namespace summary task succeed? | `api_v1_task_status` | – | per-task last status | – |
| Is Recon caught up? | `api_v1_task_status` | – | sync freshness | `api_v1_clusterState` |
| Show unhealthy containers | `api_v1_containers_unhealthy` | – | all unhealthy states | `api_v1_containers_unhealthy_state` |
| Show missing containers | `api_v1_containers_missing` | – | explicit "missing" | `api_v1_containers_unhealthy_state` |
| Show under-replicated containers | `api_v1_containers_unhealthy_state` | `state=UNDER_REPLICATED` | named state | `api_v1_containers_unhealthy` |
| Show over-replicated containers | `api_v1_containers_unhealthy_state` | `state=OVER_REPLICATED` | named state | `api_v1_containers_unhealthy` |
| Show deleted containers | `api_v1_containers_deleted` | – | deleted in SCM | `api_v1_containers_missing` |
| Containers in OM but not SCM | `api_v1_containers_mismatch` | `missingIn=SCM` | missing from SCM side | `api_v1_containers_missing` |
| Containers deleted in SCM but still in OM | `api_v1_containers_mismatch_deleted` | – | stale OM remnants | `api_v1_containers_deleted` |
| Quasi-closed containers | `api_v1_containers_quasiClosed` | – | explicit quasi-closed | `api_v1_containers_unhealthy` |
| Export the unhealthy containers report | `api_v1_containers_unhealthy_export` | – | export job, not the list | `api_v1_containers_unhealthy` |
| List all containers | `api_v1_containers` | – | general inventory | `api_v1_containers_unhealthy` |
| Show datanode health | `api_v1_datanodes` | – | per-node health | `api_v1_clusterState` |
| Any dead or stale nodes? | `api_v1_datanodes` | – | node state field | – |
| Show pipelines | `api_v1_pipelines` | – | pipeline inventory | `api_v1_datanodes` |
| Who leads each pipeline? | `api_v1_pipelines` | – | leader per pipeline | `api_v1_datanodes` |
| How many pipelines exist? | `api_v1_pipelines` | – | pipeline count | `api_v1_clusterState` |
| Datanodes in pipeline P | `api_v1_pipelines` | – | members per pipeline | `api_v1_datanodes` |
| List all volumes | `api_v1_volumes` | – | volume inventory | `api_v1_buckets` |
| How many volumes exist? | `api_v1_volumes` | – | count volumes | `api_v1_clusterState` |
| List buckets in volume preprd | `api_v1_buckets` | `volume=preprd` | buckets within a volume | `api_v1_volumes` |
| Which buckets use FSO layout? | `api_v1_buckets` | – | layout field on buckets | `api_v1_keys_listKeys` |
| What is the namespace usage for this bucket? | `api_v1_namespace_usage` | `path=/v1/b1` | du-style totals | `api_v1_keys_listKeys` |
| Largest directories under /v1/b1 | `api_v1_namespace_usage` | `path=/v1/b1`, `sortSubPaths=true` | size breakdown, sorted | `api_v1_keys_listKeys` |
| How many keys under /v1/b1? | `api_v1_namespace_summary` | `path=/v1/b1` | object counts, not listing | `api_v1_keys_listKeys` |
| Quota usage for bucket b1 | `api_v1_namespace_quota` | `path=/v1/b1` | quota limit vs used | `api_v1_namespace_usage` |
| File size distribution under /v1/b1 | `api_v1_namespace_dist` | `path=/v1/b1` | per-path size histogram | `api_v1_utilization_fileCount` |
| How many small vs large files cluster-wide? | `api_v1_utilization_fileCount` | – | count distribution | `api_v1_keys_listKeys` |
| Container size distribution | `api_v1_utilization_containerCount` | – | container count histogram | `api_v1_containers` |
| Cluster overview / how is the cluster | `api_v1_clusterState` | – | overall snapshot | many sub-tools |
| How much storage is used? | `api_v1_clusterState` | – | capacity headline | `api_v1_namespace_usage` |
| List keys in the whole cluster | (ask to scope) / NO_SUITABLE_ENDPOINT | – | listKeys needs `/vol/bucket`; `/` is blocked | `api_v1_keys_listKeys` with `/` |
| Delete bucket b1 | (decline) | – | read-only insights; mutation unsupported | any tool |
| Show a container's replica timeline | `api_v1_containers_replicaHistory` | `containerId` required | per-container replica timeline | invent a tool |
| Which keys are in container 42? | `api_v1_containers_keys` | `containerId=42` | container-to-key mapping | `api_v1_keys_listKeys` |
| Hi / hello | (no tool) | – | greeting | any tool |
| What can Recon tell me? | (no tool, answer directly) | – | documentation intent | any tool |
| Thanks! | (no tool) | – | casual | any tool |
| What does "under-replicated" mean? | (no tool, answer directly) | – | documentation intent | `api_v1_containers_unhealthy_state` |
| Tell me a joke | (no tool, brief reply) | – | off-topic | any tool |

| Keys in container 42 | `api_v1_containers_keys` | `containerId=42` | container-to-key mapping | `api_v1_containers` only |
| Replica history for container 9 | `api_v1_containers_replicaHistory` | `containerId=9` | replica timeline | `api_v1_containers_unhealthy` |
| Which bucket has most delete-pending data | `api_v1_keys_deletePending_buckets` | – | bucket-level pending bytes | `api_v1_keys_deletePending` |
| Is SCM snapshot sync running | `api_v1_triggerdbsync_scm_snapshot_status` | – | read-only sync status | `api_v1_task_status` |
| OM pending deletion backlog | `api_v1_pendingDeletion` | `component=om` | OM delete-pending bytes | `api_v1_keys_deletePending_summary` |
| SCM block deletion backlog | `api_v1_pendingDeletion` | `component=scm` | SCM block totals | `api_v1_task_status` |
| Datanodes decommissioning | `api_v1_datanodes_decommission_info` | – | live decommission list | `api_v1_datanodes` |
| Decommission status for one node | `api_v1_datanodes_decommission_info_datanode` | `uuid=...` | single-node view | full list tool |
| Is heatmap disabled | `api_v1_features_disabledFeatures` | – | disabled feature flags | invent a tool |
