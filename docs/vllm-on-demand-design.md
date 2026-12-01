# First-time vLLM deployment on demand

Status: implemented, off by default, and proved against fake vLLM processes
only. See [what still needs real hardware](#what-still-needs-real-hardware).

## What it does

With `"auto_deploy_vllm": true` in the orchestrator configuration, a request
that names a model no group serves can deploy that model for the first time
across idle nodes whose managed vLLM engines already hold it. This applies to
`/router`, `/api/generate`, the OpenAI-compatible routes, and a session's
coordinator model. Before this, a vLLM model could be redeployed only after an
operator had created its group once with `auto_manage`.

A request that names a model still never starts a download, and a name no node
reports keeps its ordinary `503` or `404` and leaves no record.

## How it works

### Nodes report what their vLLM engines can serve

Node status has an optional `managed_vllm_models` array with one entry per
managed vLLM engine that is configured with a `model_id`:

```json
"managed_vllm_models": [{
  "engine_id": "vllm",
  "model": "org/model",
  "revision": "sha256:...",
  "profile": { "name": "org/model", "layer_count": 32, "requested_context": 32768 },
  "weights_cached": true
}]
```

- `profile` is read from `config.json` and the weight file sizes in the node's
  Hugging Face cache, without loading tensors. It uses the model's declared
  context length, because a managed vLLM engine has no option that caps it;
  planning with a smaller context would understate memory.
- `revision` is a digest of `config.json` and every weight file's name and
  size. Two nodes holding the same files produce the same value.
- `error` is a fixed reason, `model_not_cached` or
  `model_profile_unavailable`, when the model cannot be deployed on demand. It
  never carries a path or message.

The node refreshes this report every 30 seconds on a background loop. A status
request never reads the disk.

Engines configured with a local `model_path` are not reported. vLLM serves
such a model under the path itself, which differs between nodes and would
expose directory layout in node status, so those engines remain
operator-deployed.

### The orchestrator deploys from the reports

1. The catalog is derived from the registry on each use. Nothing is stored.
   A node holds a model when its entry has no `error`, a profile, a revision,
   and cached weights.
2. The local GGUF path runs first, unchanged. Only when it reports that no
   node holds the name are the vLLM reports consulted.
3. Only idle holders are used: no active task, not a member of a group that
   is not stopped or failed, and every managed engine on the node stopped or
   failed. A stopped operator-configured engine does not make a node busy,
   because nothing on the node is reconfigured.
4. Each idle holder's profile is read again through
   `GET /api/engines/managed/{id}/profile` and its model metadata and total
   weight size must match what it reported. This closes the gap between the
   last profile refresh and the load. A node that no longer matches is left
   out. The current check does not recompute the revision digest.
5. Holders are grouped by revision and profile. Only nodes in one group are
   planned together. Groups are tried largest first, ties broken by key, so
   the choice is deterministic.
6. The group is planned with the shard manager's own candidate rules and
   planner, restricted to those nodes. A refusal (not Linux, no trusted
   network link, incompatible or unmeasured GPUs, not homogeneous, does not
   fit) ends the attempt before any group record exists or any engine starts.
7. The group is created pinned to the planned nodes, as automatic GGUF
   deployments are, and handed to the shard reconciler.

### Replanning stays within the reports

The reconciler marks such a deployment `catalog_only` in its stored intent. A
restart in place keeps the pinned nodes. When that placement is lost, the
deployment is planned again through steps 1 to 7, not across every node with a
vLLM engine, so a replacement cannot select a node that would have to download
the weights.

Turning `auto_deploy_vllm` off stops both first-time deployment and this
replanning. An existing group keeps running and can still be restarted in
place.

### A planning rule that applies to every vLLM group

A vLLM engine serves the one model it is configured for. Shard planning now
skips a node's vLLM engine when the node reports that the engine serves a
different model, and prefers the engine that reports the requested one. This
also applies to groups an operator creates. An engine with no report (an older
node, or a `model_path` engine) is eligible as before.

## Decisions taken

| Question | Decision |
| --- | --- |
| How the orchestrator learns the catalog | Node status field `managed_vllm_models`, re-verified through the existing profile endpoint before planning |
| Default | Off. A vLLM load takes whole GPUs from other work and its data plane is not protected by control-plane mutual TLS |
| What identifies a revision | Digest of `config.json` and the weight file names and sizes |
| `model_path` engines | Not offered on demand; see above |
| Cold-start limit | Unchanged: ten minutes, bound to the caller that triggered it, pending real load times |
| Requested context | The model's declared context length |
| Scope | Requests that name a model only. A task with no model named never selects vLLM |

## Contract changes

All additive.

- Node status: optional `managed_vllm_models`. Older orchestrators ignore it;
  older nodes do not send it and contribute nothing to the catalog.
- Orchestrator configuration: optional `auto_deploy_vllm`, default `false`.
- Stored shard intent: optional `catalog_only`.
- No new routes and no bucket or key changes.

## What the tests prove

Unit tests use HTTP fixture nodes with the production node client, shard
manager, and planner; the end-to-end test uses real process supervisors and
fake vLLM processes on Linux.

- The feature is off unless configured; an unknown name contacts no node and
  leaves no record. (`TestVLLMOnDemandIsOptInAndUnknownNamesCostNothing`,
  `TestAutoDeployVLLMIsOffUnlessConfigured`)
- Only holders that agree are planned together, the smallest fitting set is
  used, start plans carry the node count, ranks, and master address, and a
  second request deploys nothing. (`TestVLLMOnDemandDeploysOnlyAcrossAgreeingHolders`)
- A model changed on disk, busy holders, an untrusted network, and non-Linux
  nodes each refuse with no engine started and no record left.
  (`TestVLLMOnDemandRefusesBeforeStartingAnyEngine`)
- Planning never uses an engine that reports another model.
  (`TestVLLMPlanningNeverUsesAnEngineThatReportsAnotherModel`)
- A deployment made from reports is replanned through reports; an
  operator-created one is not.
  (`TestShardReconcilerReplansReportedVLLMDeploymentsThroughNodeReports`)
- Nodes report cached `model_id` engines, fixed reasons for the rest, and a
  revision that follows the files. (`TestVLLMModelsReportsCachedModelIDEngines`,
  `TestVLLMModelRevisionFollowsConfigAndWeightFiles`,
  `TestVLLMModelsRefusesModelsThatCannotBePlanned`)
- A router request for a model with no group deploys it across two nodes and
  is answered by the fake head. (`TestOnDemandVLLMDeploymentFromNodeReports`,
  Linux, full suite only)

## What still needs real hardware

- Whether the profile's memory estimate matches what vLLM allocates,
  including activation overhead and `gpu_memory_utilization`.
- Distributed initialization across nodes over the trusted interface, and the
  correctness and throughput of pipeline and tensor parallelism.
- Real cold-start time against the ten-minute limit.
- Whether nodes with equal GPU signatures are compatible in practice (driver,
  CUDA, and vLLM build differences).
- Hugging Face cache layouts found in practice. A partially downloaded model
  is reported with the files that are present; two nodes with different
  file lists or sizes disagree and are not planned together, but one node
  with an incomplete model is not detected here and fails when vLLM loads it.

These are listed in the [hardware validation checklist](./hardware-validation.md).

## Known limits

- The plan-time re-read compares the profile and total weight size, not the
  full revision digest.
- The revision digest hashes `config.json` and the names and sizes of weight
  files; it does not hash weight contents. A same-size replacement or
  corruption of a weight file is not detected.
- A restart in place reuses the pinned nodes without consulting the reports
  again. If a node's cache was removed in the meantime, vLLM itself decides
  what to do when it starts.
