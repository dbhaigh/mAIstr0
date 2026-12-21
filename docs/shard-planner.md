# Deterministic shard planner

`internal/shard` builds a proposed placement from a `ModelProfile`, candidate
node snapshots, and a `Policy`. `Plan` is deterministic and performs no
network, filesystem, or process I/O. It does not start engines or change the
orchestrator's current request path.

`ParseGGUF` reads the GGUF header and metadata only; it does not read tensor
descriptors or tensor data. `ParseHuggingFaceConfig` reads the architecture
fields from `config.json`. Both parsers use the model's declared context as the
default request context; callers can override it with the `WithContext`
variants. GGUF file size can be supplied separately when it is not present in
metadata. When no weight/file size is available, parameter count and a
recognized quantization estimate weight bytes as
`ceil(parameters * quantization_bits / 8)`. Unknown quantization is not guessed.

Memory checks use each device's `FreeMemoryMB`, not host total RAM. A
`SafetyMarginMB` is reserved on each selected device. CPU devices are excluded
unless `AllowCPUOffload` is true and the candidate explicitly supplies free
memory for that CPU device. The KV-cache estimate is
`2 * layers * kv_heads * head_dim * requested_context * bytes_per_element`;
the element size defaults to two bytes and can be set in policy.
Managed shard-group creation currently reserves a fixed 2048 MiB per device;
the dashboard reports this margin and the planner refuses a placement that
cannot fit weights, KV cache, and the reserve together.

The planner trusts the `FreeMemoryMB` value it receives, so node telemetry
must not report shared host RAM as free device memory. An integrated GPU
(`unified_memory`) allocates from host RAM, and its runtime budget can exceed
the RAM that is actually free. For example, Vulkan reported a Radeon 890M as
81,528 MiB total and 77,452 MiB free while the host had about 18,240 MiB
available. Nodes therefore cap an integrated GPU's runtime reading at the
host's currently available memory, and use zero when that is unknown. A node
recognizes an integrated GPU from `vulkaninfo --summary`; without that tool
(on Linux, the `vulkan-tools` package) the reading is not capped. Nodes
running an older release report the uncapped value.

Managed group creation excludes draining nodes and engines another group
holds. A free worker can still run with a head on another node. A
request still fails with a conflict if a pinned node, the requested head, or
every remaining fitting placement needs such an engine. Group startup
rechecks ownership when it claims members, because ownership can change while
placement lists engines over the network. `ShardManager.Candidates` does not
apply this filter.

## Modes

- `llamacpp-rpc` accepts heterogeneous devices and allocates contiguous layer
  ranges in proportion to free device memory, subject to each device's memory
  limit and safety margin. The planner first selects a single node when that
  node's devices can hold the complete model. If cross-node sharding is
  required, it selects the smallest fitting node set before allocating
  layers proportionally; among sets of that size it takes the first in
  [placement order](#placement-order). The selection is
  polynomial in the node count. A non-validated NPU can only be selected as a
  single-device whole-model placement; using an NPU as a layer shard requires
  `Capabilities.ValidatedRPC` on the matching runtime, not on another
  engine installed on the node. The plan's `RPC` and `TensorSplit` fields are
  the comma-separated values for `--rpc` and `--tensor-split`. Tensor-split
  weights reflect the final per-node layer allocation after memory limits.
- `vllm-mp` is Linux-only and requires homogeneous GPU nodes with the same
  device count and GPU signature. The default topology keeps tensor parallelism
  within each node (`tensor_parallel_size = devices_per_node`) and uses
  pipeline parallelism across nodes (`pipeline_parallel_size = node_count`).
  `VLLMParallelismAuto` selects cross-node tensor parallelism only when every
  node advertises a link meeting `MinimumLinkSpeedMbps`; otherwise it selects
  pipeline parallelism. As with llama.cpp, a complete single-node placement is
  preferred, then the smallest homogeneous multi-node set that fits. An
  explicit cross-node tensor-parallel request first chooses among nodes whose
  fastest trusted link meets `MinimumLinkSpeedMbps`. If those nodes cannot
  hold the model, it chooses from every eligible node and returns a typed
  `RefusalLinkTooSlow` when the minimum is not met. Before, it chose the first
  fitting nodes in ID order and could refuse while faster nodes fitted.
  `VLLMParallelismAuto` still chooses nodes first and then the topology. The
  managed group API and on-demand vLLM provisioning do not currently set
  either field, so they use the default topology.

Every successful plan carries a `Rationale` list with selected and rejected
nodes/devices, memory allocations, and topology decisions. A failure returns a
typed `*Refusal` with a stable code, a readable message, and rationale.

## Placement order

For the same snapshot, both planners choose deterministically. They still
prefer a whole model over a split and minimize the number of nodes. Among
feasible choices they prefer, in order:

1. A node with an available managed llama.cpp head, when planning with a
   head. For whole-model llama.cpp plans within that class, prefer fewer
   devices.
2. For distributed choices only, a faster advertised link. Use the fastest
   trusted link when any link is marked trusted. Network admission checks
   are separate and cannot be bypassed by a faster link.
3. Higher historical effective throughput for this model, in power-of-two
   bands. The manager reuses one snapshot of the last 256 experiences per
   multi-candidate search. It takes the median successful `general` rate
   per node and model: `max(1, output runes / 4) / elapsed seconds`. This
   estimates effective throughput, not peak compute or decoder speed.
4. Shorter elapsed time for the existing managed-engine list call, in 10 ms
   bands. This includes control-plane and server overhead, not just RTT.
5. Node ID.

Each optional measurement must be available across the entire candidate
pool for that search. Otherwise the planner ignores that signal, rather
than comparing missing data as zero or changing the comparison rule for
each pair. The observations are local to planning, not wire or stored
fields. This is a feasible preference order, not a global optimization of
pairwise bandwidth. Advertised NIC speed may not describe the active route.
No device-name performance table, extra network probe or background sampler
is used.

An explicit all-node selection bypasses subset ranking. RPC targets, split
weights and vLLM ranks follow plan order. Automatic GGUF provisioning tries
the weights' own host first, then compares installed idle workers together
before installing additional workers. It does not continually reschedule a
running group when samples change.

## Placement policy evaluation

`TestPlacementPolicyEvaluation` in
[`plan_policy_evaluation_test.go`](../internal/shard/plan_policy_evaluation_test.go)
compares nine llama.cpp RPC policies on the same fixtures. The policies are:

- single node only
- greedy by largest free memory
- best fit
- minimum-node with the previous node-ID tie-break
- the production minimum-node planner
- capacity-weighted across all nodes
- network-aware
- a multi-objective policy limited to observable telemetry
- an oracle with assumed device bandwidth

The fixtures are four RTX 3090 nodes on 10 GbE, and the same four nodes with
two on 1 GbE. A heterogeneous cluster has five nodes:

- RTX 2070 on 1 GbE
- Arc A770 on 2.5 GbE
- Radeon 890M UMA on 2.5 GbE
- RTX 4090 on 10 GbE
- RX 7900 XTX on 10 GbE

Each fixture runs 8B, 32B and 70B Q4 models at context 8192 with a **512 MiB**
synthetic margin (not the managed 2048 MiB). All 81 results are in
[`placement-evaluation.json`](../internal/shard/testdata/golden/placement-evaluation.json).

Decode speed and cold-load time come from a simple cost model: memory
bandwidth for decoding and link speed for transferring weights. They are
estimates, not measurements. The golden file pins every figure. The test also
checks these properties:

- Production never refuses a feasible fixture.
- Production uses a single node whenever one node fits the model.
- No policy uses fewer nodes than production.
- No policy beats the oracle.
- Capacity-weighted placement never loads faster than production, and does
  not decode faster when all devices are identical.

The cost model assumes one read of weights and KV per token, F32 activations
in both directions and 0.3 ms per remote round trip. It charges remote
weight transfers at the slower endpoint's advertised speed. The objective
is 256 tokens plus one hundredth of a cold load. The observable estimator
uses a uniform 500 GB/s; the oracle and final evaluation use assumed device
bandwidths. Neither is a physical measurement.

- For 70B on mixed links, ranking chooses the two 10 GbE nodes. Estimated
  remote load drops from 170.1 to 17.0 s and decode goes from 20.4 to
  20.6 tokens/s. The all-10-GbE fixture is unchanged.
- For heterogeneous 70B, the faster links happen to select the RTX 4090
  and RX 7900 XTX. Estimated remote load falls from 289.1 to 17.0 s and
  decode rises from 3.0 to 21.6 tokens/s. Greedy by free memory loads in
  8.5 s but estimates only 2.8 tokens/s; spreading across all five nodes
  gives 318.9 s and 5.5 tokens/s.
- The fixtures supply no execution history or status timings. Heterogeneous
  8B and 32B still fit on one node and tie by ID: 74.7 and 5.5 tokens/s
  versus 168.2 and 45.8 for the oracle. Free memory is not a speed signal.

Operators can pin the head and nodes. The
[performance evaluation](./performance-evaluation.md#phase-5-sharding-and-heterogeneous-hardware-2026-12-20)
records the measurements and rejected experiments.
