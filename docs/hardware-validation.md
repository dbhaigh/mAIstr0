# Real-machine hardware validation

This is an evidence checklist, not a support claim. **Every result field starts
untested.** Fake-engine CI does not qualify a device, backend, model, or OS.
Do not infer a pass from device detection, process startup, or HTTP readiness.
Keep failed attempts, including CPU fallback and unsupported OS/build results.

For each combination below, replace `untested` only after a named tester runs
the exact configuration. Add separate records for OS, driver, engine, model,
quantization, or topology changes. Never copy throughput from another machine.
No combination has passed the entire checklist. The managed comparison below
measured both successful inference and recovery on two physical machines.
The older direct and loopback tests are separate records.

## Procedure for each record

- [ ] Record date/tester, host CPU, accelerator model/count, RAM/VRAM or shared
      memory, OS/version/architecture, driver/firmware, and mAIstr0 revision.
- [ ] Record engine repository/revision, compiler, **all build flags**, runtime
      options/environment (redact secrets), model ID/revision/hash, format,
      quantization, context size, prompt token count, and output token count.
- [ ] Run a whole-model smoke test and confirm the intended device actually
      executes work; record fallback, memory use, startup failures, and logs.
- [ ] Measure prompt processing and decode **tokens per second separately**,
      time to first token, repetitions, and cold/warm conditions. Record
      failures/timeouts as failures, not zero-throughput passes.
- [ ] If testing sharding, record node count, device inventory, network
      interface/speed, engine revision on every host, plan and split/topology.
      Verify the protected relay/trusted-network setup before inference.
- [ ] Create a group, serve non-streaming and streaming chat through the router,
      kill a specific worker PID, observe degraded then failed, verify teardown,
      rebuild, and serve again. Verify model output, not just HTTP status.
- [ ] Test incompatible quantization/context and insufficient memory refusals.
      For NPUs, test supported operation shapes and distinguish CPU fallback.
- [ ] Attach sanitized evidence and record limitations. Only then consider
      operator `validated_rpc` opt-in for the exact NPU RPC combination.
- [ ] If testing on-demand vLLM deployment (`auto_deploy_vllm`), record the
      model ID and cache layout on every node, the reported profile and
      revision, the planned node set, the measured GPU memory against the
      plan's estimate, and the cold-start time against the ten-minute limit.
      Repeat with one node's download incomplete and record what vLLM does.
      Verify distributed initialization over the trusted interface and model
      output, not just HTTP status.

## Managed llama.cpp on two Windows machines

On 2026-12-20 an AI coding agent ran this comparison on the maintainer's
paired, idle Windows hosts with explicit permission. Both ran **mAIstr0
0.1.1.26** and matching official **llama.cpp b13559** managed runtimes.
This tests the deployed lifecycle, not the 0.1.1.28 working-tree changes.
The head was the Ryzen AI 9 HX 370 / Radeon 890M Vulkan machine described
below. The other host reported an RTX 2070 Max-Q (8,220 MiB) and Intel UHD
with no usable free-memory reading. Remote driver details and exact upstream
build flags were not captured. No NPU was selected.

Both groups used the same local Llama 3.2 3B Instruct Q4_K_M GGUF
(`sha256:dde5aa3fc5ffc17176b5e8bdc82f587b24b2678c6c66101bf7da77af9f7ccdff`,
2,019,377,376 bytes). At context 4096, 28 layers, eight KV heads and head
dimension 128, the FP16 KV estimate is 448 MiB. The managed reserve is
2048 MiB per device. The single-node control was a managed head with its
own loopback worker (28 layers). The pair added the second physical worker
via a pinned mTLS relay (planned split `26,2`). The split is what the
deployed planner requested, not a measurement of each tensor's location.

We ran single then pair, then pair then single. Each group was created
fresh, warmed up once, and served seven sequential streamed requests to
the head's native loopback `/completion`, not the transparent router.
All 28 measured requests produced nonempty text and reported 200 input
and 128 generated tokens (seed 17, temperature zero, EOS ignored, prompt
cache off). Text quality and equivalence were not assessed. See the
[measured results](./performance-evaluation.md#managed-single-node-versus-two-machines)
for timings, traffic, memory and recovery.

**Failed controls.** Initially a mismatched worker appeared ready and the
head accepted the split, but load transmitted only 136,646 bytes and no
remote relay remained connected. The runtime reported an RPC version
mismatch and handshake failure. We rejected those apparent distributed
results. After matching the builds, both the RTX worker and a separate
Intel Iris Xe host timed out at the ten-minute readiness limit over a
2.5 Gbps Windows bridge. With an operator-selected 1 Gbps adapter the
RTX pair completed both blocks. The specific cause of the bridge stalls
is unknown. The test groups were deleted, the managed engines left stopped,
and the operator removed the temporary route. No raw RPC port was exposed
for the managed runs.

### Reproduce on an isolated paired cluster

Use PowerShell 7.4 or later on the Windows head. Configure the same local
model on `maistr0-auto-head` (loopback 8080), and install matching
`maistr0-auto-rpc` workers (loopback 50052). Use an idle cluster without
other groups. Set `$worker` to the paired node ID and `$adapter` to the
head's **active route** to that worker. The script neither installs
runtimes nor changes routing, trust or firewall rules.

```powershell
.\scripts\measure-managed-shards.ps1 -Worker $worker -Adapter $adapter -Runs 7
.\scripts\measure-managed-shards.ps1 -Worker $worker -Adapter $adapter -Runs 7 -PairFirst
```

The [runner](../scripts/measure-managed-shards.ps1) emits JSON with the
profile, per-request timings, NIC counters and hardware snapshots. Compare
the profile, token counts and splits across blocks. It checks the local
listener owner, nonzero planned shares, the head's loopback relay socket,
and the parent process's connection to the selected peer on the named
adapter. Also inspect the traffic and GPU samples: a socket alone does not
prove remote computation. Counters include all traffic on that adapter.

Only with permission to interrupt this test group, add
`-InterruptLocalWorker` to the first invocation. It checks the **local**
managed worker's group membership, PID, executable, start time, parent and
listener before stopping it, then records state transitions and explicitly
rebuilds the pair. It never signals a remote process. The runner deletes
groups by returned ID in `finally`. If creation fails before an ID is
returned, inspect the dashboard and remove only the identified failed test
group before retrying. Do not run this fault exercise on a serving cluster.

## NVIDIA GPU

- [ ] Validation completed: partial. See the [managed worker test](#managed-llamacpp-on-two-windows-machines).
- Machine / OS / driver / tester / date: **untested**
- Engine revision / CUDA or other backend / build flags: **untested**
- Model / revision / quantization / context / runtime flags: **untested**
- Whole-model output / device verification: **untested**
- Prompt tokens/s / decode tokens/s / first-token latency / repetitions: **untested**
- Shard topology / network / lifecycle / rebuild evidence: matched b13559
  over a 1 Gbps path; the earlier failed attempt follows.
- Failures / fallback / evidence links: on 2026-12-20, a two-node llama.cpp
  b13549 RPC attempt failed before inference. The worker had an RTX 2070
  reporting 8,220 MiB, 7,449 MiB free; its backend build was not recorded.
  The head was the Vulkan build on the AMD GPU host below, connected through
  a 2.5 Gbps Windows network bridge. Weight upload
  failed with `recv failed (bytes_recv=5791820, size_to_recv=10985396)`, and
  the connection kept reconnecting. Pings, including fragmented 8 KB pings,
  succeeded. The cause is unverified, and no figures were recorded.

## AMD GPU

- [ ] Validation completed: partial. llama.cpp was run directly, without the
      mAIstr0 router or group lifecycle.
- Machine / OS / driver / tester / date: Ryzen AI 9 HX 370 with Radeon 890M
  integrated GPU (UMA, shared with 81,528 MiB RAM), Windows 11 Pro
  10.0.26300 amd64, AMD driver 32.0.32015.7029. Tested on 2026-12-20 by an AI
  coding agent on the maintainer's workstation. mAIstr0 0.1.1.28 working tree.
- Engine revision / ROCm-HIP or Vulkan backend / build flags: llama.cpp b13549
  (`3b72f5d93`), the upstream `llama-b13549-bin-win-vulkan-x64.zip` release.
  Vulkan backend; build flags are the upstream release defaults and were not
  recorded separately.
- Model / revision / quantization / context / runtime flags: Llama 3.2 3B
  Instruct GGUF, `sha256:dde5aa3fc5ffc17176b5e8bdc82f587b24b2678c6c66101bf7da77af9f7ccdff`,
  Q4_K_M (1.87 GiB). Flags: `-ngl 99 -c 4096 -np 1`. Loopback runs added
  `--rpc 127.0.0.1:50052 --tensor-split 1,1`.
- Whole-model output / device verification: all 29 layers were offloaded;
  1,918.35 MiB of weights were on `Vulkan0`. Streamed responses contained
  text; the content was not reviewed.
- Prompt tokens/s / decode tokens/s / first-token latency / repetitions:
  - `llama-bench` on a single device, two runs: pp512 869.16 ± 19.80 and
    866.22 ± 16.77 tokens/s; tg128 31.39 ± 0.24 and 33.09 ± 0.85 tokens/s.
  - `llama-server` medians of seven warm runs, 115-token prompt and 128
    output tokens: TTFT 187.1 ms, prompt 664.8 tokens/s, decode 31.2 tokens/s.
    Startup to healthy took 9.99 s.
- Shard topology / network / lifecycle / rebuild evidence: loopback only.
  One `rpc-server` on the same GPU took a 1:1 split.
  - `llama-bench`: pp512 765.26 ± 14.56 and tg128 30.24 ± 0.48 tokens/s.
  - `llama-server`: TTFT 187.1 to 227.9 ms, prompt 556.9 tokens/s, decode
    29.9 tokens/s. Startup to healthy took 14.37 s.

  No network was crossed, and no mAIstr0 group was created.
- Failures / fallback / evidence links: killing the RPC worker caused a
  connection reset 733.5 ms later. The head then exited with `0xC0000409`
  (`Remote RPC server crashed or returned malformed response`). No CPU
  fallback was observed. Vulkan reported 77,452 MiB free on the iGPU while
  the host had about 18,240 MiB available, which prompted the
  [unified-memory cap](./shard-planner.md). For details, see the
  [Phase 5 evaluation](./performance-evaluation.md#real-hardware-llamacpp-on-one-machine).

## Intel Arc or integrated GPU

- [ ] Validation completed: no successful inference measurement. An Iris Xe
  worker timed out on the bridge path described above; this does not
  establish a device incompatibility.
- Machine / discrete or shared memory / OS / driver / tester / date: **untested**
- Engine revision / SYCL or Vulkan backend / build flags: **untested**
- Model / revision / quantization / context / runtime flags: **untested**
- Whole-model output / device verification: **untested**
- Prompt tokens/s / decode tokens/s / first-token latency / repetitions: **untested**
- Shard topology / network / lifecycle / rebuild evidence: **untested**
- Failures / fallback / evidence links: **untested**

## Apple silicon

- [ ] Validation completed: untested
- SoC / unified memory / macOS version / tester / date: **untested**
- Engine revision / Metal or MLX backend / build flags: **untested**
- Model / revision / quantization / context / runtime flags: **untested**
- Whole-model output / device verification: **untested**
- Prompt tokens/s / decode tokens/s / first-token latency / repetitions: **untested**
- llama.cpp RPC topology / network / lifecycle / rebuild evidence: **untested**
- Failures / unsupported modes / fallback / evidence links: **untested**

## CPU-only

- [ ] Validation completed: untested
- CPU / instruction set / RAM / OS / tester / date: **untested**
- Engine revision / CPU backend / build flags / thread count: **untested**
- Model / revision / quantization / context / runtime flags: **untested**
- Whole-model output / device verification: **untested**
- Prompt tokens/s / decode tokens/s / first-token latency / repetitions: **untested**
- Managed CPU shard-placement refusal / standalone RPC experiments: **untested**
- Failures / unsupported modes / evidence links: **untested**

## Intel NPU

- [ ] Validation completed: untested
- NPU / memory accounting / OS / driver / firmware / tester / date: **untested**
- Engine revision / OpenVINO backend / build flags: **untested**
- Model / revision / quantization / context cap / runtime flags: **untested**
- Whole-model output / operation shapes / actual NPU use: **untested**
- Prompt tokens/s / decode tokens/s / first-token latency / repetitions: **untested**
- Separate-host RPC / topology / lifecycle / rebuild evidence: **untested**
- Failures / CPU fallback / evidence links: **untested**

## AMD NPU

- [ ] Validation completed: untested
- XDNA generation / OS / driver / XRT or runtime / tester / date: **untested**
- Engine revision / XDNA or FastFlowLM backend / build flags: **untested**
- Model / revision / quantization / context cap / runtime flags: **untested**
- Whole-model output / operation shapes / actual NPU use: **untested**
- Prompt tokens/s / decode tokens/s / first-token latency / repetitions: **untested**
- Separate-host RPC / topology / lifecycle / rebuild evidence: **untested**
- Failures / CPU fallback comparison / evidence links: **untested**

## Snapdragon

- [ ] Validation completed: untested
- SoC / HTP generation / OS / SDK / driver / tester / date: **untested**
- Engine revision / Hexagon backend / build flags: **untested**
- Model / revision / quantization / context / runtime flags: **untested**
- Whole-model output / operation shapes / actual NPU use: **untested**
- Prompt tokens/s / decode tokens/s / first-token latency / repetitions: **untested**
- Separate-host RPC / topology / lifecycle / rebuild evidence: **untested**
- Failures / unsupported OS / CPU fallback / evidence links: **untested**
