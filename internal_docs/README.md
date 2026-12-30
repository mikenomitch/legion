# Internal Docs

Working material: plans, to-dos, and development notes. Nothing here is written
for a public audience — it is allowed to be unfinished, speculative, blunt about
gaps, and out of date.

Anything fit for users, operators, or contributors reading the code belongs in
[`docs/`](../docs/README.md) instead. That includes deeply technical material:
architecture and behavior docs are public.

## What goes where

| Put it here | Put it in `docs/` |
| --- | --- |
| Design plans, proposals, critiques | The shipped feature's reference page |
| To-do lists, milestones, roadmaps | Documented current behavior |
| Judgement-call records | Limitations a *user* needs to know (also state them publicly) |
| Competitive gap analyses | Honest "not implemented yet" notes on a real page |
| Library evaluations, migration write-ups | Architecture and internals |
| Assorted development notes | Operational runbooks |

## Current work

- [TODO.md](TODO.md) — the higher-level To Do list. Open work at the top grouped
  by area, shipped work in the Done section at the bottom. Check things off as
  you finish them.
- [architecture-audit-2026-10-09.md](architecture-audit-2026-10-09.md) — the
  2026-10-09 whole-codebase review for design-level errors, with per-finding
  fix status.
- [architecture-review-2026-11-07.md](architecture-review-2026-11-07.md) —
  the 2026-11-07 review against best-in-class designs: networking and mesh,
  scheduler, state store, plugin seams, and AI readiness, with each finding
  filed in TODO.md.
- [differentiators.md](differentiators.md) — the running list of what makes
  Legion different from K8s and Nomad (part idea list, part roadmap).
- [stateful-vs-nomad-k8s.md](stateful-vs-nomad-k8s.md) — honest gap analysis of
  the stateful primitives against StatefulSets and Nomad.
- [systemd-and-chef-analysis.md](systemd-and-chef-analysis.md) — could Legion
  replace systemd and/or Chef? What works today, the four gaps that block the
  service-supervisor claim, and the `converge`-runtime shape for host config.

## Notes

- [launch-spot-check-findings.md](launch-spot-check-findings.md) — the
  2026-10-11 pre-launch spot check on a real 3-manager, 2-worker AWS cluster
  and macOS: what works, eight P0s (batch tasks never finish, DAG ordering,
  HA strands workers, stock images fail in Linux containers, and more), and
  the shims the run needed. The rig and runbook are in
  [`tests/spot-check/`](../tests/spot-check/README.md). Every finding is fixed in #17;
  outcomes and deferrals are in
  [launch-spot-check-fixes-plan.md](plans/launch-spot-check-fixes-plan.md).
- [aws-phase1-findings.md](aws-phase1-findings.md) — the first real AWS
  benchmark run (2026-08-02/03): phase 1 passed, and it surfaced a
  manager heartbeat ceiling that was fsync-bound through raft. Start here
  to pick that work back up — what was measured, what was fixed, what we
  got wrong, and what to do next.
- [aws-phase2-findings.md](aws-phase2-findings.md) — the second AWS run
  (2026-08-04), and the one that found the scheduler's actual ceiling:
  **74% of plan applies are rejected and re-planned**, so throughput
  *falls* as eval threads are added. Also the five-row throughput table
  that is now the regression test for every scheduler change, what the
  rig got wrong (every cell of the first campaign was invalid, each for a
  different reason), and one claim retracted after checking the source.
- [aws-phase5-findings.md](aws-phase5-findings.md) — the fifth AWS run: the
  scheduler now outruns the CLI load generator at every fill level; the
  night's commit-path and intake fixes with their evidence
- [aws-phase4-findings.md](aws-phase4-findings.md) — the fourth AWS run: the
  rig was measuring its own submission ceiling, so phases 2-3 throughput
  numbers are retracted
- [aws-phase3-findings.md](aws-phase3-findings.md) — the third AWS run
  (2026-08-04), which measured #189 and **retired the phase-2
  diagnosis**: plan-apply rejections went 31.9% -> **0%**, per-eval plan
  time fell 36%, p99 fell 42% — and throughput did not move (86.6 ->
  80.35 alloc/sec at 5,000 nodes). Conflicts were real and are fixed, but
  they were never the ceiling; `apply` (the raft commit) is 67% of plan
  time and the scheduler runs ~7x below what its own planning cost
  permits. Also a read-connection-pool hypothesis raised and refuted
  in the same session.
- [isolate-runtime-phase0-findings.md](isolate-runtime-phase0-findings.md)
  — the isolate runtime's Phase 0 measurements (2026-11-11), taken in a
  4-vCPU Firecracker guest container, not the AWS rig: wasmtime 50 start,
  idle memory per image, slots per layout, epoch and fuel overhead, fiber
  against stackless waits (a store keeps a stack either way, which moved
  the build to fibers), binary size, compile times. The AWS run is open.
- [development.md](development.md) — running locally, Linux worker containers,
  the `legion-guest` and `legion-isolate` release artifacts and the isolate
  images and tests, gRPC poking, CI lint baseline.
- [suspend-resume-linux-verification.md](suspend-resume-linux-verification.md)
  — Linux-only checks (KVM, cgroup v2, `/proc`) for each phase of the
  suspend/resume/oversubscription plan, with commands and pass criteria.
- [rustyriver-migration.md](rustyriver-migration.md) — porting streaming
  persistence from the Litestream binary to the embeddable rustyriver crate.
- [ui-api-explorer.md](ui-api-explorer.md) — library evaluation behind the in-app
  API Explorer.
- [old-notes.md](old-notes.md) — original Bear notes, kept for archaeology.

## Plans

Design plans and proposals live in [`plans/`](plans/). Each plan carries a
`> **Judgement calls:**` pointer under its title.

**Every non-trivial feature gets a plan before the code** — a new user-facing
surface, subsystem, default, security boundary, format change, or migration.
When one is required and what goes in it:
[`plans/README.md`](plans/README.md).

| Plan | Status |
| --- | --- |
| [adaptive-scheduler-concurrency-plan.md](plans/adaptive-scheduler-concurrency-plan.md) | in execution (phases 1–3 shipped 2026-08-04, default `observe`); its motivating "4 beats 16" measurement was retracted the next day ([aws-phase4-findings.md](aws-phase4-findings.md)), so phase 0 now has to find a conflict-bound cell before phase 4's default flip can be argued |
| [agent-governance-plan.md](plans/agent-governance-plan.md) | in execution (2026-11-08): the audit journal, token expiry by default, child tokens, approval gates, per-token rate limits, the caller-aware catalog, MCP 2025-06-18 with full RPC coverage, and usage rollups shipped. Deferred: follower-side journaling, an external audit sink, inline child-token narrowing, multi-party approvals, budgets, MCP HTTP SSE/auth |
| [artifact-system-plan.md](plans/artifact-system-plan.md) | shipped |
| [artifact-cache-and-prewarm-plan.md](plans/artifact-cache-and-prewarm-plan.md) | in execution (Phase 1 partly shipped as the node content store, Phase 3 partly as suspend plan Phase 7a) |
| [device-model-and-plugin-seams-plan.md](plans/device-model-and-plugin-seams-plan.md) | in execution (2026-11-08, review findings PLG1–PLG5 and AI6; public pages [devices.md](../docs/devices.md), [plugin-system.md](../docs/plugin-system.md), [namespaces.md](../docs/namespaces.md), [artifacts.md](../docs/artifacts.md), [task-runtime-container.md](../docs/task-runtime-container.md)): a device model (exec device plugins `legion-device/1`, `resources.devices`, topology-aware assignment at insert, CDI edits for containers, env for exec, device health, device quota, reference `nvidia` and `fake` plugins); a model-scale artifacts cache and ORAS layer caching; panic containment and quarantine for scheduling, rollout, node-check, and fetcher plugins; typed, cached node checks; OCI runtime classes; CEL job rules. Not run on real GPUs, gVisor, or Kata. MIG/MPS, VFIO, DRA claims, task-runtime containment, WASM hooks, P2P and lazy loading, job mutation, secrets providers, and rollout hooks deferred |
| [autoscaler-plan.md](plans/autoscaler-plan.md) | **superseded** by autoscaler-v2-plan; its Phase 1 (`legion job scale`, count overrides) shipped 2026-07-30 and is v2's Phase 0 |
| [autoscaler-v2-plan.md](plans/autoscaler-v2-plan.md) | shipped (Phase 1 scaling inputs, the engine core, Phase 2 task autoscaling as the bundled app, Phase 3 external sources/scale to zero/`scaling simulate`, Phase 4 plugins and standalone policies, and Phase 5a node-autoscaling substrate shipped 2026-10-28; Phase 6 the autoscaler's UI as app views, Phase 5b node groups run by the app with the `aws-asg` plugin, and Phase 7 sharded replicas with the 10,000-policy load test shipped 2026-10-28). Planned 2026-10-19: the autoscaler as a Legion app; `autoscale = true` defaults, overridable field by field per task, namespace, or cluster and resolved live; a self-reporting safeguard pipeline, JSON-RPC source/strategy/target plugins, cluster-wide usage rollups, node groups from simulated pending demand, sharded replicas. Service wake from zero, keyed/`count.per` scaling, vertical and predictive scaling deferred |
| [gitops-plan.md](plans/gitops-plan.md) | shipped (planned and built 2026-11-07; Phases G1-G3 in one change; public page [gitops.md](../docs/gitops.md)): `gitops`, a bundled app with one kind, `gitops/Repo` (a URL, a ref, a path, an interval). It deploys a repository's jobspecs into the Repo's namespace acting for the Repo (its own credential can do nothing), renders every file in a child process with imports confined to the checkout, preflights with `PlanJob` so a bad commit deploys nothing, keeps an inventory in status for prune and drift, and reports `Ready` from the rollouts; `legion gitops add|status|sync`, MCP tools, and a GitOps page, job panel, and Sync now action. SSH, webhooks, image automation, HA replicas, non-`normal` bands, and jobs with `permissions` deferred |
| [legion-apps-plan.md](plans/legion-apps-plan.md) | shipped (2026-10-19 plan; every phase A1-A6 shipped by 2026-10-29; A1 shipped 2026-10-28: `legion-system`, the reserved-glob rule, node `namespaces`, the system worker; A2 shipped 2026-10-28: `permissions`/`policies` on the `legion` identity granted at submit up to the submitter's, per-version grants with `legion acl grants`, the per-allocation API socket and `unix://` in the CLI, registration-pinned node `namespaces`/`legion.role`; A3 shipped 2026-10-28: app manifests and records, the app reconciler, `legion:self`, the `buildId` build marker, seeding, the `app` ACL resource and `legion app`; A6a shipped 2026-10-28: strict jobspec fields with did-you-mean and `--allow-unknown-fields`; A4 and A5 shipped 2026-10-28: app views and actions as the viewer with a signed viewer assertion, `legion app view`, sandboxed pages behind a `postMessage` bridge; A6b shipped 2026-10-29: app-declared jobspec extension keys): the substrate for ecosystem apps (autoscaler, GitOps): the `legion-system` namespace, node-side namespace restrictions, a default-on system worker in each manager, jobspec-declared permissions granted up to the submitter's, a per-allocation API socket, app manifests and lifecycle, declarative UI extensions (sandboxed pages second), and jobspec extensions (natural keys apps declare on the job, group, task, volume, port, or service, validated against app-declared JSON Schemas, with `apps.<app>` as the collision-proof spelling), with unknown jobspec fields becoming errors unless `--allow-unknown-fields`. Registry installs, tenant apps, and app-defined object kinds deferred |
| [ingress-app-plan.md](plans/ingress-app-plan.md) | in execution (planned 2026-11-07, revised 2026-11-08; Phases 1 and 2 built in the same change): the bundled `ingress` app, seeded disabled and turned on with `legion app enable ingress`. A `service.ingress = { host, path, stripPath }` jobspec key routes a hostname to a service; a per-request hyper proxy on ports 80 and 443 (HTTP/1.1 and HTTP/2 to clients, pooled HTTP/1.1 to backends, power-of-two-choices balancing, WebSocket upgrades, `X-Forwarded-*`); HTTPS from the cert manager (a `certs/Certificate` per routed host, HTTP-01 answered from the Issuer's thumbprint); where to point DNS (its own catalog service, a DNS check per route); operator bundles under `legion/apps/ingress/certs/`; `hardening.capabilities.add = ["net_bind_service"]` on exec tasks. A catalog watch stream, h2 to backends, per-namespace host ownership, metrics, passthrough routes, and wake on request planned (Phase 3) |
| [app-per-node-replicas-plan.md](plans/app-per-node-replicas-plan.md) | in execution (planned and built 2026-11-08, on the ingress PR): an app's `replicas` takes a number or `"per-node"` (manifest, `legion app set --replicas per-node`, the seed config), rendered as `count = { num = 1, per = "id" }`; `UpdateAppSettings`/`AppSettingsInfo` gain `per_node`; the seed config gains `pool`; the ingress defaults to per-node (every manager, or every node of its edge pool) |
| [app-actions-as-viewer-plan.md](plans/app-actions-as-viewer-plan.md) | shipped (planned and built 2026-10-29): app actions run as `<viewer> via app <app>` through a `delegation` claim on the viewer assertion, presented back in `legion-on-behalf-of` and bounded by the declared permission on the context and by the app's grant; the bundled autoscaler's Pause, Resume and Release use it. Delegation for views and pages deferred (non-goal) |
| [app-object-kinds-plan.md](plans/app-object-kinds-plan.md) | shipped (planned 2026-10-29 and revised the same day after an adversarial review; Phases O1-O4 built on branch `claude/app-objects`; public page [app-objects.md](../docs/app-objects.md)): app-owned object kinds, Legion's CRDs. Apps declare `kinds` (`<app>/<Kind>`) with closed JSON Schemas, `immutable` and `writeOnly` fields, an ACL `access` pinned to `object`/`job`/`scale`/`node`, and `requires` resolved from the spec and enforced on the writer (recorded as `authority`); people `legion object apply|get|list|delete|explain` them; the owning app reconciles them (`WatchObjects`, a framework reconcile loop) and reports conditions on the Status lane, from which the manager derives a summary `--wait` waits on; bounded `cleanup` instead of finalizers. O2 moved the autoscaler's standalone policies and node groups onto its own kinds; O3 bounds an app acting for an object by the object's recorded authority (`legion-for-object`, `via = "objects"`, object stamps, `--authority-lapsed`); O4 adds CEL validation `rules` on kinds, evaluated in the manager, fail-closed and cost-bounded, on the `cel` crate. Schema versions, owner references and core GC, watch resume, per-namespace quotas, and a generic SPA object browser deferred |
| [auth-acl-plan.md](plans/auth-acl-plan.md) | phases 1–4 executed |
| [container-runtime-exec-and-signals-plan.md](plans/container-runtime-exec-and-signals-plan.md) | shipped (all seven phases, 2026-07-31) |
| [exec-and-actions-plan.md](plans/exec-and-actions-plan.md) | shipped (all five phases) |
| [durability-and-ops-execution-plan.md](plans/durability-and-ops-execution-plan.md) | executed (workstreams A/B/C/D + adversarial verification, 2026-07-28); lanes topology opt-in |
| [egress-credential-injection-plan.md](plans/egress-credential-injection-plan.md) | in execution (Phase 1 shipped: KV-backed header credentials on external `https://` upstreams, injected by the node so the workload never holds them; identity/webhook providers and audit events planned; sandbox guests cannot reach upstreams yet) |
| [edge-admission-control-plan.md](plans/edge-admission-control-plan.md) | in execution (Phase 1 built: the per-node claim window that sheds edge starts `OVERLOADED` before boot when ratification is slow, and enforces `maxProvisionalPerNode`. Manager-side speculation shedding and deadline-aware ratification planned) |
| [edge-boot-plan.md](plans/edge-boot-plan.md) | shipped (phases 1–4); phase 0 measurement not run, phase 5 backlog |
| [edge-ratify-throughput-plan.md](plans/edge-ratify-throughput-plan.md) | in execution (Phase 1 shipped 2026-10-14: in-process ratify load harness, ratifications fenced by committed state instead of epochs, create decided inside the entry, ratify off the async runtime. Per-node RPC batching deferred on data, networked load test planned) |
| [gang-reservation-plan.md](plans/gang-reservation-plan.md) | shipped (2026-11-12: a long-waiting gang reserves room on the nodes it needs; backfill by room, not time) |
| [gang-scheduling-plan.md](plans/gang-scheduling-plan.md) | shipped (Phases 1–4 and Revision 3, 2026-11-12: views that follow a scale, readiness timeout, in-place restarts, local restarts as losses, gang-aware wake, whole-gang preemption, multi-level topology; cross-job and named cross-task gangs, a start barrier, and the UI badge not built) |
| [gated-sandbox-checkpoints-plan.md](plans/gated-sandbox-checkpoints-plan.md) | in execution (Phases 1 to 5 built: gated memory checkpoints, default deny, the static guest agent, gated idle signals, Legion-addressed TAPs, ingress into gated and TAP sandboxes, and upstreams in gated sandboxes; Phase 0, the real-VMM gate, is pending, so the gated-by-default flip is held) |
| [host-convergence-plan.md](plans/host-convergence-plan.md) | planned |
| [host-process-supervision-plan.md](plans/host-process-supervision-plan.md) | in execution (phases 1–3 landed; phase 4 uncommitted) |
| [job-status-plan.md](plans/job-status-plan.md) | shipped (per-replica outcomes and status-change events deferred) |
| [job-templates-plan.md](plans/job-templates-plan.md) | in execution |
| [job-updated-at-plan.md](plans/job-updated-at-plan.md) | shipped (detail-page header + node column label deferred) |
| [chunked-checkpoint-publish-plan.md](plans/chunked-checkpoint-publish-plan.md) | in execution (Phase 1 built: published parts as sealed, deduplicated chunks per job and dedup window, zero chunks skipped. Fetching only missing chunks, dirty-page hashing, and a real-S3 run are deferred) |
| [cluster-ca-provider-plan.md](plans/cluster-ca-provider-plan.md) | shipped (2026-10-14: the `clusterCa` provider seam — `builtin` default, `file` operator intermediate, `exec` external signer with a Vault PKI helper; post-sign verification, CSR manager certificates, heartbeat bundle pins, a leader-recorded agreement check, `legion net ca provider test`; switching providers without re-joining workers and per-manager agreement deferred) |
| [cert-manager-plan.md](plans/cert-manager-plan.md) | shipped (Phase 1, 2026-11-07: the bundled `certs` app with `certs/Issuer` (ACME, CA, self-signed) and `certs/Certificate` objects, ACME DNS-01 via Cloudflare or a webhook and HTTP-01 via the stateless `legion cert http01` responder, renewal with rate-limit-safe backoff, a Certificates page and overview card, `legion cert renew`. A job panel, RSA keys, more DNS providers, the ingress-shim extension, ARI, and datapath-answered challenges deferred) |
| [checkpoint-encryption-plan.md](plans/checkpoint-encryption-plan.md) | shipped (2026-10-11: published checkpoint parts sealed under per-part keys from the keyring's checkpoint key, with manual checkpoint-key rotation, parallel sealing, and streaming decrypt deferred) |
| [kv-encryption-plan.md](plans/kv-encryption-plan.md) | shipped (all four phases, 2026-09-21: KV values encrypted at rest by default, replicated keyring with the root key outside the store, `file`/`env`/`exec` providers, rotation + rewrap, join-time root key delivery; rendered task-config copies deliberately left for a follow-up plan) |
| [kv-reactive-task-updates-plan.md](plans/kv-reactive-task-updates-plan.md) | shipped |
| [kv-cert-delivery-plan.md](plans/kv-cert-delivery-plan.md) | shipped: live KV file updates (`onChange = "update"`) and KV-backed ingress certificates (`certFrom = { kv }`) |
| [late-binding-plan-apply-plan.md](plans/late-binding-plan-apply-plan.md) | shipped (phases 0–3; from Phase 4, capacity-aware skipping and `distinct` fallback lists shipped, partial commit and a full-pool lane not planned) |
| [manager-workload-identity-plan.md](plans/manager-workload-identity-plan.md) | in execution (phase 1 shipped: one credential path for every streaming store, the platform-identity chain checked at boot, the lease's missing conditional puts; `--restore-from` from the replica and credential introspection deferred) |
| [persistence-plan.md](plans/persistence-plan.md) | phases 0–1, 3 done |
| [preemption-and-eviction-plan.md](plans/preemption-and-eviction-plan.md) | shipped (graceful stop, six priority bands, plan-atomic preemption) |
| [multi-cluster-federation-plan.md](plans/multi-cluster-federation-plan.md) | planned |
| [multi-raft-persistence-plan.md](plans/multi-raft-persistence-plan.md) | planned |
| [raft-write-path-plan.md](plans/raft-write-path-plan.md) | in execution (2026-11-08, review SCH1/ST1/ST4): group commit, the leader executing each write once under `single` (speculative commit with undo records), one state-DB fsync per log purge instead of per entry, the log tail retained by bytes (`raft.logRetainBytes`), and data migrations as replicated control-lane entries. Deferred: a capture mutex per lane (per-lane DB files), speculation under `lanes`, overlapping capture with the quorum wait, logical commands (the first three now in lane-isolation-plan.md); purge barrier power-cut test passed 2026-11-12 |
| [rattle-fork-plan.md](plans/rattle-fork-plan.md) | planned (2026-12-29; no code, toolchain not built): a research fork that keeps the Rust shell and moves ACL evaluation, capacity, and plan-apply rules into `legion-decide`, a separate program proved in [Rattle](https://github.com/anthropics/rattle). Test oracle first, then shadow, then enforce. A full port is refused for now |
| [rattle-orchestrator-plan.md](plans/rattle-orchestrator-plan.md) | planned (2026-12-30; no code, toolchain not built): "Cohort", a separate from-scratch orchestrator in Rattle with Legion's value proposition and far fewer features. A proved core checks what untrusted plugins propose, systemd runs every workload, and sandboxes reach the network only through a proved gate. One machine first, then sandboxes, a fleet, plugins, Raft |
| [lane-isolation-plan.md](plans/lane-isolation-plan.md) | planned (2026-11-12): projection from the changeset, a pipelined lane (`raft.pipelineDepth`), a database file per lane under `lanes`, and one execution under `lanes` |
| [multi-eval-plans-plan.md](plans/multi-eval-plans-plan.md) | in execution: Phase 2 shipped (the fused settle in every placing handler whose plan is its last write, and no second settle write). Phase 1, one running eval per job, was built and measured and left out until a lane-bound rig run shows a gain. Phase 3 deferred behind it |
| [namespaces-plan.md](plans/namespaces-plan.md) | shipped 2026-10-19 (all four phases; public page [docs/namespaces.md](../docs/namespaces.md)): canonical `namespace/name` job ids (bare in `default`), explicit `namespaces` on ACL rules, services and instance keys namespaced with jobs, cross-namespace upstreams, tenant events, namespace metrics, the UI switcher and Namespaces pages, and namespace policies (aggregate per-band quota, counts, pools, runtimes, host volumes); hierarchy, rename/move and namespaced KV deliberately out |
| [read-model-coherence-plan.md](plans/read-model-coherence-plan.md) | in execution (all five phases built; raft shadow check deferred) |
| [mesh-control-path-plan.md](plans/mesh-control-path-plan.md) | shipped (planned and built 2026-11-08 for [architecture review](architecture-review-2026-11-07.md) NET1–NET9; calls: [mesh-control-path-plan_calls.md](calls/mesh-control-path-plan_calls.md)): per-service versioned endpoint sets with heartbeat deltas and work-stream pushes, memoized policy assignments, mesh TLS sessions kept across certificate refreshes and bounded by certificate expiry, streamed HTTP request bodies with `retries.maxBodyBytes`, IPv6 host:port handling and dual-stack ingress, the nftables guard's established short-circuit and counter interval, a CA-rotation splay, sharded per-connection counters, and 16,384 VIP blocks with a separate datapath port range. Pooled node-to-node tunnels, kTLS, netlink guard counters, and configurable port ranges deferred |
| [service-mesh-plan.md](plans/service-mesh-plan.md) | **authoritative for the mesh**; shipped M1–M10 (policy, HTTP mode, name-is-config, gated, ingress, handlers, mTLS, graph, sandbox vsock, templates) with two named deferrals — unifies the SD §8 follow-on with the handlers plan |
| [network-handlers-plan.md](plans/network-handlers-plan.md) | shipped as phases of service-mesh-plan (policy objects, `gated` mode, handlers); the `legion netd` process split is the deferred piece |
| [datapath-performance-plan.md](plans/datapath-performance-plan.md) | shipped: HTTP-mode pooling, `splice(2)` for bulk L4 on Linux, `least_latency` as the default strategy, the per-byte `legion_net_bytes_total` fix, `net_bench`; kTLS and multiplexed mesh tunnels deferred |
| [macos-gated-plan.md](plans/macos-gated-plan.md) | in execution: phases 1–3 (placement, the confined datapath, Seatbelt for `exec`, `pf` for Apple `container` VMs) implemented and unit-tested; phase 4, running it on macOS hardware, is open, so `auto` stays `host` on macOS |
| [mesh-interfaces-plan.md](plans/mesh-interfaces-plan.md) | shipped. Phase 0 fixed chain `dlp`/`log` and chain `onError`. Surface: one typed handler pipeline (S1), one upstream `to` whose scheme is its protocol (S2), `service.mesh` and TLS on ports (S3), one caller list (S4), one material source grammar and `FetchDatapathMaterial` (S5), and the removed knobs (S6). Datapath: the eBPF kernel classifier (A0–A3; host-mode egress enforced at `connect()`, transparent capture) and WASM plugins on proxy-wasm (B1–B3; `legion net plugin`). Deferred: `oci://` modules, streamed request bodies, plugin UI, see TODO |
| [nickel-config-language-plan.md](plans/nickel-config-language-plan.md) | shipped (2026-08-03; jsonnet removed, no compat shim) |
| [scheduler-performance-plan.md](plans/scheduler-performance-plan.md) | in execution |
| [scheduler-architecture-review-plan.md](plans/scheduler-architecture-review-plan.md) | proposals accepted; D1/D4/D5/D6 graduated into the two plans below, D8's local slice into the heartbeat plan |
| [scheduler-sharding-strategies-proposal.md](plans/scheduler-sharding-strategies-proposal.md) | proposal, revision 3 (sharding the scheduler across more raft groups; extends multi-raft Phase 8; recommends pool-keyed shards that are raft group **plus** own state file, co-located first, spread later, with plan shipping (M3) as the peer lever for planner-bound large fleets; Phase 0 attributes the October campaigns' wall per fleet-size regime before anything graduates) |
| [plan-path-scale-levers-plan.md](plans/plan-path-scale-levers-plan.md) | shipped (D4/D5/D6, 2026-07-30; batch-as-a-transaction, 2026-08-03) |
| [placement-and-commit-cost-plan.md](plans/placement-and-commit-cost-plan.md) | shipped (2026-11-08: review SCH2/SCH3/SCH4/SCH8, the SCH5 plan round trip, and gang topology (AI7); the SCH5 node-row half followed 2026-11-12; spot interruption and multi-level topology shipped 2026-11-12 with the gang follow-ups) |
| [plan-path-fleet-scaling-plan.md](plans/plan-path-fleet-scaling-plan.md) | in execution (per-eval cost that grows with node count, from the 2026-10-09 campaign: 99 ms/eval at 10k vs 36 at 5k; Phases 1-3 done; Phase 4 removed the per-eval node lookup and O(jobs) SQL scans and instruments the whole eval, AWS re-run pending) |
| [plan-apply-conflict-reduction-plan.md](plans/plan-apply-conflict-reduction-plan.md) | in execution (two-pass bind + candidate-list restoration + decorrelated tails landed; **measured on AWS 2026-08-04: rejections 31.9% -> 0%**, but throughput unchanged — see [aws-phase3-findings.md](aws-phase3-findings.md); the throughput half of that cell is retracted by [aws-phase4-findings.md](aws-phase4-findings.md), which found the rig measuring its own submission rate) |
| [eval-path-raft-cost-plan.md](plans/eval-path-raft-cost-plan.md) | in execution (claim/complete fusion + batched enqueue + eval-loop batching landed; phase 5 — in-memory reprojection memo + audit hardening — landed 2026-08-06; the AWS re-measurement is not run) |
| [jsonb-text-affinity-plan.md](plans/jsonb-text-affinity-plan.md) | shipped 2026-08-06 (every JSON column rebuilt to TEXT affinity); the `STRING`/`TIMESTAMP` half followed 2026-11-12 (TEXT, `job.created_at` INTEGER; calls #7–#9) |
| [node-loss-storm-plan.md](plans/node-loss-storm-plan.md) | shipped 2026-08-06 (below-default reschedule priority, empty-node filter, single-round batched fan-out, recovery counter); the AWS storm re-measurement is not run |
| [eval-thread-default-plan.md](plans/eval-thread-default-plan.md) | planned; **deliberately picks no number** (the 2026-08-05 sweep rose monotonically 177.27 → 251.68 alloc/s from 4 to 32 eval threads and its 64-thread cell was driver-bound, so `available_parallelism()` is wrong but the knee is unmeasured; Phase 0a is load-generator work and gates everything) |
| [eval-handler-deadline-plan.md](plans/eval-handler-deadline-plan.md) | shipped (2026-11-12): a five-minute deadline on each eval handler; a stuck handler's eval is requeued with a delay and the rest of its batch runs. Not built: a configurable deadline, a delivery limit, stopping the stuck thread |
| [bounded-candidate-scoring-plan.md](plans/bounded-candidate-scoring-plan.md) | shipped (opt-in `score_sample`, 2026-07-30) |
| [heartbeat-scale-plan.md](plans/heartbeat-scale-plan.md) | shipped (benchmark + batching + liveness + cadence, 2026-07-30) |
| [heartbeat-cadence-at-scale-plan.md](plans/heartbeat-cadence-at-scale-plan.md) | **shipped** 2026-08-03 (sizing + freshness warning + per-node lost windows + adaptive cadence); phase 5, adaptive cadence **on by default** at 2,500 beats/s, shipped 2026-10-09; the AWS reproduction is not run |
| [liveness-off-the-raft-path-plan.md](plans/liveness-off-the-raft-path-plan.md) | **shipped** 2026-08-03 (D8: heartbeats leave raft — leader-memory liveness, transitions-only replication, failover grace, digest, display checkpoint); phase 1's AWS measurement is not run |
| [liveness-ping-split-plan.md](plans/liveness-ping-split-plan.md) | **shipped** 2026-11-12: liveness pings (`Manager.Ping`) between full heartbeats, a liveness interval sized from `heartbeat.pingRatePerSecond` (10,000/s) that sets every lost window, the full heartbeat on its own sync interval, and per-pool freshness (metric, `legion node cadence` table, warning). The AWS rig rerun is not done; pings as `StreamWork` frames deferred |
| [aws-comparative-benchmark-plan.md](plans/aws-comparative-benchmark-plan.md) | in execution (cross-system campaign rerun 2026-10-14 with every store on NVMe, results in [docs/benchmarks.md](../docs/benchmarks.md)) |
| [worker-simulation-plan.md](plans/worker-simulation-plan.md) | shipped (2026-07-30) |
| [launch-blockers-and-security-gaps-plan.md](plans/launch-blockers-and-security-gaps-plan.md) | shipped (2026-11-08): Tier 1 spot-check bugs and four security gaps; deferrals in §9, AWS re-run pending |
| [launch-spot-check-fixes-plan.md](plans/launch-spot-check-fixes-plan.md) | in execution (every 2026-10-11 spot-check finding fixed in #17, open; P1-5 in part; deferrals in §8.7; AWS re-run pending) |
| [worker-plane-auth-plan.md](plans/worker-plane-auth-plan.md) | in execution: Phases 0 to 8 built; hardware verification open (launch blocker: workers on other hosts lose exec, logs, and the mesh. Also owns local workload isolation: ACLs on by default, the host guard, gated containers by default, the container privilege floor, and the `host` grant for host-level jobs. Carries the sandbox-exec plan's ticket caller class) |
| [scheduler-diagnosis-tooling-plan.md](plans/scheduler-diagnosis-tooling-plan.md) | planned (`legion scheduler diagnose` + the metric gaps that blocked the 2026-08-04 diagnosis) |
| [scheduler-plan-snapshot-plan.md](plans/scheduler-plan-snapshot-plan.md) | shipped |
| [scheduling-index-plan.md](plans/scheduling-index-plan.md) | shipped (phases 0–3; the group path and the Phase 4 backlog shipped with candidates-and-indexes-plan.md) |
| [candidates-and-indexes-plan.md](plans/candidates-and-indexes-plan.md) | shipped (2026-11-12): `fit` sees `maxAllocations`, the per-node permit flag, in-place allow-lists, truncation for every task shape but gangs (`distinct`, stateful, `count.per` by partition enumeration, co-placed groups), plugin index kinds, device dims, `indexHint`, the heap walk, and the volume-pin apply fence |
| [security-gap-closure-plan.md](plans/security-gap-closure-plan.md) | shipped (2026-10-17): the README's and TODO's known security gaps plus an audit's findings — KV reads through jobspecs, root-worker path escapes, node credentials leaving the node, forged identities, plaintext raft; direct exec revocation push, fleet certificates, and git/OCI fetch judging deferred |
| [service-discovery-final-plan.md](plans/service-discovery-final-plan.md) | v1 shipped; §8 mesh follow-on superseded by service-mesh-plan.md |
| [service-discovery-plan.md](plans/service-discovery-plan.md) | superseded (rationale + full mesh design) |
| [service-discovery-mesh-and-config.md](plans/service-discovery-mesh-and-config.md) | superseded (cookbook + mesh extensions) |
| [service-discovery-critique.md](plans/service-discovery-critique.md) | superseded (self-critique) |
| [session-snapshot-start-plan.md](plans/session-snapshot-start-plan.md) | planned (2026-11-12): opt-in session starts from a per-node memory snapshot of a template guest, restored as a fork, falling back to a boot |
| [spot-interruption-plan.md](plans/spot-interruption-plan.md) | shipped (2026-11-12: the worker's EC2 spot watcher and `legion node interrupt`; gangs keep off and move off interrupted nodes; other clouds via a handler) |
| [stateful-workloads-and-instance-identity-plan.md](plans/stateful-workloads-and-instance-identity-plan.md) | shipped |
| [task-runtime-rename-plan.md](plans/task-runtime-rename-plan.md) | shipped |
| [task-start-critical-path-plan.md](plans/task-start-critical-path-plan.md) | shipped (phases 1–3: start stage timings, startup probing for health checks, gated namespaces before their listeners; phases 4–5, 2026-11-12: health transitions reported on `StreamWork` between heartbeats, a streamed placement's policy assignment on its delta; follow-up: the worker state file written off the lock, TAP devices without `ip`, the rest of the worker's blocking work off the task-manager lock) |
| [ui-jump-hints-plan.md](plans/ui-jump-hints-plan.md) | shipped |
| [operator-ui-gaps-plan.md](plans/operator-ui-gaps-plan.md) | shipped (2026-10-12; public-address auto-detect, a manager reverse proxy, and `GetAllocation` deferred) |
| [manager-reverse-proxy-plan.md](plans/manager-reverse-proxy-plan.md) | planned (open an allocation's or instance's web UI through the manager when node ports are closed: one-time code for a target-scoped cookie, an L4 tunnel on the worker plane, a new `proxy` ACL resource; subpath first, a host per target in Phase 2, `legion proxy` port-forward in Phase 3; multi-host needs worker-plane-auth Phase 1) |
| [ui-holistic-polish-plan.md](plans/ui-holistic-polish-plan.md) | shipped (2026-09-02; embedding the UI in the binary deliberately left open) |
| [ui-task-and-template-redesign-plan.md](plans/ui-task-and-template-redesign-plan.md) | shipped 2026-10-12 (task page tabs, guided template launch, Actions tab; run history, server-side fan-out and a template plan RPC deferred) |
| [workload-identity-oidc-plan.md](plans/workload-identity-oidc-plan.md) | shipped (task identities) |
| [volume-plugin-system-plan.md](plans/volume-plugin-system-plan.md) | shipped (v1; CSI bridge + snapshot/clone deferred) |
| [sandbox-snapshots-and-fast-start-plan.md](plans/sandbox-snapshots-and-fast-start-plan.md) | superseded in part by suspend-resume-and-oversubscription (§0 convergence shipped; mechanics still the reference) |
| [suspend-resume-and-oversubscription-plan.md](plans/suspend-resume-and-oversubscription-plan.md) | in execution (Phases 1-7 shipped, Phase 8 deferred, KVM checks pending) |
| [suspend-resume-and-oversubscription-plan.md](plans/suspend-resume-and-oversubscription-plan.md) | in execution (Phases 1-3 and 7a shipped, KVM checks pending) |
| [lazy-memory-restore-plan.md](plans/lazy-memory-restore-plan.md) | in execution: Phase 1 built (restores trust the content store's digest instead of rehashing every part, cloud-hypervisor v52+ restores on demand, `config.memory_restore = "lazy" \| "eager"` with `lazy` the default). KVM measurement open. Streaming a published restore, working-set prefetch, and cloud-hypervisor `copyonwrite` planned (executes the suspend plan's Phase 8 lazy memory item) |
| [sandbox-scaling-plan.md](plans/sandbox-scaling-plan.md) | in execution: Phases 0–6 shipped (measurement, group commit and write trimming, `StreamWork` delivery, blocked evals, untombstoned minted ids, archived idle keyed instances, and the `session` instance mode with running sessions as node-owned soft state and promotion); session suspend, identity, and the session log deferred; Phase 7's wake on request is built under wake-on-request-plan (keyed and archived instances); Phases 8+ planned (snapshot-clone density, a sub-VM seam, cells past a measured trigger) |
| [scheduler-lane-entry-cost-plan.md](plans/scheduler-lane-entry-cost-plan.md) | in execution: Phase 1 shipped (keyed placements bind their instance from two indexes instead of scanning the task's whole population, the largest piece of serial lane time in the profile), and since 2026-11-12 a bind outside a rollout no longer grows with the live population; the pipelined lane (Phase 2, now in lane-isolation-plan.md) and one fsync per entry (Phase 3) designed, not built |
| [session-durability-and-routing-plan.md](plans/session-durability-and-routing-plan.md) | in execution in #36 (Phases 1–5 built; real-S3, sandbox-memory and edge-move runs open) (builds on session mode: concurrent starts on each node, sessions that survive a worker restart, the start node in the session id, edge starts picked by a load balancer outside Legion with no manager on the path, sessions that sleep on their node, and `store` sessions that move between nodes without split brain; a batched raft session directory deferred behind a trigger) |
| [park-plan.md](plans/park-plan.md) | in execution: Phases 1–2 built (`suspend.park` and `$LEGION_PARK_SOCKET` with `park`, `unpark`, `busy`, `status`; a park suspends a keyed instance from its node as a local suspension with reason `park`, or a session on its node; a per-park checkpoint kind; `busy` holds the idle policy off; the socket inside sandbox guests over the guest agent's vsock). Executes the suspend plan's deferred `hint` signal in another shape. Timed wake, Legion-run tools that wake their caller, park state across worker restarts, and publishing a keyed park under `durability = "store"` planned |
| [wake-on-request-plan.md](plans/wake-on-request-plan.md) | in execution: Phase 1 shipped (`suspend.wake`, `legion start gateway` that resumes a suspended keyed instance on a request and holds it until the instance serves, `CONNECT` for any declared port, a wake webhook, wake fields on `GetInstance`); gateway metrics, waking sessions, and node-local wake on connect planned |
| [checkpoints-on-stream-plan.md](plans/checkpoints-on-stream-plan.md) | shipped Phase 1 (checkpoint requests pushed on `StreamWork`, reports on an early heartbeat, so suspend and resume no longer wait on the cadence). A report path that skips the heartbeat is deferred until early beats show up as load |
| [sandbox-exec-plan.md](plans/sandbox-exec-plan.md) | in execution: Phases 1 to 3 built and Phase 0 measured on one host; KVM and rig verification open (exec into Linux microVMs over the guest agent's vsock, and direct exec with worker-verified tickets as a third caller class on the worker-plane-auth listener; implemented together with worker-plane-auth, which it amends in §9) |
| [rootfs-base-cache-plan.md](plans/rootfs-base-cache-plan.md) | in execution: Phase 1 built and booted on real KVM (cloud-hypervisor) in the sandbox-boot campaign (one base root disk per image per node, cloned per sandbox, per-sandbox files by debugfs, `ensure_image_base` for prefetchers, one tag resolution per burst); artifacts on the cached path, the `container` runtime, visibility, and Firecracker planned |
| [sandbox-boot-throughput-plan.md](plans/sandbox-boot-throughput-plan.md) | shipped, phases 1–3 (raw disks and `hvc0` on cloud-hypervisor, `running` on guest readiness, `stateful.placement`, the worker's start and stop paths off the lock, measured on AWS: 0.23 s a boot, 69 a second from four 4-vCPU nodes); phase 4's lock fixes (a 96-vCPU node at 150 to 200 boots a second sustained); and (2026-11-12) the root disk ceiling's fix, clones spread over full copies of each base, not yet re-measured |
| [suspend-resume-ui-plan.md](plans/suspend-resume-ui-plan.md) | shipped (UI-1 to UI-6, with the §7.3 server reads: ListNodeUsage, GetNodeContent, last_stop, checkpoint_support) |
| [session-ui-plan.md](plans/session-ui-plan.md) | shipped (UI only: sessions and envelopes on the job, instance, allocation, node, and task pages, Promote and End, and bounded fetching, polling, and rendering for very large session counts; `ListInstances` paging, counts, and node/envelope filters deferred to the API) |
| [elastic-session-envelopes-plan.md](plans/elastic-session-envelopes-plan.md) | in execution: Phase 1 built (`stateful.envelope.max` and `shrinkAfter`: each node grows and shrinks its session envelope between a floor and a ceiling, one scheduler-lane entry per resize, a shrink capped on the node first); preemptible elastic room and a fleet resize budget planned |
| [shared-alloc-dir-proposal.md](plans/shared-alloc-dir-proposal.md) | proposal |
| [swappable-seams-plan.md](plans/swappable-seams-plan.md) | shipped (2026-10-14: one attachment type for the datapath, one listener and dialer, the typed worker ↔ `netd` boundary, one object-storage layer, DNS on hickory-proto, the egress proxy on hyper, and the VIP and mesh-TLS fixes; the `legion netd` process split, a `NetdInput` wire encoding, GCS/Azure, and a `Vmm` trait deferred) |
| [data-dir-env-plan.md](plans/data-dir-env-plan.md) | shipped (`LEGION_DATA_DIR`; no config-file field, by design) |
| [revisions-and-watches-plan.md](plans/revisions-and-watches-plan.md) | in execution: built (review ST2, ST3, ST5, AI5): revisions on job/allocation/KV reads and writes, blocking reads, `Manager.Watch` with resume and resync-required, failover-safe event ids, follower read-after-write, linearizable reads, `StreamWork` resume from a revision, the heartbeat offload, `RunJob` compare-and-set, plan diffs, and MCP `legion_watch`/`legion_job_run` wait; `WatchObjects` on the journal, a persisted modify revision, and watches on other kinds deferred |
| [workspace-crate-split-plan.md](plans/workspace-crate-split-plan.md) | shipped (2026-11-10): five crates in a chain (`legion-proto` → `-core` → `-worker` → `-manager` → the binary); a clean build peaks at 5.0 GB where it took 9.0, and the test build, which a 16 GB machine could not finish, fits. Deferred: the store out of the manager crate, a datapath crate, a plugin API crate, publishing |
| [isolate-runtime-plan.md](plans/isolate-runtime-plan.md) | in execution (written 2026-10-28; Phases 1 to 5 built and hardened 2026-11-11, public page [task-runtime-isolate.md](../docs/task-runtime-isolate.md), [Phase 0 findings](isolate-runtime-phase0-findings.md) from a container only). Built: `legion-isolate` with cordon hosts and a compiler that confine themselves in eight layers (namespaces, a PID-namespace fork, an empty mount root, Landlock, seccomp with argument filters), the `js` and `python` images, request/tenant/session lifetimes, hibernation and page-out, tiers with the pre-flight check, memo and `--fallback vm`, ingress and egress through the envelope's datapath, child VMs, `legion isolate stats|get`; verified end to end through a manager in a container (debug builds), the VM tier only with an `exec` stand-in. As built it differs from the design below: fibers for every guest and no WASI 0.3 world, hibernation keeps only the `state` map, paging is kernel reclaim on the host cgroup, a gRPC host protocol instead of PROXY v2, `entry` not pre-initialized. Deferred: the AWS Phase 0 run and density campaign, a release-build end-to-end timing (debug builds missed the 2 ms target), a real KVM run of the VM tier, dropping the host's kernel uid, `durability = "store"`, gateway wake, `cordonBoundary = "vm"` and the rest of Phase 6 beyond the slot layouts as config, `js-small`, ES modules, packages, streaming bodies, fuzzing, aarch64, a release. The design: a second, lighter sandbox tier. Isolates are WebAssembly components on wasmtime (pooling allocator, copy-on-write images, Cranelift ahead of time), with JS (StarlingMonkey) and Python (CPython for WASI) as pre-initialized images, in a confined `legion-isolate` host process per cordon (trust partition, default per namespace) with one shard per core; they start in microseconds, hold no stack while they await on the stackless callback ABI, page out and hibernate (as session checkpoints) when idle, and do all I/O through the worker's egress datapath. Burst: each run happens in one place, chosen before it starts (a session run with `tier = auto`), or an isolate drives a VM it owns as a child while staying the session's address; Legion never re-runs a stopped run. Builds on the child-sessions, resize, session-runs, derived-content, and runtime-disable plans. V8 (Phase 7, behind a trigger), continuation migration (Phase 8), shared pool envelopes, and promoting isolate sessions deferred or refused |
| [child-sessions-plan.md](plans/child-sessions-plan.md) | shipped (2026-11-10, all four phases): a unit that owns sessions or keyed instances of a sibling task (a top-level `children` block), started with `--owner` under `job:write`, with a ticket at a node, or from inside a task over the API socket with no credential; a typed owner reference (`session`, `instance`, `allocation`) stored with the child (the session's launch payload, or an indexed column on the instance row); session children end by their node or the managers' owner notices, keyed children in their owner's own stop or destroy entry (other ends by a 5-second leader sweep); promotion carries ownership; `owner` and `root` identity claims on keyed children; connection handoff over `legion-handoff.sock`. The isolate host's start path is built with the isolate runtime (2026-11-11: `vm.acquire()`, request and tenant isolates owning children under a new owner kind `isolate`). Session children have no identity claims or tenant label (sessions have neither); grandchildren, cross-job children, and children that move with their owner are refused by design |
| [resize-plan.md](plans/resize-plan.md) | shipped (2026-11-10): Phases 1 to 4. Vertical scaling of running units (`memory`, `memoryMax`, `cpu`) as an override over the spec: `legion alloc resize` and `legion instance resize` in place (one scheduler-lane compare-and-set for a top-level allocation, node-local inside an envelope, runtimes answering `needs_restart` rather than restarting, a sandbox's ceiling through its balloon within its boot size), `legion job resize` for a task-level override beside the count override (in place where it fits, `--replace` for the rest, dropped by a submit that changes `resources`), and `--move` for a keyed instance with a `suspend` block or a `store` session; an instance keeps its size across its allocations. Sandbox paths and a `store` session's move are not run here (no KVM); the `isolate` row is built with that runtime (2026-11-11: a session isolate's `memory` and `memoryMax` live, `cpu` answers `not_supported`), and the autoscaler's vertical strategies are autoscaler-v2's own phase. Memory hotplug, `cores`, and devices are non-goals ([docs](../docs/resize.md)) |
| [session-runs-plan.md](plans/session-runs-plan.md) | shipped (2026-11-10, Phases 1 and 2): `legion session run` / `RunSession`, one call that runs once in a fresh, single-use session of an `exec`, `container`, or `sandbox` session task with a `run` block and returns stdout, stderr, exit, a JSON result, and named files; a stopped run is data; the task's own command under `job:write`, any other with `exec:write`; per-node idempotency; the `Workload` service on the API socket. Phase 3 (prepared VMs) waits on sandbox-scaling Phase 8; the isolate fields (`tier`, `tenant`, `session_id`, `args`, `nextTier`) and isolate tasks answering runs natively are built with the isolate runtime (2026-11-11) |
| [derived-content-plan.md](plans/derived-content-plan.md) | shipped (Phase 1, 2026-11-10): a `derived` class of the node content store for everything Legion builds from verified inputs, keyed by inputs and builder, one budget (`content.budgets.derived`, which replaced `LEGION_SANDBOX_ROOTFS_CACHE`), single-flight builds, never fetched or published; sandbox root disk bases live on it and `GetNodeContent` lists it. Phase 2 is half built with the isolate runtime (2026-11-11): the `cwasm` kind and its confined `legion-isolate compile` recipe exist, while `preinit-image` and `preinit-entry` have no builder; Phase 3 (`vm-base`) for prepared VMs |
| [runtime-disable-plan.md](plans/runtime-disable-plan.md) | shipped (2026-11-10, Phases 1 and 2): `legion operator runtime disable <runtime> [--namespace] [--drain]`, one replicated record per runtime that refuses every start in scope (placement, router and edge sessions, claims, resumes, restarts) on managers and workers within one heartbeat, blocks evals under `runtime_disabled:<runtime>` and wakes them on `enable`, and with `--drain` suspends what can be suspended and gracefully stops the rest; the CVE response for runc, the VMMs, and runtime plugins. Per-node scopes and advisory feeds deferred; the isolate runtime's own reaction (§6.5: an `auto` run of a task with a VM task goes to the VM) is built with that runtime (2026-11-11) |

## Judgement calls

[`calls/`](calls/) holds one record per plan: the decisions taken where the plan
was ambiguous, contradictory, or silent — what was decided, what the alternatives
were, and why.

**Every non-trivial feature must leave one.** Name the file after its plan with
`_calls` appended (`plans/<name>.md` → `calls/<name>_calls.md`), append to the
existing file rather than starting a second one, and link it from the plan
header. Entries give the call, the alternatives, the trade-off, and why — ranked
by project impact. The full template and a worked example:
[`calls/README.md`](calls/README.md).

- [agent-governance-plan_calls.md](calls/agent-governance-plan_calls.md)
- [architecture-audit-2026-10-09_calls.md](calls/architecture-audit-2026-10-09_calls.md)
- [artifact-system-plan_calls.md](calls/artifact-system-plan_calls.md)
- [artifact-cache-and-prewarm-plan_calls.md](calls/artifact-cache-and-prewarm-plan_calls.md)
- [device-model-and-plugin-seams-plan_calls.md](calls/device-model-and-plugin-seams-plan_calls.md)
- [autoscaler-plan_calls.md](calls/autoscaler-plan_calls.md)
- [autoscaler-v2-plan_calls.md](calls/autoscaler-v2-plan_calls.md)
- [legion-apps-plan_calls.md](calls/legion-apps-plan_calls.md)
- [gitops-plan_calls.md](calls/gitops-plan_calls.md)
- [app-actions-as-viewer-plan_calls.md](calls/app-actions-as-viewer-plan_calls.md)
- [app-object-kinds-plan_calls.md](calls/app-object-kinds-plan_calls.md)
- [auth-acl-plan_calls.md](calls/auth-acl-plan_calls.md)
- [aws-comparative-benchmark-plan_calls.md](calls/aws-comparative-benchmark-plan_calls.md)
- [bounded-candidate-scoring-plan_calls.md](calls/bounded-candidate-scoring-plan_calls.md)
- [cluster-ca-provider-plan_calls.md](calls/cluster-ca-provider-plan_calls.md)
- [cert-manager-plan_calls.md](calls/cert-manager-plan_calls.md)
- [container-runtime-exec-and-signals-plan_calls.md](calls/container-runtime-exec-and-signals-plan_calls.md)
- [container-task-kind-macos_calls.md](calls/container-task-kind-macos_calls.md)
- [data-dir-env-plan_calls.md](calls/data-dir-env-plan_calls.md)
- [datapath-performance-plan_calls.md](calls/datapath-performance-plan_calls.md)
- [edge-admission-control-plan_calls.md](calls/edge-admission-control-plan_calls.md)
- [edge-boot-plan_calls.md](calls/edge-boot-plan_calls.md)
- [edge-ratify-throughput-plan_calls.md](calls/edge-ratify-throughput-plan_calls.md)
- [egress-credential-injection-plan_calls.md](calls/egress-credential-injection-plan_calls.md)
- [elastic-session-envelopes-plan_calls.md](calls/elastic-session-envelopes-plan_calls.md)
- [exec-and-actions-plan_calls.md](calls/exec-and-actions-plan_calls.md)
- [gated-restore-datapath-wait_calls.md](calls/gated-restore-datapath-wait_calls.md): the 5 s datapath wait on every sandbox restore (no plan, a fix to the gated checkpoints plan's wait)
- [gated-sandbox-checkpoints-plan_calls.md](calls/gated-sandbox-checkpoints-plan_calls.md)
- [rattle-fork-plan_calls.md](calls/rattle-fork-plan_calls.md)
- [rattle-orchestrator-plan_calls.md](calls/rattle-orchestrator-plan_calls.md)
- [revisions-and-watches-plan_calls.md](calls/revisions-and-watches-plan_calls.md)
- [rootfs-base-cache-plan_calls.md](calls/rootfs-base-cache-plan_calls.md)
- [sandbox-boot-throughput-plan_calls.md](calls/sandbox-boot-throughput-plan_calls.md)
- [sandbox-clean-stop_calls.md](calls/sandbox-clean-stop_calls.md)
- [security-gap-closure-plan_calls.md](calls/security-gap-closure-plan_calls.md)
- [swappable-seams-plan_calls.md](calls/swappable-seams-plan_calls.md)
- [sandbox-exec-plan_calls.md](calls/sandbox-exec-plan_calls.md)
- [sandbox-scaling-plan_calls.md](calls/sandbox-scaling-plan_calls.md)
- [sandbox-snapshots-and-fast-start-plan_calls.md](calls/sandbox-snapshots-and-fast-start-plan_calls.md)
- [scheduler-lane-entry-cost-plan_calls.md](calls/scheduler-lane-entry-cost-plan_calls.md)
- [park-plan_calls.md](calls/park-plan_calls.md)
- [wake-on-request-plan_calls.md](calls/wake-on-request-plan_calls.md)
- [checkpoints-on-stream-plan_calls.md](calls/checkpoints-on-stream-plan_calls.md)
- [session-durability-and-routing-plan_calls.md](calls/session-durability-and-routing-plan_calls.md)
- [gang-scheduling-plan_calls.md](calls/gang-scheduling-plan_calls.md)
- [gang-reservation-plan_calls.md](calls/gang-reservation-plan_calls.md)
- [spot-interruption-plan_calls.md](calls/spot-interruption-plan_calls.md)
- [heartbeat-cadence-at-scale-plan_calls.md](calls/heartbeat-cadence-at-scale-plan_calls.md)
- [heartbeat-scale-plan_calls.md](calls/heartbeat-scale-plan_calls.md)
- [host-convergence-plan_calls.md](calls/host-convergence-plan_calls.md)
- [ingress-app-plan_calls.md](calls/ingress-app-plan_calls.md)
- [app-per-node-replicas-plan_calls.md](calls/app-per-node-replicas-plan_calls.md)
- [host-process-supervision-plan_calls.md](calls/host-process-supervision-plan_calls.md)
- [task-start-critical-path-plan_calls.md](calls/task-start-critical-path-plan_calls.md)
- [session-snapshot-start-plan_calls.md](calls/session-snapshot-start-plan_calls.md)
- [job-status-plan_calls.md](calls/job-status-plan_calls.md)
- [job-templates-plan_calls.md](calls/job-templates-plan_calls.md)
- [jsonb-text-affinity-plan_calls.md](calls/jsonb-text-affinity-plan_calls.md)
- [job-updated-at-plan_calls.md](calls/job-updated-at-plan_calls.md)
- [read-model-coherence-plan_calls.md](calls/read-model-coherence-plan_calls.md)
- [operator-ui-gaps-plan_calls.md](calls/operator-ui-gaps-plan_calls.md)
- [ui-holistic-polish-plan_calls.md](calls/ui-holistic-polish-plan_calls.md)
- [ui-task-and-template-redesign-plan_calls.md](calls/ui-task-and-template-redesign-plan_calls.md)
- [chunked-checkpoint-publish-plan_calls.md](calls/chunked-checkpoint-publish-plan_calls.md)
- [checkpoint-encryption-plan_calls.md](calls/checkpoint-encryption-plan_calls.md)
- [isolate-runtime-plan_calls.md](calls/isolate-runtime-plan_calls.md)
- [child-sessions-plan_calls.md](calls/child-sessions-plan_calls.md)
- [resize-plan_calls.md](calls/resize-plan_calls.md)
- [session-runs-plan_calls.md](calls/session-runs-plan_calls.md)
- [derived-content-plan_calls.md](calls/derived-content-plan_calls.md)
- [runtime-disable-plan_calls.md](calls/runtime-disable-plan_calls.md)
- [kv-encryption-plan_calls.md](calls/kv-encryption-plan_calls.md)
- [kv-reactive-task-updates-plan_calls.md](calls/kv-reactive-task-updates-plan_calls.md)
- [kv-cert-delivery-plan_calls.md](calls/kv-cert-delivery-plan_calls.md)
- [join-token-file-and-cli-timeouts_calls.md](calls/join-token-file-and-cli-timeouts_calls.md)
- [launch-blockers-and-security-gaps-plan_calls.md](calls/launch-blockers-and-security-gaps-plan_calls.md)
- [launch-spot-check-fixes-plan_calls.md](calls/launch-spot-check-fixes-plan_calls.md)
- [lazy-memory-restore-plan_calls.md](calls/lazy-memory-restore-plan_calls.md)
- [liveness-off-the-raft-path-plan_calls.md](calls/liveness-off-the-raft-path-plan_calls.md)
- [liveness-ping-split-plan_calls.md](calls/liveness-ping-split-plan_calls.md)
- [manager-contention-instrumentation_calls.md](calls/manager-contention-instrumentation_calls.md)
- [managers-page-raft-members_calls.md](calls/managers-page-raft-members_calls.md)
- [manager-reverse-proxy-plan_calls.md](calls/manager-reverse-proxy-plan_calls.md)
- [manager-workload-identity-plan_calls.md](calls/manager-workload-identity-plan_calls.md)
- [macos-gated-plan_calls.md](calls/macos-gated-plan_calls.md)
- [mesh-control-path-plan_calls.md](calls/mesh-control-path-plan_calls.md)
- [mesh-interfaces-plan_calls.md](calls/mesh-interfaces-plan_calls.md)
- [multi-cluster-federation-plan_calls.md](calls/multi-cluster-federation-plan_calls.md)
- [multi-raft-persistence-plan_calls.md](calls/multi-raft-persistence-plan_calls.md)
- [nickel-eval-budget_calls.md](calls/nickel-eval-budget_calls.md)
- [raft-write-path-plan_calls.md](calls/raft-write-path-plan_calls.md)
- [lane-isolation-plan_calls.md](calls/lane-isolation-plan_calls.md)
- [write-path-cost-followups_calls.md](calls/write-path-cost-followups_calls.md)
- [multi-eval-plans-plan_calls.md](calls/multi-eval-plans-plan_calls.md)
- [namespaces-plan_calls.md](calls/namespaces-plan_calls.md)
- [network-handlers-plan_calls.md](calls/network-handlers-plan_calls.md)
- [service-mesh-plan_calls.md](calls/service-mesh-plan_calls.md)
- [nickel-config-language-plan_calls.md](calls/nickel-config-language-plan_calls.md)
- [persistence-plan_calls.md](calls/persistence-plan_calls.md)
- [placement-and-commit-cost-plan_calls.md](calls/placement-and-commit-cost-plan_calls.md)
- [plan-apply-conflict-reduction-plan_calls.md](calls/plan-apply-conflict-reduction-plan_calls.md)
- [candidates-and-indexes-plan_calls.md](calls/candidates-and-indexes-plan_calls.md)
- [plan-path-fleet-scaling-plan_calls.md](calls/plan-path-fleet-scaling-plan_calls.md)
- [plan-path-scale-levers-plan_calls.md](calls/plan-path-scale-levers-plan_calls.md)
- [pre-benchmark-hardening_calls.md](calls/pre-benchmark-hardening_calls.md)
- [preemption-and-eviction-plan_calls.md](calls/preemption-and-eviction-plan_calls.md)
- [scheduler-sharding-strategies-proposal_calls.md](calls/scheduler-sharding-strategies-proposal_calls.md)
- [service-discovery-final-plan_calls.md](calls/service-discovery-final-plan_calls.md)
- [shared-alloc-dir-proposal_calls.md](calls/shared-alloc-dir-proposal_calls.md)
- [stateful-workloads-and-instance-identity-plan_calls.md](calls/stateful-workloads-and-instance-identity-plan_calls.md)
- [suspend-resume-and-oversubscription-plan_calls.md](calls/suspend-resume-and-oversubscription-plan_calls.md)
- [suspend-resume-ui-plan_calls.md](calls/suspend-resume-ui-plan_calls.md)
- [session-ui-plan_calls.md](calls/session-ui-plan_calls.md)
- [test-build-footprint_calls.md](calls/test-build-footprint_calls.md)
- [binary-size_calls.md](calls/binary-size_calls.md)
- [todo-bug-sweep-2026-11-08_calls.md](calls/todo-bug-sweep-2026-11-08_calls.md)
- [todo-closeout-2026-11-10_calls.md](calls/todo-closeout-2026-11-10_calls.md)
- [todo-closeout-2026-11-11_calls.md](calls/todo-closeout-2026-11-11_calls.md)
- [correctness-gaps-2026-11-12_calls.md](calls/correctness-gaps-2026-11-12_calls.md)
- [volume-plugin-system-plan_calls.md](calls/volume-plugin-system-plan_calls.md)
- [worker-plane-auth-plan_calls.md](calls/worker-plane-auth-plan_calls.md)
- [worker-simulation-plan_calls.md](calls/worker-simulation-plan_calls.md)
- [workspace-crate-split-plan_calls.md](calls/workspace-crate-split-plan_calls.md)
- [workload-identity-oidc-plan_calls.md](calls/workload-identity-oidc-plan_calls.md)
