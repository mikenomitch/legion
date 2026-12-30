# Cohort: a From-Scratch Rattle Orchestrator

> **Judgement calls:** [../calls/rattle-orchestrator-plan_calls.md](../calls/rattle-orchestrator-plan_calls.md)

**Status: PLANNED.** No code, and no toolchain built yet. "Cohort" is a working name.
[Rattle](https://github.com/anthropics/rattle) was read at commit `3237c14`
(2026-12-17). Every Rattle snippet here is a sketch that no compiler has checked, and
every size in §8 is an estimate.

**In one paragraph:** Cohort makes Legion's promise (easy, fast, extensible, built for
agents) with a much smaller program, and adds one Legion cannot make: *the core
cannot break its own rules, whatever the plugins and agents around it do*. It is one
Rattle binary with a proved decision core. It never starts a process itself. It asks
systemd to, over a socket, because Rattle cannot spawn. It begins as a single-machine
tool, becomes an agent sandbox host, and then a fleet.

This is a different product from the [Rattle fork](rattle-fork-plan.md), which keeps
Legion and proves a few of its decisions. Phase 0 is mostly shared, so doing it once
informs both.

## 1. Problem statement

People now let agents write jobs, schedulers, and policies, and run code nobody has
read. The orchestrator is what stands between that code and the fleet. In Legion,
Nomad, and Kubernetes, that wall is held up by tests and review, and each new feature
is another chance to put a hole in it.

Legion is also about 394,000 lines, too large to prove. A core small enough to prove
has to be designed that way from the first commit.

## 2. The same value proposition, promise by promise

| Legion promises | Cohort | When |
| --- | --- | --- |
| One binary, one command per node | Kept, on Linux with systemd. Containers also need `podman`, and sandboxes need `firecracker`. | Phase 1 |
| Runs processes, containers, and microVMs | Kept. All three are systemd units. | Phases 1, 2 |
| Batteries included | Fewer: discovery, rollouts, ACLs, KV, and private networking. Ingress and certificates run as a bundled job. | Phases 3, 4 |
| Readable job specs | Changed: TOML or JSON. Nickel still works by piping its JSON in. | Phase 1 |
| Raft is optional | Kept. One manager on local disk by default. | Phase 5 |
| Fast at large scale | Aimed at 1,000 nodes first. No claim until measured. | Phase 3 |
| Plugins everywhere | Changed, and stronger: plugins *propose*, and the core checks. | Phase 4 |
| Built to run agents | Kept, and the lead feature: a sandbox whose only way out is a proved gate. | Phase 2 |
| MCP, JSON everywhere, dry runs, safe retries | Kept from the first release. MCP follows in the second. | Phases 1, 2 |
| Easy local dev on a Mac | **Lost.** Rattle targets x86-64 Linux only. | – |
| Web UI | Late. | After 4 |
| State you can query with SQL | **Lost.** `cohort state export` writes JSON. | Phase 1 |

**Not attempted:** WebAssembly isolates, per-service mTLS, eBPF, OIDC workload
identity, streaming state to object storage, suspend and resume, GitOps.

## 3. Prior art

- **[Anvil](https://www.usenix.org/conference/osdi24/presentation/sun-xudong)** (OSDI
  2024) proved three Kubernetes controllers in Verus, at 4.5 to 7.4 lines of proof per
  line of code. It proves that controllers *eventually* converge. Rattle cannot state
  that yet, so we prove safety and test progress.
- **[Verdi Raft](https://github.com/uwplse/verdi-raft)** needed about 50,000 lines of
  Coq and 18 months for Raft alone. That is why replication comes last.
- **[Fonseca et al.](https://www.cs.purdue.edu/homes/pfonseca/papers/eurosys2017-dsbugs.pdf)**
  (EuroSys 2017) found 16 bugs in three verified distributed systems. None was in a
  protocol. They were in specs, tools, and the layer that talks to the outside. So our
  testing effort goes to the edges (§10).
- **Podman Quadlet** already runs containers as systemd units, so §7.2 is well-trodden.
- **TigerBeetle and FoundationDB** keep the core free of I/O and test it in a
  deterministic simulator. We copy that shape. It is also what makes proofs feasible.

## 4. Jobs to be done, by persona

**Someone with one server and a few apps**
- When I have an app to run, I want one command that keeps it running and restarts it
  after a reboot, so I do not have to learn a platform.

**Agent platform builder**
- When I run code an agent wrote, I want to list the few places it may reach and be
  sure there is no other way out, so one bad prompt does not become a breach.

**Cluster operator**
- When I let a team or an agent customize placement, I want their mistake to cost them
  speed and never my cluster, so I can say yes.
- When the manager dies, I want everything it said "done" to still be true after it
  comes back.

**Autonomous agent**
- When I change something, I want to preview it, retry it safely, and get an error I
  can act on, so I do not need a person watching.

**Security admin**
- When I need to know what the system guarantees, I want to read a few pages of
  definitions, not the source.

*Not in scope:* anyone who needs a Mac, Arm, or Windows worker, or a production SLA.

**Scenario: the clumsy scheduler.** An agent writes a placement plugin that puts
everything on one node. The core accepts proposals until the node is full, refuses the
rest with a reason, and falls back to its own choice. Nothing is overcommitted.

## 5. Goals and non-goals

**Goals**
- From an empty Linux box to a running service in under a minute.
- One binary with a Rattle verdict, no foreign code, and no axioms.
- The theorems in §7.8, over definitions a reviewer can read in an hour.
- A crash of Cohort never stops a workload.

**Non-goals**
- Feature parity with Legion, or a migration path from it.
- Proving that work gets done, that it is fast, or that it leaks nothing through timing.
- Verifying systemd, Podman, Firecracker, WireGuard, or the kernel.
- Production use while Rattle's own README rules it out.

## 6. What Rattle gives and withholds

| Fact about Rattle today | What we do about it |
| --- | --- |
| `std` cannot start a process | systemd starts them, asked over D-Bus (§7.2) |
| No TLS, no crypto library, no constant-time claims | The kernel's WireGuard encrypts between nodes. We write SHA-256 and HMAC only (§7.5). |
| `async` but no runtime. Threads, `epoll`, Unix and TCP sockets, `fsync`, and `splice` exist | Threads at the edge, one pure core (§7.1) |
| No package manager or macros, and no JSON or HTTP library | We write JSON, HTTP/1.1, D-Bus, and TOML. One JSON codec serves the API, MCP, and plugins. |
| A panic or a full heap kills the process | Crash-only design: replay the log and re-adopt the units |
| Contracts cover system calls, not what lands on disk | We write a small disk model, and it is trusted (§7.4) |
| Large crates hit the checker's step limit | Crates of about 1,000 lines, as Rattle's own guide advises |

## 7. Proposed design

### 7.1 Shape

```
 CLI ─ Unix socket ─┐                                      ┌─▶ disk: append, fsync
 MCP ─ stdio ───────┤  ┌────────────────────────────────┐  │
 workers ─ HTTP ────┼─▶│ core: step(state, event)       │──┼─▶ replies
 plugins ─ socket ──┤  │   pure · total · proved        │  │
 timers ────────────┘  └────────────────────────────────┘  └─▶ orders to workers
     threads: proved memory-safe            effects run only after the log is synced
```

The core is a function. It takes the state and one event, and returns the changed state
and a list of effects. It reads no clock and makes no system call; time arrives as an
event.

```rattle
#[total]
pub fn step(state: &mut State, event: Event) -> Vec<Effect>
    requires { specs.Good state.old }
    ensures { specs.Good state.new × specs.Justified state.new event result }
```

`Good` says what must always hold, such as "no node is over capacity". `Justified` says
that every effect has a reason in the state: no unit starts without a committed
placement. The empty state is `Good`, so every state Cohort reaches is.

### 7.2 Running work: everything is a systemd unit

The worker holds one D-Bus connection to systemd and calls `StartTransientUnit`,
`StopUnit`, and `ListUnitsByPatterns`.

| Runtime | The unit runs |
| --- | --- |
| `exec` | the command itself, as a named user |
| `container` | `podman run --cgroups=split …` |
| `sandbox` | `firecracker --config-file …` |

- **Limits** are unit properties (`MemoryMax`, `CPUQuotaPerSecUSec`), so systemd owns
  the cgroups.
- **Names** carry the allocation: `cohort-<allocation>.service`. After a crash the
  worker lists its units and adopts them, so workloads never notice.
- **Exit codes** survive a worker restart, because units set `RemainAfterExit`.
- **Logs** go to a file through the unit's output setting.
- **Reboots** clear transient units. So `cohort up` installs Cohort itself as a permanent
  unit, and it starts the jobs again from its log.

This costs a hard dependency on systemd. In return there is one supervisor, already
trusted on nearly every Linux server, and nothing in our own binary runs `fork`.

### 7.3 The sandbox gate

A sandbox boots with **no network device**. Its one channel is vsock, which Firecracker
presents on the host as a Unix socket. Cohort listens there. A small agent in the guest
offers a local HTTP proxy and forwards each request to the gate.

```toml
[[task]]
name = "agent"
runtime = "sandbox"
image = "agents/python"
reach = ["api.github.com:443", "*.pypi.org:443"]   # nothing else, by construction
```

The gate matches the name, resolves it itself, refuses private and link-local addresses,
and connects. **Theorem:** every connection made for a sandbox is to an address the
resolver gave for a name and port that its committed spec allows. The resolver is
trusted to answer truthfully. A program that ignores the proxy fails closed.

`reach` works only with the built-in `sandbox` runtime. On any other runtime the job is
refused, because a setting that does nothing would look like protection.

One-shot units turn the image into a disk, using `podman` and `mkfs.ext4`. The guest
kernel and agent are a separate download. Neither is trusted: a broken one breaks only
its own sandbox.

It does not decrypt traffic, so it controls *where* and not *what*. A guest can still
send secrets to a host it is allowed to reach. And because the gate lives in Cohort,
restarting Cohort drops a sandbox's open connections, though not the sandbox.

### 7.4 State

An append-only log, plus a snapshot. A change is acknowledged only after `fsync`.
Several changes share one sync. There is no SQLite.

**Theorem:** after any crash the disk model allows, replay gives a state that includes
everything acknowledged. The disk model is ours and trusted: bytes synced before the
crash survive, and unsynced bytes may be missing or torn.

### 7.5 Nodes and networking

```console
$ cohort token create            # on the manager
cohort_7f3a…
$ cohort join cohort_7f3a…       # on the new machine
joined as node-2 (8 cores, 32 GiB)
```

- **Joining.** The token holds the manager's address and a one-time secret. The worker
  makes a WireGuard key pair and sends only the public half. An HMAC keyed by the secret
  protects both directions, so nothing secret crosses the wire and TLS is not needed.
- **After joining,** all manager-worker traffic runs inside WireGuard. The `ip` and `wg`
  commands run as one-shot units.
- **Discovery.** Each node answers DNS for `web.cohort` and forwards TCP to healthy
  instances.
- **Remote CLI.** Over SSH (`cohort --host user@box`), so there is no public API port.
- **Before ACLs exist** (Phases 1 and 2), the local socket admits only root and members
  of a `cohort` group, checked by the kernel's peer credentials.

### 7.6 Scheduling: propose, then check

Finding a good placement is a heuristic, and there is nothing to prove about "good". So:

1. A **proposer** suggests nodes. The built-in one packs tightly and spreads replicas.
2. The **checker**, inside `step`, accepts a proposal only if it fits, the constraints
   hold, and the job still wants it. This is the proved part, and it is small.

The proposer can then be tuned, replaced, or wrong without touching a proof. Amounts are
integers: millicores and bytes.

### 7.7 Extensions

A plugin is an ordinary Cohort job that speaks newline-delimited JSON on a Unix socket,
in any language. Three kinds to start:

| Kind | It is asked | What the core still enforces |
| --- | --- | --- |
| `placer` | "Where should these go?" | capacity, constraints, namespace |
| `scaler` | "How many should there be?" | the job's `min` and `max` |
| `runtime` | "Turn this task into a unit" | unit name, limits, user, and no `reach` tasks |

A plugin that is slow, dead, or wrong gets a deadline and then the built-in answer.
Compared with Legion's in-process Rust plugins, each call is slower. No plugin can crash
or corrupt the manager.

### 7.8 What is proved, and what is only tested

| # | Theorem | Phase |
| --- | --- | --- |
| T1 | No node is ever given more than its capacity | 1 |
| T2 | Every effect traces to a committed decision | 1 |
| T3 | Acknowledged changes survive any crash the disk model allows | 1 |
| T4 | Printing a value as JSON and parsing it gives it back; the parser never panics | 1 |
| T5 | A sandbox reaches only what its spec allows | 2 |
| T6 | Every change was allowed by the ACL rules in force; a deny always wins | 3 |
| T7 | A rollout never itself takes a job below its healthy minimum | 3 |
| T8 | At most one leader per term, and committed entries never change | 5 |

The whole binary is also proved free of undefined behavior.

**Only tested:** that jobs do start, that failures are noticed, all performance, and that
systemd, Podman, Firecracker, and WireGuard do what we think.

**Trusted:** Rattle's checker, front end, and Linux model, our specs, and our disk model.
Rattle documents known holes in its own checker and front end. The public claim must be
"checked against a written spec", never "unhackable".

### 7.9 What a user types

```toml
# web.toml
name = "web"

[[task]]
name = "app"
runtime = "container"
image = "docker.io/library/nginx:1.29"
count = 3
memory = "256MiB"
cpu = 0.5
port = 80
check = { http = "/", every = "5s" }
```

```console
$ sudo cohort up                 # manager and worker on this machine
$ cohort plan web.toml           # what would change, and nothing else
+ web/app ×3   container   256MiB   0.5 cpu
$ cohort run web.toml
$ cohort status web
web/app   3/3 healthy   version 1
$ cohort run big.toml
error: no_capacity: "big/db" needs 64GiB and no node has more than 29GiB free
hint: lower `memory`, or add a node with `cohort token create`
```

Every command takes `--json`. Every change takes `--key` for safe retries. `cohort mcp`
serves the same operations to agents, read-only unless started with `--write`.

## 8. Layout and size

A new repository, built with Bazel, with Rattle pinned and archived.

| Crates | Rattle lines (est.) | Proof |
| --- | --- | --- |
| `core/`: state, checker, ACLs, rollouts | 6,000 | Functional |
| `log/`: records, snapshot, recovery | 1,500 | Functional |
| `gate/`: rules, resolver, forwarding | 1,500 | Functional |
| `codec/`: JSON, TOML, HTTP, D-Bus | 7,000 | JSON round trip; the rest memory-safe |
| `worker/`: units, health checks, DNS, proxy | 5,000 | Memory-safe |
| `cli/`, `mcp/` | 5,000 | Memory-safe |
| `raft/` (Phase 5) | 3,000 | Functional |

That is roughly 26,000 lines before Raft, about 9,000 of them functionally proved, not
counting the JSON round trip. At the 2.4 to 8.7 lines of proof per line that Rattle's
own code shows, those 9,000 cost 22,000 to 78,000 lines of AnTT. Raft could cost as much again. The memory-safe
crates start in Rattle's Rust dialect, which often needs no handwritten proof.

## 9. Implementation phases

**Phase 0: three spikes.** Each one can end the project cheaply.
1. Build and archive the toolchain. It needs x86-64 Linux with AVX2, 32 GiB of memory,
   and about 12 cores. Upstream says four to six hours.
2. From Rattle, start a systemd unit over D-Bus, read its exit code, and stop it.
3. Prove T1 for a toy `step` with nodes, jobs, and place/release events.

**Stop if** spike 3 needs more than 10 lines of proof per line of code, if a one-line
change to the core takes over 5 minutes to recheck, or if spike 2 needs foreign code.

**Phase 1: one machine.** `cohort up`, `plan`, `run`, `status`, `logs`, `stop`, with
`exec` and `container`. T1 to T4.
- *Useful alone:* it replaces hand-written unit files and Docker Compose on one server.

**Phase 2: agent sandboxes, still one machine.** `sandbox`, the gate, `cohort exec`
into a guest, and MCP. T5.
- *Useful alone:* a safe place to run agent code. This is the release to show people.

**Phase 3: a fleet.** Join, WireGuard, heartbeats, rescheduling, rollouts, discovery, KV,
and ACLs. T6 and T7.
- *Useful alone:* a small-cluster alternative to Nomad.

**Phase 4: extensions.** Placers, scalers, and runtimes, plus a bundled ingress job
running Caddy.
- *Useful alone:* agents can customize a cluster they cannot break.

**Phase 5: three managers.** Raft and T8. Until then a lost manager means restoring its
log, and running workloads carry on meanwhile.

**After that, on demand:** a web UI, snapshots and resume, encrypted secrets.

## 10. Testing plan

Effort goes where verified systems have actually failed: the edges and the specs.

- **Simulation.** `step` is deterministic, so a simulator drives thousands of nodes
  through crashes, partitions, and clock jumps from one seed. This is where progress
  ("the job does start") gets tested.
- **Crash testing.** Kill at every write in a virtual machine with a fault-injecting
  disk, to check the disk model as well as the code.
- **Real edges.** Each release runs against several versions of systemd, Podman, and
  Firecracker.
- **Escape attempts.** A hostile guest tries raw sockets, DNS tricks, redirects,
  rebinding, and malformed vsock messages.
- **Fuzzing** of every parser, even the proved ones, since the spec may be wrong.
- **Planted bugs.** Break each theorem's code on purpose and check that the build fails.
- **Benchmarks** against Legion on the same machines, both numbers published.

## 11. Rollout

- Nothing exists to migrate. Cohort shares no format or API with Legion.
- **It stays a research preview while Rattle is one.** Upstream says Rattle is not
  maintained, takes no contributions, and is not for production. We pin a commit, archive
  the source and the compiler, and carry our own fixes.
- Releases ship the binary, the verdict, and the definitions the theorems use.
- Rattle's Apache-2.0 `NOTICE` ships too, since its library is linked in.

## 12. Open questions

1. **Is systemd acceptable everywhere we care about?** It rules out Alpine and most
   containers. Lean: yes, and say so on the first page.
2. **How does a worker learn its memory size?** Rattle's model assumes the program does
   not open special files, and `/proc/meminfo` may count as one. Lean: ask a one-shot
   unit, and let `cohort join --memory` override it.
3. **Does exec into a guest weaken the gate?** It is a second channel, from host to guest.
   Lean: keep it on a separate vsock port that never reaches the forwarder.
4. **Should Phase 1 use Rattle at all?** A Rust prototype would show sooner whether anyone
   wants this. Lean: no, because the proofs are the reason to exist and they shape the
   code. Revisit after Phase 0.

## 13. Acceptance criteria

- **Phase 0:** all three spikes work, and their proof ratio and recheck time are written
  here.
- **Phase 1:** a fresh Ubuntu LTS server goes from download to a healthy container in under
  60 seconds, image pull aside. `kill -9` on Cohort 1,000 times under load loses no
  acknowledged change and restarts no workload.
- **Phase 2:** a guest with root cannot reach anything outside `reach` in the escape
  suite, and a sandbox boots in under a second.
- **Phase 3:** 1,000 simulated nodes and 50,000 allocations, with the 99th-percentile
  placement under 50 ms. Pulling a node's plug moves its work.
- **Phase 4:** a placer that answers randomly, slowly, or not at all causes no overcommit
  and no outage.
- **Phase 5:** losing any one of three managers loses no acknowledged change.
