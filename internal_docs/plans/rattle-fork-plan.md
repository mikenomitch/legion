# Rattle Fork Plan

> **Judgement calls:** [../calls/rattle-fork-plan_calls.md](../calls/rattle-fork-plan_calls.md)

**Status: PLANNED.** No code, and no toolchain built yet. "Rattle" here is
[`anthropics/rattle`](https://github.com/anthropics/rattle), the Rust-like
verified language, read at commit `3237c14` (2026-12-17). Legion was measured at
`8e17d48`. The Rattle snippets below are sketches that no compiler has checked.

**In one paragraph:** do not translate Legion into Rattle. The language cannot
express most of it yet, and its authors say not to use it in production. Fork
Legion, keep the Rust shell, and move the *decisions* (who may do this, does this
fit, may this plan commit) into a small Rattle program, `legion-decide`, that is
proved down to its executable. Start with the ACL evaluator, use the program
first as a test oracle, and only later let it sit beside a live manager.

## 1. Problem statement

Three of Legion's promises are held up by tests and careful comments alone:

- **ACLs:** default deny, and a matching deny always wins
  (`crates/common/src/structs/acl.rs:699`).
- **Capacity:** no node is given more than it has
  (`crates/common/src/resources.rs:1301`, rechecked at plan apply).
- **Plan apply:** a rejected plan places and evicts nothing
  (`crates/manager/src/storage/store.rs:6392`).

Each is a claim about *every* input, and tests sample. Rattle can state such a
claim as a contract and check a proof of it. That is the reason to fork. "The
same thing in another language" is not: a Rattle build without proofs is weaker
than Rust, because then even safe code can corrupt memory.

## 2. Prior art

- **AWS Cedar** keeps a Lean model of its authorization engine and tests the
  production Rust against it with random inputs. We take that shape for Phase 1.
- **seL4 and CompCert** prove the whole artifact. That worked because the
  artifact was small and its spec stable. Legion is neither.
- **Rattle's own examples** give the cost. AnTT (spec and proof) lines per line
  of Rattle: zlib 2.6, the ray tracer 2.7, the expression compiler 8.7, and the
  compiler and library together 2.4.
- **Nomad and Kubernetes** ship no machine-checked proofs of their schedulers or
  ACLs. They rely on tests, as Legion does.

## 3. Jobs to be done, by persona

**Security / platform admin**
- When I write a policy, I want to know that a deny really does win every time,
  so I can sign off on it without testing every combination.
- When someone changes the permission code, I want the build to fail if a rule
  now lets more people in, so a refactor cannot quietly open a door.

**Cluster operator**
- When a node is nearly full, I want certainty that nothing extra gets put on
  it, so I am not debugging out-of-memory kills at 3am.
- When I try this out, I want it to watch and report before it can refuse
  anything, so a bug in it cannot take my cluster down.

**Contributor (human or agent)**
- When I change a decision, I want the rule written down in one short place, so
  I can tell whether I broke it or meant to change it.

*Not in scope:* the job author. Nothing in a jobspec changes.

**Scenario.** An admin denies `exec` in `prod` for everyone. A contributor later
adds a new selector to rules. The proof that "adding a deny never grants
anything" stops checking, and the build names the open goal.

## 4. Goals and non-goals

**Goals**
- A fork that keeps building and passing Legion's own tests at every phase.
- Contracts, short enough to review, for ACLs, capacity, and plan apply.
- One executable with an end-to-end verdict and no foreign code.
- Upstream merges stay cheap: new files only, plus small seams.

**Non-goals**
- Porting the manager, worker, datapath, CLI, or task runtimes (§5).
- Any claim about liveness, timing, or side channels. Rattle makes none.
- macOS or arm64 support for the verified part. Rattle is x86-64 Linux only.
- Production use while Rattle's README rules it out.

## 5. Background: why not a full port

Legion has about 394,000 lines of Rust outside its test modules, on 667 locked
packages. What stands in the way, with occurrences in that non-test code:

| Legion depends on | How much | In Rattle today |
| --- | --- | --- |
| Third-party crates (tokio, tonic, openraft, rusqlite, rustls, wasmtime, Nickel) | 667 locked packages | No package manager or registry. Each is ported, or called as foreign code. |
| Starting processes | 329 `Command::new` | `std` cannot start a process |
| Procedural macros | 1,940 derives (627 serde), 612 `#[instrument]`, all of tonic, prost, and clap | None, and no build scripts |
| An async runtime | 1,370 `async fn` | `async` exists; there is no tokio, so we would write the runtime |
| SQLite | about 1,150 SQL call sites | Foreign code only |
| Memory mapping, most `ioctl`s, `bpf` | sandboxes, TAP, the eBPF datapath | Not in `os::linux` |
| Catching a panic in a plugin | 8 `catch_unwind` sites | No unwinding: a panic kills the process |
| macOS workers | documented and supported | x86-64 Linux only |

Foreign calls get around several rows, but each foreign contract is an axiom, and
one false axiom voids the whole verdict. A port that reaches SQLite, TLS, and
raft through C would prove very little.

At the ratios in §2, proving all of it would take roughly 0.9 to 3.4 million
lines of AnTT. Memory safety alone needs far fewer handwritten proofs, but Rust
already gives Legion most of that: there are 229 `unsafe` sites.

**What fits well** is code that is pure, small, and load-bearing:

| Candidate | Where | Fit |
| --- | --- | --- |
| ACL evaluation and globs | `structs/acl.rs:545-800`, about 250 lines | Best. Pure, no floats, a security boundary, stable meaning. |
| Capacity arithmetic | `resources.rs:1294-1650` | Good once amounts are integers. They are `f64` today. |
| Plan-apply rules | `store.rs:6392` | Valuable, but the rules are interleaved with SQL. Extract them first. |
| Constraints | `constraints.rs` | Poor. Needs `regex` and `semver`. |
| Placement scoring | `scheduler.rs` | Poor. A heuristic has no "correct" answer. Prove its output fits, not that it is best. |
| Raft | `openraft` | No. Not our code. |

## 6. Proposed design

### 6.1 Shape

```
        Rust, unchanged                          Rattle, proved
┌────────────────────────────────┐        ┌──────────────────────────┐
│ manager: gRPC, SQLite, raft    │ stdin  │ legion-decide            │
│   ACL check ───────────────────┼───────▶│   decode → decide →      │
│   capacity check ──────────────┼◀───────┤   encode                 │
│   plan apply                   │ stdout │ no FFI, no files, no net │
└────────────────────────────────┘        └──────────────────────────┘
```

A separate process, not a linked library, for two reasons. Rattle gives no
verdict to a crate joined into a foreign executable, so linking would give up the
end-to-end proof. And a Rattle panic or stack overflow kills its process, which
must not be the manager. `legion-isolate` already sets this precedent.

### 6.2 Layout

Everything new sits in one directory, so merges from upstream stay clean:

```
rattle/
  MODULE.bazel        pins anthropics/rattle at 3237c14
  acl/                src/lib.rt   specs/Lib.antt   proofs/
  capacity/           (Phase 2)
  wire/               decodes a request, encodes a reply
  decide/             src/main.rt: the program that gets the verdict
crates/decide/        legion-decide-client: Rust encoder, child process, oracle
```

### 6.3 The ACL contract

```rattle
#[total]
pub fn evaluate(rules: &[Rule], ask: &Ask) -> bool
    ensures { result ≡ specs.allowed rules.now ask.now }
```

```antt
-- Some allow rule grants it, and no deny rule vetoes it.
abbrev pub allowed : List Rule → Ask → Bool
allowed rules ask = any (grants ask) rules && not (any (vetoes ask) rules)
```

A spec can be wrong too, so these are proved *about* it:

1. No rules means no access.
2. A deny that matches wins, wherever it is in the list.
3. Adding a deny never grants anything.
4. The order of the rules does not matter.
5. `*` never reaches a reserved name (`legion-*`, `legion/`) on an allow.
6. A deny covers at least what an allow with the same selectors would grant.

**Property 6 is false in Legion today**, and trying to state it is how we noticed.
`rule_matches` applies the `host` check to deny rules too, so a deny on `exec` or
`job` that leaves out `host = true` does not apply to host-level targets
(`acl.rs:672`):

```nickel
{ resources = ["exec"], actions = ["write"], namespaces = ["*"], host = true },
{ resources = ["exec"], actions = ["write"], namespaces = ["prod"], effect = "deny" },
```

With both rules, exec into a sandboxed `prod` task is refused and exec into a
host-level one is allowed. A throwaway test against `evaluate` confirmed both
halves on 2026-12-29. `docs/auth-and-acls.md` says an explicit deny always wins, and
the namespace selector already makes denies reach further than allows for this
reason. It is filed in [TODO.md](../TODO.md) as a Legion fix, because it should not
wait for a fork.

### 6.4 The capacity contract

For any sequence of accepted placements and releases, on every node and for every
resource, the sum in use is at most the capacity. Releasing what was placed gives
back exactly the starting state.

The second half is false in floating point, as the comment on `NodeUsage`
says: the two ways of summing can differ by a rounding step. So the fork counts in
integer thousandths, rounding requests up and capacity down. "Unknown capacity",
which is `INFINITY` today, becomes its own case.

### 6.5 The program's contract

`main` promises that each reply it writes is the spec's answer to the request it
read, and that it never panics. Rattle's `cat` example has an IO contract of the
same shape. It cannot promise to *answer*: Rattle allows a stack or heap abort at
any time, and code that does IO cannot be proved to finish. The Rust client
therefore needs a deadline.

### 6.6 What an operator sees (Phase 3 on)

```nickel
# manager.ncl
verified = {
  mode = "shadow",   # "off" (default) | "shadow" | "enforce"
  path = "/usr/local/bin/legion-decide",
},
```

```console
$ legion verified status
MODE    CHECK     ASKED    DISAGREED  UNANSWERED
shadow  acl       184,220  0          0
shadow  capacity  9,114    0          2
```

- **shadow:** the Rust answer stands. A disagreement is counted and logged with
  the rule indexes and scope, never a token.
- **enforce:** an action needs a yes from both. No answer within the deadline
  counts as no, so a dead checker stops writes instead of opening the cluster.

### 6.7 What stays trusted

The proof ends at Rattle's models. Still trusted: the AnTT checker, Rattle's front
end (its docs list known miscompilations), its x86 and Linux model, our specs, and
the Rust encoder. Rattle's own page says to expect more bugs. The public doc must
say "checked against a written spec", never "proven secure".

## 7. Config, proto, and persistence changes

- **Phases 0 to 2:** none that a user can see. Amounts become integers inside
  `ResourceValue`; the jobspec still takes decimals. The cached node-usage rows are
  serialized with `f64` amounts, so their format changes.
- **Phase 3:** the `verified` manager block, `GetVerifiedStatus` (`operator:read`,
  with an entry in `acl_endpoints.rs`), `legion verified status`, its catalog entry
  and MCP tool, and two metrics.

## 8. Implementation phases

**Phase 0: can we use it at all?** Build the toolchain, archive the binary, and
prove one real function: `glob_match`, against a short definition of what `*`
means.
- Needs an x86-64 Linux machine with AVX2, 32 GiB of memory, and 12 cores or so.
  Upstream puts the bootstrap at four to six hours there. The session that wrote
  this plan had 4 cores and 15 GiB, so it could not run it.
- **Stop here if** `glob_match` needs more than about 500 lines of proof, or if a
  one-line edit takes more than 5 minutes to recheck.
- *Worth having alone:* a real cost figure, and a proved matcher spec.

**Phase 1: the ACL oracle.** `rattle/acl`, `wire`, and `decide`, with the six
theorems. A Rust test generates random rule sets and scopes and compares the two
evaluators.
- *Worth having alone:* a reviewed ACL spec, and an oracle that can find bugs in
  upstream Legion even if the fork ends here.

**Phase 2: capacity and plan apply.** First, in plain Rust and offered upstream:
integer amounts, and a pure `decide_plan(view, plan)` split out of
`apply_plan_walk_on`, leaving SQL to load and store. Then the Rattle twin and the
no-overcommit proof.
- *Worth having alone:* the split makes plan rules testable without a database.
- It touches the scheduler, so it needs before/after `scheduler_bench` numbers.

**Phase 3: shadow mode.** Run `legion-decide` beside a live manager, with the
surface in §6.6. Measure what the round trip adds to an RPC and to a plan apply.
- *Worth having alone:* evidence from real traffic.

**Phase 4: enforce mode.** Only once shadow mode has run for a month without an
unexplained disagreement, and only if Rattle no longer rules out production use,
or the operator opts in knowing that it does.

**Not planned: a native Rattle manager.** Reconsider if Rattle becomes maintained,
can start processes, and has a package story, *and* Phases 1 and 2 came in near
3 lines of proof per line of code.

## 9. Testing plan

- **Differential (Phases 1 and 2):** at least a million generated cases per run,
  weighted toward `*`, reserved prefixes, empty lists, and missing attributes. The
  existing cases in `acl.rs` replay through both evaluators.
- **Planted bugs:** drop the deny check, swap a prefix, let one placement through.
  Each must fail to prove.
- **Wire:** a round trip for every message. Truncated and oversized input gets an
  error reply, never a guess.
- **Failure (Phases 3 and 4):** kill, hang, and garble `legion-decide`. Shadow mode
  must not change an answer, and enforce mode must refuse.
- **CI:** the Rust suite stays as it is. Proofs run in their own job on a large
  runner, from the archived toolchain. That job must not share its cache with
  pull requests from strangers, because Rattle does not defend against forged caches.

## 10. Rollout

- **Repository:** a new repo, `legion-rattle`, with Legion as its `upstream` remote.
  Merge upstream weekly. Send pure Rust seams back to Legion.
- **Toolchain:** pin the commit and keep our own copy of the source and the built
  compiler. Upstream says it is not maintained and takes no contributions, so any
  fix is ours to carry.
- **Licences:** Legion is MIT or Apache-2.0 and Rattle is Apache-2.0. Ship Rattle's
  `NOTICE` with the binary, since its library is linked in.
- **Default:** `off`. Nothing changes for a cluster that does not set `verified`.

## 11. Open questions

1. **Can Legion wait on a round trip for every ACL check?** Lean: batch the checks
   of one RPC, and measure in Phase 3. Shadow mode can answer late.
2. **Who reviews the specs?** A proof is only as good as its statement. Lean:
   `specs/` changes need a named reviewer, and proof changes do not.
3. **Do integer amounts go upstream first?** Lean: yes.

## 12. Acceptance criteria

- **Phase 0:** `bazel build //acl:glob` exits 0 from the archived toolchain on a
  clean machine, and the proof size and recheck time are written into this plan.
- **Phase 1:** `legion-decide` has a verdict with no axioms. A million random cases
  agree, or each disagreement is filed as a Legion bug or a spec fix. Every planted
  bug fails the build.
- **Phase 2:** no-overcommit is proved for any sequence, and `scheduler_bench` is
  within 5% of the base branch.
- **Phase 3:** with `legion-decide` killed in a loop, the integration suite still
  passes in shadow mode.
- **Phase 4:** with it killed in enforce mode, no gated write succeeds.
