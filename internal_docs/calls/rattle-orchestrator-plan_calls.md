# Judgement Calls: Cohort, a From-Scratch Rattle Orchestrator

Plan: [../plans/rattle-orchestrator-plan.md](../plans/rattle-orchestrator-plan.md).
Entries are ranked by project impact, highest first; an entry's number is its
rank. **The plan is `PLANNED`: these are design calls made while writing it.** Add
implementation calls as phases land.

## 1. "Same value prop" means the same promises, not the same features

Cohort keeps easy, fast, extensible, and built for agents. It drops isolates, the
service mesh, eBPF, OIDC, Macs, and more.

**Alternative.** Plan for parity, feature by feature.

**Trade-off.** Nobody can move a Legion cluster to Cohort, and side by side the feature
list looks thin.

**Why.** Parity is about 394,000 lines, and the reason to start over is a core small
enough to prove. **Simplicity won**, and it is also what users see first.

## 2. systemd runs everything

Every workload is a transient unit, started over D-Bus.

**Alternatives.** (a) Call `fork` and `exec` through C. (b) Ship a small unverified
helper that spawns. (c) Drive the Docker API, which covers containers only.

**Trade-off.** No systemd, no Cohort. That excludes Alpine and most containers, and it
puts systemd in the trusted base.

**Why.** Rattle's `std` cannot start a process. (a) turns the binary's verdict into one
that rests on axioms. (b) is a second program to secure, and it would grow into a worse
systemd. Units also outlive a Cohort crash, which we would otherwise have to build.
systemd is adding a JSON interface (Varlink) that would suit us better, but the parts we
need are still landing, so we start with D-Bus.

## 3. The core checks, and everything else proposes

Placement, scaling, and runtime plugins return suggestions that `step` may refuse.

**Alternative.** Trusted in-process plugins, as in Legion, which are faster and can do
more.

**Trade-off.** Each call crosses a socket, and a plugin can do only what the core knows
how to check.

**Why.** It lets a cluster accept code nobody has reviewed, which is the new thing Cohort
offers. It also keeps heuristics out of the proofs, so tuning the scheduler never breaks
one. **Extensibility won, at a cost in speed.**

## 4. Prove safety, and test progress

**Alternative.** Prove that jobs eventually run, as Anvil does for controllers.

**Trade-off.** A Cohort that does nothing at all would satisfy every theorem. The
simulator has to catch that.

**Why.** Rattle cannot state liveness yet. The safety properties are also the ones that
matter when the code around the core is untrusted.

## 5. Agent sandboxes come before the fleet

**Alternative.** Multi-node first, since an orchestrator that runs on one machine is
barely one.

**Trade-off.** The scheduler, the heart of the category, waits until Phase 3.

**Why.** "The only way out is a proved gate" is the claim no one else makes, and it is
useful on one machine. It also tests interest before the larger spend.

```toml
reach = ["api.github.com:443", "*.pypi.org:443"]
```

## 6. WireGuard instead of TLS between nodes

**Alternative.** Write TLS 1.3 in Rattle.

**Trade-off.** No HTTPS API, a kernel feature to depend on, and remote access through
SSH.

**Why.** Rattle makes no constant-time claims, so a TLS stack in it could be proved
correct and still leak keys. The kernel is trusted already. HTTPS for users' own services
belongs to the ingress job.

## 7. A log and a snapshot instead of SQLite

**Alternative.** SQLite through C, which gives SQL queries and years of testing.

**Trade-off.** No ad hoc queries, and we own crash recovery.

**Why.** SQLite would be foreign code, and its contract an axiom beneath every durability
claim. State is small enough to hold in memory, as Legion already does.

## 8. TOML and JSON, not Nickel or a new language

**Alternative.** Port Nickel, or design a small typed language.

**Trade-off.** No functions or imports in specs, which is a real step back from Legion.

**Why.** A language is a project of its own. Anything that emits JSON still works:

```console
$ nickel export web.ncl | cohort run -
```

## 9. Raft comes last

**Alternative.** Design for three managers from the start.

**Trade-off.** Until Phase 5, losing the manager's disk means restoring from a backup.

**Why.** Published Raft proofs run to about 50,000 lines. Workloads keep running without
a manager, so one is enough to be useful. `step` is already a replicated state machine in
shape, which keeps the door open.
