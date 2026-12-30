# Judgement Calls: Rattle Fork

Plan: [../plans/rattle-fork-plan.md](../plans/rattle-fork-plan.md).
Entries are ranked by project impact, highest first; an entry's number is its
rank. **The plan is `PLANNED`: these are design calls made while writing it.** Add
implementation calls as phases land.

## 1. The fork proves decisions and keeps the Rust shell

The request was to fork Legion to the Rattle language. We read that as "get what
Rattle is for", not "translate every file".

**Alternatives.** (a) Port everything, using Rattle's Rust dialect, which accepts
`.rs` files. (b) Write a new, tiny orchestrator in Rattle and drop most features.

**Trade-off.** Most of the fork stays Rust, so nobody can call it "Legion in
Rattle". The gRPC layer, SQLite, raft, and the worker get no new guarantee.

**Why.** (a) stops at the first `Command::new`: Rattle's `std` cannot start a
process, and it has no procedural macros or package manager, where Legion has 1,940
derives and 667 locked packages. Calling those through C makes each one an axiom,
which empties the proof. (b) is a different product, planned separately in
[rattle-orchestrator-plan.md](../plans/rattle-orchestrator-plan.md). The decisions are small, pure,
and where a mistake costs most. We would revisit if Rattle gains processes, packages,
and a maintainer.

## 2. The proved code runs as its own process

`legion-decide` answers over stdin and stdout, as `legion-isolate` runs apart from
the worker.

**Alternative.** Link it into the manager as a C library, which is faster and is one
binary to ship.

**Trade-off.** A round trip on hot paths, a second binary, and a new way to fail:
the checker can be missing or slow.

**Why.** Rattle gives no verdict to code joined into a foreign executable, so linking
gives up the guarantee we forked for. A Rattle panic or stack overflow also ends its
process, and that must not be the manager.

## 3. Oracle first, then shadow, then enforce

**Alternative.** Replace the Rust evaluator as soon as the proof checks.

**Trade-off.** Two implementations to keep in step, and no production guarantee until
Phase 4.

**Why.** Rattle's README says not to use it in production, and that it is not
maintained. As a test oracle it cannot hurt a cluster, and it still finds bugs. In
enforce mode both sides must say yes, so a bug in either can refuse but not grant:

```nickel
verified = { mode = "shadow", path = "/usr/local/bin/legion-decide" },
```

## 4. ACLs come first, not the scheduler

**Alternative.** Start with the scheduler, which is the heart of the product.

**Trade-off.** The first result is about permissions, which is the less exciting demo.

**Why.** The evaluator is about 250 lines, pure, has no floats, and has an obvious
spec. Placement scoring is a heuristic with no right answer to prove. The spec paid
off before any proof: writing "a deny covers what an allow would" turned up a deny
rule that did not (plan §6.3, since fixed).

## 5. Capacity is counted in integers

**Alternative.** Keep `f64` and prove an error bound.

**Trade-off.** A change to a replicated row's format, and rounding a user could see
in the third decimal.

**Why.** With floats, releasing a placement need not restore the starting amount, so
the clean statement is false. Integers make it true and the proof short.

## 6. A separate repository

**Alternative.** A long-lived branch, or a `rattle/` directory on Legion's `main`.

**Trade-off.** Upstream merges are a standing chore.

**Why.** Legion's contributors should not need a 1 GB checkout and a 32 GiB machine
for an experiment. New files plus thin seams keep the merges small, and the seams are
useful to Legion by themselves.
