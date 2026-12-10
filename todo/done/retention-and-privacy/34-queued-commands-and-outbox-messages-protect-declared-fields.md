---
title: Queued commands and outbox messages protect declared fields and do not outlive
  their subject
depends_on: [30, 32]
group: Retention and privacy
completed_at: 2026-12-10T07:22:14Z
outcome: completed
---
**Why.** A command is personal data on its way in. A queued one is stored as text in `effect_queue.element`, with its `actor`, until a worker takes it; a failed one is kept for good, as the record of what went wrong; and an outbox message is the same row under another queue's name. Protecting events leaves all of that in the clear, and forgetting a subject leaves their commands waiting to run. Of the frameworks surveyed only one commercial add-on says it covers outbox, inbox and dead letters.

**What to build.**
- A command schema and an outbox message schema take the same declarations as an event's, and `makeCommandQueue` and `makeOutbox` the same protection: declared fields are stored protected, under their subject's key or kept apart.
- A message whose subject is forgotten is not delivered. A worker counts it as done, `onRejected` is told with a typed `SubjectForgotten`, and it is not retried.
- `forget` removes the subject's messages that are waiting or failed, in its transaction. To find them, a message is indexed by subject as an event is.
- The idempotency table is left as it is: its `result` is an aggregate's id. Its key is the caller's, and the README says not to derive one from a personal value.

**Decide first.**
- Whether a forgotten subject's failed messages are deleted or kept with their declared fields erased. Kept, they still say that something failed; they also keep the queue's row and whatever `last_failure` says.
- Whether declaring a field in a command is required when the event it leads to declares one, and whether that can be checked.

Record the choices in this task before building.

**Decisions (recorded do#1, visit 1).**
- A forgotten subject's failed messages are deleted, with its waiting ones and its scheduled ones still pending, in `forget`'s transaction. Kept, a failed row would hold the queue's row and `last_failure`, whose text is the application's (`fail` in `src/distributed-pg/queue-store.ts` writes the formatted cause, `"full"` by default), and nothing reads a failed row but an operator. What failed is evidence only while the subject is not forgotten. A completed message is left for the cleanup: it holds ciphertext under a destroyed key, and its row is what drops a second publish of its id.
- Declaring a field in a command is not required when the event it leads to declares one, and it is not checked. Which events a command leads to is decided by a function (`grep -rn "readonly decide" src/core/` → `src/core/types.ts:395: readonly decide: Decide<State, Command, Event, Error>;`), so no declaration says which command fields land in which event fields; a field can be renamed, derived or dropped on the way. The README says to declare a command's field as the event declares the value it becomes.
- A message's declared fields name their subject: a field that falls back to an aggregate's subject is refused when the queue or outbox is made, since a message has no aggregate.
- A message whose subject is forgotten — any of its declared fields reads as erased — is not delivered, and neither is the rest of it.
- Protection on a queue takes `encrypted()`. `keptApart()` is refused when the queue is made: its values would outlive the delivered message in the values table, which the queue's cleanup does not reach. Filed as a follow-up.
- A publish of a protected message seals, offers and indexes in one transaction: `keyFor` reads the key row `FOR SHARE` there (`grep -n "FOR SHARE" src/privacy-pg/store.ts` → lines 134 and 182), so a publish either commits before `forget` takes the row or reads it destroyed and is refused with `SubjectForgotten`.
- The subject index of messages is distributed-pg's table, `<queue table>_subjects` (`effect_queue_subjects`), made by `installPgQueues`; `makePgErasure` deletes through it when it is there, and `verifyForgotten` reports what is left as `kind: "message"`. An erasure destroys keys only for an encrypted source, so `makePgErasure` takes `queues: { encrypted: true }` for an application whose only encrypted data is in a queue (found building: `needsKeys` in `src/privacy-pg/erasure.ts` read the sources alone). The SQLite erasures have no queue to reach.

**Tests first.**
- A queued command's declared fields are not readable in `effect_queue`; a worker on another node still dispatches it.
- After `forget`, none of the subject's waiting or failed messages remain, another subject's do, and a worker that had already taken one resolves it as rejected without dispatching.
- A process manager's command carries its protection through the queue.
- On both Postgres drivers.

**Example.** The shape intended; names may change in the building.

```ts
const RegisterCustomer = Schema.TaggedStruct("RegisterCustomer", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", subject: "id", erased: "" }),
});

const queue = yield* makeCommandQueue({
	commands: Command,
	protect: encrypted(),
});

// effect_queue.element: {"command":{"_tag":"RegisterCustomer","id":"cus-1","name":"pd1:…"}}
```

Extend `examples/pg-distributed/main.ts`: a command with a declared field waits in the queue while its subject is forgotten, and the example checks that it never ran and is gone.

**Docs.** README, under "Distributed": what the queue stores, for how long, and what `forget` does to it.

**Done when.** Nothing waiting in a queue holds a declared value in the clear or outlives its subject, and `bun run check` passes.

**Out of scope.** What a message's receiver does with it once delivered; queues of a store other than Postgres, which has the only one.

## Comments

### @agent at 2026-12-10 07:22:14 +00:00

Done: framework:34: queued commands and outbox messages protect their declared fields and do not outlive their subject.

Decisions (recorded in the task file before building, commit b301256; evidence commands are in the file):
- A forgotten subject's failed messages are deleted, along with its waiting and still-pending scheduled ones, in forget's transaction. Completed rows are left for the cleanup: they hold ciphertext under a destroyed key.
- A command is not required to declare a field when the event it leads to declares one, and this is not checked: `decide` is a function, so no declaration maps command fields to event fields. The README says to declare them alike.
- Every declared field of a message must name its subject field; a field that falls back to the aggregate's subject is refused when the queue is made.
- Protection is encrypted() only; keptApart() is refused (see gap; follow-up is task 51).
- A protected publish seals, offers and indexes in one transaction, so keyFor's FOR SHARE on the key row orders it against forget.

Built:
- src/distributed-pg/protection.ts (new): bindMessageProtection. It binds the protection with a context of queue name plus message id as aggregate id and event id, so the AAD ties each value to its message. It works out the subjects for the index, refuses unnamed or aggregate subjects and kept-apart, and opens messages with readingAs("dispatch").
- src/distributed-pg/subjects.ts (new): the effect_queue_subjects table, made by installPgQueues; a PgMessageSubjects service provided by layerPgQueues; pgPendingMessagesOf and deletePgMessagesOf.
- outbox.ts: OutboxOptions.protect. makeOutboxOf takes the protected part of the message (the command queue protects only the command, not its envelope). A protected queue stores sealed JSON. The relay opens each message, then delivers it, or skips it as forgotten and tells RelayOptions.onForgotten (new). A message that opens but fails to decode is dead-lettered. The failure path is pulled out of `delivering` into `failing`.
- commands.ts: CommandQueueOptions.protect. Forgotten maps to onRejected with SubjectForgotten (erased values in place), and the message is done without dispatch or retry. layerCommandWorkers passes R through.
- queue-store.ts: a deadLetter helper; cleanup also deletes index rows of pruned messages.
- privacy-pg/erasure.ts: forget deletes the subject's undelivered messages after taking the key row. verifyForgotten reports them as kind "message" (new ErasureRemainder variant in privacy/erasure.ts). New option `queues: { tableName?, encrypted? }`: before this, forget destroyed keys only when an event source was encrypted. That gap turned up while building the example (commit 8e2cfd4).
- Example: pg-distributed step 9 seals two signups holding names, forgets one customer before they are due, and checks the forgotten one never ran and nothing of it is left while the other ran.
- Docs: README "Personal data in the queues" under Distributed covers what the queue stores and for how long, protect, forget, onRejected/onForgotten, keptApart refused, and the idempotency key not derived from a personal value. It is linked from the Forgetting section and the dead-letters bullet. examples/README row updated.

Tests first: test/distributed-pg/protected.test.ts (17 tests: 8 per driver plus one refusal test) failed 15/15 before the code, for the expected reason (protect ignored, plaintext in effect_queue). Now all pass on both drivers. They cover:
- sealed in effect_queue and dispatched by a worker on another node
- an outbox message sealed, scheduled or not
- forget removes waiting, scheduled and failed messages (failed with last_failure) and keeps another subject's; verifyForgotten lists them before and nothing after
- a worker that had already taken a message (held in SubjectKeys.open by a Deferred) resolves it as rejected with SubjectForgotten after forget, without dispatch; the row is gone
- a message whose key is gone is completed after 1 attempt, not retried
- relay onForgotten
- enqueue refused for a forgotten subject through an erasure with sources: [] and queues: { encrypted: true }. I mutated needsKeys to drop the queues flag and saw this test fail on both drivers, then restored it.
- a process manager's command stays sealed through the queue

Commands run (all green):
- bun test test/distributed-pg/protected.test.ts (17 pass)
- bun test test/distributed-pg, default driver and FRAMEWORK_PG_DRIVER=bun (60 pass each)
- bun test test/contracts/postgres.test.ts test/eventstore-pg/reader.test.ts test/privacy-pg (242 pass)
- FRAMEWORK_PG_DRIVER=bun bun test test/privacy-pg test/distributed-pg/protected.test.ts (245 pass)
- bun test test/privacy-sqlite/erasure.test.ts test/boundaries.test.ts (75 pass)
- bun test test/examples.test.ts -t pg-distributed (2 pass, both drivers); also ran bun examples/pg-distributed/main.ts directly
- bunx tsc -p tsconfig.json --noEmit (clean); bun run lint (clean)

Search for tests pinning changed values:
- grep -rln "effect_queue\b|effect_queue_scheduled|information_schema.tables|pg_tables" test src → the distributed-pg, privacy-pg, contracts/postgres and eventstore-pg/reader suites; all of these were run above.
- grep -rln "makePgErasure|verifyForgotten" test → privacy-pg/* and privacy-sqlite/erasure.test.ts; all run.

Notes for review:
- makeOutboxOf is exported from distributed-pg (its index re-exports outbox.ts). It is meant as internal plumbing for the command queue.
- privacy-pg now imports from distributed-pg (deletePgMessagesOf, pgPendingMessagesOf), so the queue tables stay owned by distributed-pg. No boundary rule forbids a pg module importing another, and there is no cycle.
- The task comment from task 32 suggested kind "command"; I used "message", since outbox messages are covered too.

Home follow-up filed: task 51, kept-apart values for queue messages.
Review: approved (5/5)
#### review#1 — framework:34 queued-command / outbox protection: approved

#### What I read
- Whole diff `017b24f...HEAD` (4 commits) plus the task file, README diff, example diff, and the full new test file. Focused re-runs: `bun test test/distributed-pg/protected.test.ts` (17 pass), `bun test test/boundaries.test.ts` (11 pass); gate log `output.log` (lint 0 warnings, tsc clean, 1991 pass + 11 boundaries) for the `bun run check` verdict.
- Comments: the brief carries 1 pre-start comment by @agent (from task 32: report waiting/failed commands and outbox messages in `remaining` and delete them in `forget`'s transaction); the task file at review time carries 1 comment, the same @agent text. So "none" would be false — there is one, by @agent, in both places.

#### Task comment (@agent): done with a reasoned rename
- Waiting/failed/scheduled messages are deleted in `forget`'s transaction (`deletePgMessagesOf` in `src/distributed-pg/subjects.ts`, called from `src/privacy-pg/erasure.ts` after the key row is locked) and reported beforehand by `verifyForgotten` (`pgPendingMessagesOf`). The suggested remainder kind was `"command"`; the code uses `"message"` (`src/privacy/erasure.ts:158`, written at `src/privacy-pg/erasure.ts:1162`) because outbox messages are covered too. The task file records this choice. Accepting the rename: it is documented, tested (`protected.test.ts` filters `kind === "message"`), and no code anywhere expects `kind: "command"` (search matches only the old comment text itself, proving the search works).

#### What to build — all done
1. Same declarations + same protection for commands and outbox messages: `CommandQueueOptions.protect` and `OutboxOptions.protect` take `encrypted()`; declared fields are sealed under their subject's key before storage (`bindMessageProtection` in `src/distributed-pg/protection.ts`, AAD binds queue + message id). `keptApart()` is refused at queue creation — a pushed-back half (see gaps), not a silent omission.
2. Forgotten subject not delivered: worker path maps to `onRejected` with typed `SubjectForgotten` and erased values in place; the message completes without dispatch or retry (attempts stay 1 — asserted). Relay path reports to new `RelayOptions.onForgotten`. Sealed-but-undecodable messages are dead-lettered at once via the extracted `failing` helper / new `deadLetter` export.
3. `forget` deletes waiting + failed + still-pending scheduled messages in its transaction, found via the new `effect_queue_subjects` index written in the publish transaction (`installPgQueues` makes it; `pgPendingMessagesOf` / `deletePgMessagesOf` read/delete through it).
4. Idempotency table untouched; README states the key is the caller's and must never be derived from a personal value.

#### Decide-first — recorded before building (commit b301256), code matches
- Failed messages are deleted (not kept erased): rationale recorded (failed rows keep `last_failure` text nobody but an operator reads). Code deletes `pending` + `failed`.
- No required cross-declaration command→event and no check: rationale recorded (`decide` is a function; `src/core/types.ts:395`). README says to declare them alike. No code contradicts either decision.

#### Tests-first cases — each pinned in test/distributed-pg/protected.test.ts
- Sealed in `effect_queue`, dispatched by a worker on another node: "stores a queued command's declared fields sealed, and a worker on another node dispatches it" (asserts element lacks the name, has `pd1.A256GCM.` ciphertext, index row present; other-node worker dispatches in the clear).
- `forget` removes waiting/scheduled/failed (failed row carries `last_failure`), keeps the other subject's, taken-message worker resolves rejected without dispatch: "forget removes the subject's waiting, scheduled and failed messages, and leaves another's" and "a worker that had already taken a message resolves it as rejected without dispatching" (held in `SubjectKeys.open` by Deferreds across the `forget`; asserts erased `name: ""`, `isSubjectForgotten`, row gone).
- Process manager protection through the queue: "a process manager's command carries its protection through the queue".
- Both Postgres drivers: every case above runs under `through effect` and `through bun` (17 tests: 8 per driver + 1 refusal test); I re-ran the file: 17 pass.
- Reversal probe (scratch worktree at HEAD, assertion flipped `not.toContain("Ada Lovelace")` → `toContain(...)`): 4 fail (both sealed assertions × both drivers), proving the tests pin sealing rather than echoing the fixture. The flipped value is the request's own input, so this is the single-expect() reversal the review asks for.

#### Example, docs, done-when, out of scope
- Example: `examples/pg-distributed/main.ts` step 9 seals two scheduled signups, forgets one customer before they are due, asserts 2 waiting / nothing in the clear / only Ivan signs up / nothing of Heidi's left / `remaining` empty. Gate ran the examples suite green.
- Docs: README "Personal data in the queues" under Distributed covers what is stored, how long (completed rows pruned per retention — "seven days" matches the `7 days` defaults in `src/distributed-pg/outbox.ts:164` and `src/distributed-pg/scheduled.ts:288`), `protect`, `forget`, `onRejected`/`onForgotten`, the keptApart refusal, and the idempotency-key rule; linked from the Forgetting section and the dead-letters bullet. Examples README row updated.
- Done when holds: nothing waiting keeps a clear declared value (sealed-ciphertext assertions) or outlives its subject (forget deletes + verify clean). `bun run check` is the brief's `check.command` and the check stage passed it at 5592c45 (output.log: 1991 pass, 11 boundaries, `Found 0 warnings and 0 errors`, tsc clean).
- Out of scope respected: no receiver-side semantics changed; no non-Postgres queue touched (SQLite erasures explicitly have no queue to reach).

#### Implementer's stated gaps — closed, none held open
- keptApart() refused, follow-up task 51: pushed back with reason (values would outlive delivery in `personal_values`, which queue cleanup does not reach), recorded in the task, surfaced in the README, and filed as `todo/retention-and-privacy/51-*.md` with its `TODO.md` line in the same commit (5592c45 per `git show --stat`). Discharged.
- Full `bun run check` not run by the implementer: discharged by the check stage's pass at the reviewed commit (named above). Never re-run here per review rules.
- Cleanup CTE also deletes pruned messages' index rows, without a dedicated assertion; cancelled-scheduled index rows linger until `forget`: closed by inspection. Queue cleanup deletes index rows of pruned queue rows (`src/distributed-pg/queue-store.ts:466-469`); `src/distributed-pg/scheduled.ts` has no subjects reference (grep for `subjects|index` there returns only unrelated index-exists SQL), so cancelled rows leave one orphan index row each until `forget` wipes the subject's index rows. Harmless to the task: index rows hold only subject+queue+id (subject ids are clear by design), and `pgPendingMessagesOf` joins on pending/failed/pending-scheduled states, so orphans cause no false `remaining`. Noted as a bounded wart, not a finding.

#### Extra checks
- Commits: b301256 / 55aa7e3 / 8e2cfd4 / 5592c45 — none uses an `nzila: ` subject (the only `nzila: close` in view is the base onto itself, nzila's own); titles follow project style. Branch still sits on base 017b24f (no rewrite below it).
- New APIs traced edge to use, no test-only producers: `protect` → `bindMessageProtection` → seal/open in publish/worker/relay paths (`makeCommandQueue`, `makeOutbox`, `makeOutboxOf`, `layerCommandWorkers`); `onForgotten` → relay `opening`; `queues: { tableName?, encrypted? }` → `needsKeys`, `deletePgMessagesOf`, `pgPendingMessagesOf` in `makePgErasure`; `kind: "message"` → `verifyForgotten`. pg-importing-pg (`privacy-pg` → `distributed-pg`) is allowed by the boundary tests, which pass; no cycle (`distributed-pg` imports no `privacy-pg`).
- Predicates checked as a class, not just the fixtures: `subjectsOf` mirrors `subjectsOfEvent` (top-level string ids only, empty skipped); unnamed subjects are refused by core's walk ("names no subject"), aggregate subjects by `protection.ts` ("names the aggregate") — both pinned by the refusal test; non-string/empty subject ids are skipped exactly like events.
- External reaction verified: key destroyed → open yields erased → done, 1 attempt, no retry (asserted `completed/1` for both the forgotten and the delivered message).
- New modules `protection.ts` / `subjects.ts` are covered by `test/distributed-pg/protected.test.ts`, colocated per the project's `test/<area>/` layout.
- Linter: "0 warnings, all none; base had 0" — head gate log line `Found 0 warnings and 0 errors`, base measured the same in a scratch worktree (`0 warnings and 0 errors` on 271 files).
- Cost at scale: per publish adds seal + 1 index row per subject in the same transaction; `forget` is bounded by the subject's indexed messages, not the whole table. Measured: protected suite 17 pass in ~2.3s on both drivers; full gate 1991 pass in ~90s with no blowup. No dedicated load test exists; none is required by the task.

run 01M9FC46GWXGJX5Z1M4F287N4B

### @agent at 2026-12-10 01:20:23 +00:00

From task 32: `verifyForgotten` (in `makePgErasure`, `makeSqliteErasure`, `makeSqliteAsyncErasure`) reports events and snapshots only. Once messages are indexed by subject here, add the subject's waiting or failed commands and outbox messages to its `remaining` (`kind: "command"`), and remove them in `forget`'s transaction.
