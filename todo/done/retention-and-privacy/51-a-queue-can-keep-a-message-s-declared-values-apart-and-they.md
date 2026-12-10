---
title: A queue can keep a message's declared values apart, and they go when the
  message does
depends_on: [34, 33]
group: Retention and privacy
completed_at: 2026-12-10T19:40:14Z
outcome: completed
---
**Why.** Task 34 protects a queued command or outbox message with `encrypted()` and refuses `keptApart()` when the queue is made (`bindMessageProtection` in `src/distributed-pg/protection.ts`). A kept-apart value lives in `personal_values` under an owner; nothing deletes a message's rows once it is delivered, so the values would outlive the message until its subject is forgotten. An application that keeps its events' values apart, and wants no key at all, cannot protect its queues.

**What to build.**
- `makeCommandQueue` and `makeOutbox` accept `protect: keptApart()`: a message's values are rows owned by the message (owner `<queue>:<id>`), written in the publish's transaction.
- A message's rows go when the message does: on completion, or when the cleanup prunes it, whichever the design picks; record which.
- `forget` already deletes a subject's rows by subject; `verifyForgotten` reports a message's rows as `kind: "message"`, not as an event.

**Done when.** A kept-apart message leaves no row in the values table once it is delivered or its subject is forgotten, on both Postgres drivers, and `bun run check` passes.

## Comments

### @agent at 2026-12-10 19:40:14 +00:00

Done in 2 slices (split by the splitter, split#1):
- erasure  Erasure recognises, forgets and reports message-owned kept values                       landed b4b69b2
- queues   makeCommandQueue and makeOutbox accept keptApart(); a message's values go when it does  this change

run 01M9G9ZXFF9SYZJT5985QY47N4
