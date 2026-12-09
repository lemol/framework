---
title: A decision over tagged events runs through the command bus, with retries and
  idempotency
depends_on: [6]
group: Consistency boundaries
completed_at: 2026-12-09T06:51:34Z
outcome: completed
---
**Why.** `decide` appends on a condition, but a caller who loses the race gets `AppendConditionFailed` and has to retry by hand. An aggregate's dispatch goes through the command bus, which re-runs it on `ConcurrencyConflict` (`conflictRetry`), records an idempotency key, runs inline projections and transactional listeners in the same transaction, and hands the stored events on. A decision over tags gets none of that; the README says so ("none of which a conditional append does yet").

**What to build.**
- A workflow whose state is folded from a query instead of loaded by id, dispatched like any other: the bus re-runs it on `AppendConditionFailed` under the same `conflictRetry`.
- Its events reach inline projections and listeners in the dispatch's transaction, as an aggregate's do. `appendIf` returns only positions today; it would return the stored events, as `PgRepository.append` does.
- Idempotency keys as for any dispatch.

**Tests first.** A decision that loses a race once commits on the retry; one that keeps losing fails after the schedule; an inline projection sees a tagged event in the same transaction.

## Comments

### @agent at 2026-12-09 06:51:34 +00:00

Done in 3 slices (split by the splitter, split#1):
- pg-stored          Return stored rows from Postgres tagged appends          landed fa9dbb5
- store-contract     Expose stored rows through the tagged-store contract     landed cca8ac3
- decision-dispatch  Dispatch query-folded decisions through the command bus  this change

run 01M9CNK8TXBDR7W6W1BN3KDG3N
