---
title: The access record is sealed by the tamper-evident log
depends_on: [43]
---
**Why.** framework:43 records every read of a subject's protected data in `subject_access`, append-only by trigger. A trigger stops a mistake, not someone who can drop it: whoever holds the table owner's role can rewrite who read what and leave no sign. The record is evidence for an accounting of disclosures (HIPAA 164.528) and a review of emergency access (164.312(a)(2)(ii)), and evidence that can be changed unseen is weak evidence. framework:43 chose not to give the record a chain of its own: the tamper-evident log (framework:42) already hashes, signs and verifies a table's rows in order.

**What to build.**
- The log's sealer seals `subject_access` rows as it seals events, in `seq` order, on Postgres and on SQLite and D1, with the same signing and the same `onSeal`.
- `verifyLog` (or a sibling) reports an access record altered, missing or inserted out of order, the way it reports an event.
- On Postgres, the grant that takes `UPDATE` and `DELETE` on events away from a role takes them on the access table too.

**Decide first.** One chain for events and access records together, or a second chain under the same key: one chain orders reads against writes, two keep a busy read path from holding the event sealer back.

**Tests first.** A record changed by SQL is reported altered; one deleted is reported missing; on both Postgres drivers and on SQLite.

**Done when.** A changed access record is found by verification, and `bun run check` passes.
