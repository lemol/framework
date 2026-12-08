# framework

## Testing and observability

## Projections and consumers

- [ ] [18 - Pause, resume, isPaused and rebuild refuse a removed checkpoint with SubscriptionRemoved](./projections-and-consumers/18-pause-and-resume-fail-with-subscriptionremoved-when-the.md)
- [ ] [25 - A partitioned goLive refuses a lane whose checkpoint is gone instead of making it again](./projections-and-consumers/25-a-partitioned-golive-refuses-a-lane-whose-checkpoint-is-gone.md)
- [ ] [20 - Upgrading does not stop every Postgres consumer until the parked-aggregates table exists](./projections-and-consumers/20-upgrading-does-not-stop-every-postgres-consumer-until-the.md)
- [ ] [21 - A paused subscription owed nothing past a full page of parked events still catches up](./projections-and-consumers/21-a-paused-subscription-owed-nothing-past-a-full-page-of.md)
- [ ] [22 - A lag warning names a transaction only when it holds the subscription's events back](./projections-and-consumers/22-a-lag-warning-names-a-transaction-only-when-it-holds-the.md)
- [ ] [23 - A projection version that is not a positive integer fails with a DataError, not a defect](./projections-and-consumers/23-a-projection-version-that-is-not-a-positive-integer-fails.md)
- [ ] [26 - SQLite and D1 projectors refuse a retired version instead of replaying the log into it](./projections-and-consumers/26-sqlite-and-d1-projectors-refuse-a-retired-version-instead-of.md)

## Consistency boundaries

- [ ] [06 - Events carry tags, and an append can be conditional on a query, on Postgres](./consistency-boundaries/06-events-carry-tags-and-an-append-can-be-conditional-on-a.md)
- [ ] [07 - A conditional append on SQLite and D1, under the same conformance suite](./consistency-boundaries/07-a-conditional-append-on-sqlite-and-d1-under-the-same.md)
- [ ] [15 - A SQLite dispatch or catch-up waits for another connection's write instead of failing](./consistency-boundaries/15-a-sqlite-dispatch-or-catch-up-waits-for-another-connection-s.md)

## Retention and privacy

- [ ] [08 - Idempotency keys and completed queue rows are pruned](./retention-and-privacy/08-idempotency-keys-and-completed-queue-rows-are-pruned.md)
- [ ] [09 - An aggregate's events can be archived, and an aggregate tombstoned](./retention-and-privacy/09-an-aggregate-s-events-can-be-archived-and-an-aggregate.md)
- [ ] [10 - A payload transform lets personal data be encrypted per subject and forgotten](./retention-and-privacy/10-a-payload-transform-lets-personal-data-be-encrypted-per.md)

## Process managers

- [ ] [11 - A process manager can schedule a command for later and cancel it](./process-managers/11-a-process-manager-can-schedule-a-command-for-later-and.md)

## Drivers

- [ ] [12 - A driver for the SQLite of a Durable Object](./drivers/12-a-driver-for-the-sqlite-of-a-durable-object.md)
- [ ] [13 - A driver for libSQL](./drivers/13-a-driver-for-libsql.md)
