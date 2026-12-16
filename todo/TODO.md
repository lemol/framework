# framework

- [ ] 57 - The Postgres archive test sees its own aggregates whatever the shared table holds
  filed_by:chat:01M9YJETPSCDB5WV2W8ABG8Y38:1
  `PgRepository > archive > keeps load working while readers skip the archived aggregate` (test/eventstore-pg/repository.test.ts:585) failed in the land gate of run 01M9YJETPSCDB5WV2W8ABG8Y38 (framework:53): `own(outcome.live.events)` was `[]`, expected `[second]`. The same test passed on the same commit in check#4, so the failure is a flake and not caused by that diff.

  The test reads `reader.readAll(startPosition)` on a table shared with the file's other tests, then filters for its own aggregate ids. If readAll returns one bounded page, or other tests write to the table at the same time, the test's own events can fall outside what was read.

  Done when: the test reads only its own aggregates (an isolated table or schema, a read starting at a position taken just before its own saves, or paging until the end), and it passes every time under the full suite run in parallel.

## Testing and observability

- [ ] [56 - The Postgres subscription telemetry tests wait for the events before they step](./testing-and-observability/56-the-postgres-subscription-telemetry-tests-wait-for-the.md)

## Projections and consumers

## Consistency boundaries

## Retention and privacy

## Process managers

## Drivers

## Audit and integrity

## Triage

- [ ] [55 - The installed personal-data skill's example paths are checked](./triage/55-the-installed-personal-data-skill-s-example-paths-are.md)
