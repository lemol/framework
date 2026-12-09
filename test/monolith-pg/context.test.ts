import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import { type EventContext, eventMetadata } from "@lemol/framework/core";
import {
	type PgTaggedEventStore,
	installPgEventStore,
	installSchema,
	makePgEventStoreReader,
	makePgTaggedEventStore,
} from "@lemol/framework/eventstore-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import { Context, Effect, Layer } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type AccountCommand,
	type AccountError,
	type AccountRepository,
	AccountRepositoryLive,
	BALANCES_TABLE_SQL,
	accountWorkflows,
} from "../support/account";
import {
	type CampusEvent,
	type ClaimError,
	type ClaimSeat,
	campusSource,
	claimSeatWorkflow,
	seatsFor,
} from "../support/campus";
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";

const Accounts = PgCommandBus<AccountCommand, AccountError>();
const Seats = PgCommandBus<ClaimSeat, ClaimError>();

type CampusStore = PgTaggedEventStore<CampusEvent>;

const CampusStore = Context.Service<CampusStore>("ContextCampusStore");

const context: EventContext = {
	purpose: "support-request",
	lawfulBasis: "contract",
	onBehalfOf: "cus-1",
	tenant: "acme",
};

describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"a dispatch's context on Postgres through %s",
	(driver) => {
		let pg: PgFixture;

		beforeAll(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgEventStore());
			await pg.run(installPgCommandBus());
			await pg.run(installSchema([BALANCES_TABLE_SQL]));
		});

		afterEach(() => pg.closeNodes());

		afterAll(() => pg.teardown());

		const id = (name: string) => `${name}-${crypto.randomUUID()}`;

		const accounts = () =>
			pg.node(
				makePgCommandBusLayer<
					AccountCommand,
					AccountError,
					AccountRepository | SqlClient
				>({ workflows: accountWorkflows }).pipe(
					Layer.provideMerge(AccountRepositoryLive),
				),
			);

		const streamOf = (aggregateId: string) =>
			Effect.flatMap(makePgEventStoreReader(), (reader) =>
				reader.readStream("Account", aggregateId),
			);

		it("stores it with every event, the cascaded ones included", async () => {
			const node = await accounts();
			const from = id("from");
			const to = id("to");

			const streams = await node.run(
				Effect.gen(function* () {
					const bus = yield* Accounts;

					yield* bus.dispatch({ _tag: "OpenAccount", id: from, owner: "F" });
					yield* bus.dispatch({ _tag: "OpenAccount", id: to, owner: "T" });
					yield* bus.dispatch({ _tag: "Deposit", id: from, amount: 100n });
					yield* bus.dispatch(
						{ _tag: "Transfer", from, to, amount: 60n },
						{ actor: "agent-7", correlationId: "transfer-1", context },
					);

					return {
						from: yield* streamOf(from),
						to: yield* streamOf(to),
					};
				}),
			);

			const withdrawal = streams.from.at(-1);
			const deposit = streams.to.at(-1);

			expect(withdrawal?.eventType).toBe("Withdrawn");
			expect(deposit?.eventType).toBe("Deposited");

			for (const stored of [withdrawal, deposit]) {
				expect(stored?.metadata).toEqual({
					correlationId: "transfer-1",
					causationId: "Transfer",
					actor: "agent-7",
					context,
				});
			}

			// A dispatch with no context stores the three fields it always did.
			expect(streams.from[0]?.metadata).not.toHaveProperty("context");
			expect(
				eventMetadata(streams.from[0] ?? { metadata: null }).context,
			).toEqual({});
		});

		it("keeps the context it was dispatched with when the caller's object changes", async () => {
			const node = await accounts();
			const from = id("from");
			const to = id("to");

			// Reads differently every time, as an alias the caller changes
			// between two writes of the cascade would.
			let reads = 0;

			const held = {
				get purpose() {
					reads += 1;

					return reads === 1 ? "support-request" : "changed-mid-cascade";
				},
			};

			const streams = await node.run(
				Effect.gen(function* () {
					const bus = yield* Accounts;

					yield* bus.dispatch({ _tag: "OpenAccount", id: from, owner: "F" });
					yield* bus.dispatch({ _tag: "OpenAccount", id: to, owner: "T" });
					yield* bus.dispatch({ _tag: "Deposit", id: from, amount: 100n });
					yield* bus.dispatch(
						{ _tag: "Transfer", from, to, amount: 60n },
						{ context: held },
					);

					return {
						from: yield* streamOf(from),
						to: yield* streamOf(to),
					};
				}),
			);

			expect(
				[streams.from.at(-1), streams.to.at(-1)].map(
					(stored) => eventMetadata(stored ?? { metadata: null }).context,
				),
			).toEqual([
				{ purpose: "support-request" },
				{ purpose: "support-request" },
			]);
		});

		it("stores it with what a decision appends", async () => {
			const course = id("course");

			const node = await pg.node(
				makePgCommandBusLayer<ClaimSeat, ClaimError, CampusStore | SqlClient>({
					workflows: { ClaimSeat: claimSeatWorkflow(CampusStore) },
				}).pipe(
					Layer.provideMerge(
						Layer.effect(
							CampusStore,
							makePgTaggedEventStore({ ...campusSource }),
						),
					),
				),
			);

			const claims = await node.run(
				Effect.gen(function* () {
					const store = yield* CampusStore;
					const bus = yield* Seats;

					yield* store.appendIf([
						{
							event: { _tag: "CourseSeats", course, seats: 3 },
							tags: [`course:${course}`],
						},
					]);
					yield* bus.dispatch(
						{ _tag: "ClaimSeat", course, student: "s1" },
						{ actor: "registrar", context: { purpose: "enrolment" } },
					);

					const reader = yield* makePgEventStoreReader();
					const { events } = yield* reader.query(seatsFor(course));

					return events.filter((event) => event.eventType === "SeatClaimed");
				}),
			);

			expect(claims).toHaveLength(1);
			expect(eventMetadata(claims[0] ?? { metadata: null })).toMatchObject({
				causationId: "ClaimSeat",
				actor: "registrar",
				context: { purpose: "enrolment" },
			});
		});

		it("reads an event stored before contexts with an empty one", async () => {
			const aggregate = id("old");

			const stream = await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`
						INSERT INTO events
							(event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
						VALUES (
							${crypto.randomUUID()}::uuid, 'Account', ${aggregate}, 1, 'AccountOpened', 1,
							${JSON.stringify({ _tag: "AccountOpened", id: aggregate, owner: "O" })}::text::jsonb,
							'{"correlationId":"old-1","causationId":"OpenAccount","actor":"teller"}'::text::jsonb,
							now()
						)
					`;

					return yield* streamOf(aggregate);
				}),
			);

			expect(stream.map((stored) => eventMetadata(stored))).toEqual([
				{
					correlationId: "old-1",
					causationId: "OpenAccount",
					actor: "teller",
					context: {},
				},
			]);
		});
	},
);
