import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { type EventContext, eventMetadata } from "@lemol/framework/core";
import {
	layerCommandWorkers,
	layerPgQueues,
	makeCommandQueue,
	makeProcessManager,
	react,
} from "@lemol/framework/distributed-pg";
import {
	installPgEventStore,
	makePgEventStoreReader,
} from "@lemol/framework/eventstore-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import { installPgSubscriptions } from "@lemol/framework/utils-pg";
import { Effect, Layer, Schedule } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	AccountCommand,
	type AccountError,
	type AccountRepository,
	AccountRepositoryLive,
	accountSource,
	accountWorkflows,
} from "../support/account";
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";

const Bus = PgCommandBus<AccountCommand, AccountError>();

const WriteSide = makePgCommandBusLayer<
	AccountCommand,
	AccountError,
	AccountRepository
>({
	workflows: accountWorkflows,
	conflictRetry: Schedule.spaced("2 millis"),
}).pipe(
	Layer.provideMerge(AccountRepositoryLive),
	Layer.provideMerge(Layer.orDie(layerPgQueues({ pollInterval: "20 millis" }))),
);

const queueOptions = {
	commands: AccountCommand,
	retrySchedule: Schedule.spaced("10 millis"),
};

const commands = makeCommandQueue(queueOptions);

const Workers = layerCommandWorkers(queueOptions, Bus).pipe(
	Layer.provideMerge(WriteSide),
);

/** Every new account gets a welcome bonus. */
const welcome = {
	name: "welcome",
	on: [
		react(accountSource, {
			AccountOpened: (event): ReadonlyArray<AccountCommand> => [
				{ _tag: "Deposit", id: event.id, amount: 10n },
			],
		}),
	],
};

const context: EventContext = {
	purpose: "onboarding",
	lawfulBasis: "contract",
	onBehalfOf: "cus-1",
};

const streamOf = (aggregateId: string) =>
	Effect.flatMap(makePgEventStoreReader(), (reader) =>
		reader.readStream("Account", aggregateId),
	);

const eventually = <A, E, R>(
	read: Effect.Effect<A, E, R>,
	done: (value: A) => boolean,
) =>
	read.pipe(
		Effect.flatMap((value) =>
			done(value) ? Effect.succeed(value) : Effect.fail("not yet" as const),
		),
		Effect.retry(Schedule.spaced("10 millis")),
		Effect.timeout("8 seconds"),
	);

describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"a dispatch's context across nodes through %s",
	(driver) => {
		let pg: PgFixture;

		beforeEach(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgEventStore());
			await pg.run(installPgCommandBus());
			await pg.run(installPgSubscriptions());
		});

		afterEach(() => pg.teardown());

		it("travels with a queued command to the worker that dispatches it", async () => {
			const producer = await pg.node(WriteSide);

			await producer.run(
				Effect.flatMap(commands, (queue) =>
					queue.enqueue(
						{ _tag: "OpenAccount", id: "acc-q", owner: "Q" },
						{
							id: "open-q",
							actor: "agent-7",
							correlationId: "request-q",
							context,
						},
					),
				),
			);

			const worker = await pg.node(Workers);

			const stream = await worker.run(
				eventually(streamOf("acc-q"), (events) => events.length === 1),
			);

			expect(eventMetadata(stream[0] ?? { metadata: null })).toEqual({
				correlationId: "request-q",
				causationId: "OpenAccount",
				actor: "agent-7",
				context,
			});
		});

		it("carries the context of the event a process manager answers", async () => {
			const node = await pg.node(WriteSide);

			const queued = await node.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const queue = yield* commands;
					const manager = yield* makeProcessManager({ ...welcome, queue });
					const bus = yield* Bus;

					yield* bus.dispatch(
						{ _tag: "OpenAccount", id: "acc-p", owner: "P" },
						{ actor: "agent-7", correlationId: "request-p", context },
					);
					yield* manager.catchUp;

					return yield* sql<{
						readonly element: string;
					}>`SELECT element FROM effect_queue ORDER BY sequence`;
				}),
			);

			expect(queued).toHaveLength(1);
			expect(JSON.parse(queued[0]?.element ?? "{}")).toMatchObject({
				command: { _tag: "Deposit", id: "acc-p" },
				actor: "agent-7",
				correlationId: "request-p",
				context,
			});

			const worker = await pg.node(Workers);

			const stream = await worker.run(
				eventually(streamOf("acc-p"), (events) => events.length === 2),
			);

			const [opened, deposited] = stream.map((stored) => eventMetadata(stored));

			expect(deposited).toEqual({
				correlationId: "request-p",
				causationId: stream[0]?.eventId ?? "",
				actor: "agent-7",
				context,
			});
			expect(opened?.context).toEqual(context);
		});

		it("answers an empty correlation id with the same one, and a missing one with none", async () => {
			const node = await pg.node(WriteSide);

			const queued = await node.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const queue = yield* commands;
					const manager = yield* makeProcessManager({ ...welcome, queue });
					const bus = yield* Bus;

					yield* bus.dispatch(
						{ _tag: "OpenAccount", id: "acc-empty", owner: "E" },
						{ correlationId: "" },
					);
					// A row whose metadata names no correlation id at all.
					yield* sql`
						INSERT INTO events
							(event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
						VALUES (
							${crypto.randomUUID()}::uuid, 'Account', 'acc-none', 1, 'AccountOpened', 1,
							${JSON.stringify({ _tag: "AccountOpened", id: "acc-none", owner: "N" })}::text::jsonb,
							'{}'::text::jsonb,
							now()
						)
					`;
					yield* manager.catchUp;

					return yield* sql<{
						readonly element: string;
					}>`SELECT element FROM effect_queue ORDER BY sequence`;
				}),
			);

			const answers = new Map(
				queued.map((row) => {
					const element = JSON.parse(row.element);

					return [element.command.id, element.correlationId] as const;
				}),
			);

			expect(answers.size).toBe(2);
			expect(answers.get("acc-empty")).toBe("");
			expect(answers.get("acc-none") ?? undefined).toBeUndefined();
		});
	},
);
