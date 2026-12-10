import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { CommandBus, defineProjection, on } from "@lemol/framework/core";
import {
	layerPgQueues,
	makeCommandQueue,
} from "@lemol/framework/distributed-pg";
import {
	type PgRepository,
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	decodeRecording,
	makeSpanRecorder,
	recordedEvents,
} from "@lemol/framework/inspect";
import { exportRecording } from "@lemol/framework/inspect-pg";
import {
	installPgLogSealer,
	makePgLogSealer,
} from "@lemol/framework/integrity-pg";
import {
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import { accesses } from "@lemol/framework/privacy";
import {
	installPgSubjectAccess,
	layerPgAccessLog,
} from "@lemol/framework/privacy-pg";
import {
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import { Context, Effect, Layer } from "effect";
import {
	type Account,
	AccountCommand,
	type AccountError,
	type AccountEvent,
	AccountSnapshot,
	accountRepositoryConfig,
	accountSource,
	accountWorkflows,
} from "../../examples/bank/domain";
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";

type Accounts = PgRepository<string, Account, AccountEvent>;

const Accounts = Context.Service<Accounts>(
	"test/inspect/recording-pg/Accounts",
);

const Bus = CommandBus<AccountCommand, AccountError>();

const deposits = defineProjection({
	name: "deposits",
	on: [on(accountSource, { Deposited: () => Effect.void })],
	forget: "nothing to do",
});

const model = {
	...accountRepositoryConfig,
	state: AccountSnapshot,
	phase: (state: Account) =>
		state.closed ? "closed" : state.open ? "open" : "new",
};

describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"exportRecording on Postgres through %s",
	(driver) => {
		let pg: PgFixture;

		beforeAll(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgEventStore());
			await pg.run(installPgCommandBus());
			await pg.run(installPgSubscriptions());
			await pg.run(installPgSubjectAccess());
			await pg.run(installPgLogSealer());
		});

		afterAll(() => pg.teardown());

		it("holds the log, what stands beside it, and nothing personal", async () => {
			const recorder = makeSpanRecorder();

			const node = await pg.node(
				makePgCommandBusLayer<AccountCommand, AccountError, Accounts>({
					workflows: accountWorkflows(Accounts),
				}).pipe(
					Layer.provideMerge(
						Layer.effect(Accounts, makePgRepository(accountRepositoryConfig)),
					),
					Layer.provideMerge(layerPgAccessLog({ instance: "node-a" })),
					Layer.provideMerge(recorder.layer),
				),
			);

			const { masked, clear, read } = await node.run(
				Effect.gen(function* () {
					const bus = yield* Effect.service(Bus);
					const accounts = yield* Accounts;

					yield* bus.dispatch({ _tag: "OpenAccount", id: "ana", owner: "Ana" });
					yield* bus.dispatch({ _tag: "OpenAccount", id: "rui", owner: "Rui" });
					yield* bus.dispatch({ _tag: "OpenAccount", id: "eva", owner: "Eva" });

					for (let amount = 1n; amount <= 9n; amount++) {
						yield* bus.dispatch({ _tag: "Deposit", id: "ana", amount });
					}

					yield* Effect.flip(
						bus.dispatch({ _tag: "Withdraw", id: "rui", amount: 900n }),
					);

					const projector = yield* makePgProjector(deposits);

					yield* projector.catchUp;

					const sealer = yield* makePgLogSealer();

					yield* sealer.sealNow;
					yield* accounts.tombstone("eva");

					const options = {
						system: "bank",
						sources: [accountSource],
						models: { Account: model },
						dispatches: recorder.dispatches(),
						spans: recorder.spans(),
						consumers: { deposits: "projection" },
					} as const;

					const masked = yield* exportRecording(options);

					const clear = yield* exportRecording({
						...options,
						clear: { actor: "auditor", purpose: "inspection" },
					});

					return { masked, clear, read: yield* accesses({}) };
				}),
			);

			expect(() =>
				decodeRecording(JSON.parse(JSON.stringify(masked))),
			).not.toThrow();

			const events = recordedEvents(masked);

			// Eva's stream is gone: the log holds the other eleven, in order, and
			// the fold of ana's state past the tenth event is the right one.
			expect(events.map((event) => event.position)).toEqual(
				events.map((event) => event.position).toSorted((a, b) => a - b),
			);
			expect(events.filter((event) => event.aggregateId === "eva")).toEqual([]);
			expect(events.at(-1)?.state).toMatchObject({ balance: "45" });
			expect(events[0]?.payload).toMatchObject({
				owner: { masked: "name", state: "clear" },
			});
			expect(JSON.stringify(masked)).not.toContain('"Ana"');
			expect(JSON.stringify(clear)).toContain('"Ana"');

			const of = <Kind extends (typeof masked.entries)[number]["kind"]>(
				kind: Kind,
			) =>
				masked.entries.filter(
					(entry): entry is Extract<typeof entry, { kind: Kind }> =>
						entry.kind === kind,
				);

			expect(
				of("consumer").map((each) => [each.name, each.role]),
			).toContainEqual(["deposits", "projection"]);

			expect(
				of("consumer").find((each) => each.name === "deposits")?.position,
			).toBe(12);

			expect(of("lifecycle")).toMatchObject([
				{ op: "tombstone", aggregateType: "Account", aggregateId: "eva" },
			]);

			expect(of("integrity")).toMatchObject([
				{ op: "seal", from: 1, through: 12, signed: false },
			]);

			expect(
				of("dispatch").filter((each) => each.outcome.status === "refused"),
			).toMatchObject([
				{ command: "Withdraw", outcome: { error: "InsufficientFunds" } },
			]);

			// Only the clear export is a read of anyone's data.
			expect(read.map((row) => [row.subject, row.actor])).toEqual([
				["ana", "auditor"],
				["rui", "auditor"],
			]);
		});

		it("tells each queued message by how it stands, and nothing it carries", async () => {
			const node = await pg.node(Layer.orDie(layerPgQueues()));

			const recording = await node.run(
				Effect.gen(function* () {
					const queue = yield* makeCommandQueue({ commands: AccountCommand });

					yield* queue.enqueue(
						{ _tag: "OpenAccount", id: "zoe", owner: "Zoe Quinn" },
						{ id: "open:zoe" },
					);
					yield* queue.enqueue(
						{ _tag: "Deposit", id: "zoe", amount: 5n },
						{ id: "later:zoe", deliverAt: new Date(Date.UTC(2099, 0, 1)) },
					);

					return yield* exportRecording({
						system: "bank",
						sources: [accountSource],
					});
				}),
			);

			const messages = recording.entries.flatMap((entry) =>
				entry.kind === "message" ? [entry] : [],
			);

			expect(
				messages.map((message) => [message.id, message.state]).toSorted(),
			).toEqual([
				["later:zoe", "scheduled"],
				["open:zoe", "waiting"],
			]);

			expect(
				messages.find((message) => message.state === "scheduled")?.dueAt,
			).toBe("2099-01-01T00:00:00.000Z");
			// The queue's table keeps its times with no zone, as the session's
			// clock read: told as an instant all the same.
			const waited =
				Date.now() -
				Date.parse(
					messages.find((message) => message.state === "waiting")?.at ?? "",
				);

			expect(Math.abs(waited)).toBeLessThan(60_000);
			expect(JSON.stringify(recording)).not.toContain("Zoe Quinn");
		});

		it("reads a store that has nothing beside its log", async () => {
			const bare = await makePgFixture({ driver });

			try {
				await bare.run(installPgEventStore());

				const recording = await bare.run(
					exportRecording({ system: "empty", sources: [accountSource] }),
				);

				expect(recording.entries).toEqual([]);
			} finally {
				await bare.teardown();
			}
		});
	},
);
