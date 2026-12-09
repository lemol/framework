import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import { CommandBus, eventHandler } from "@lemol/framework/core";
import {
	installPgEventStore,
	installSchema,
	makePgEventStoreReader,
} from "@lemol/framework/eventstore-pg";
import {
	PgCommandBus,
	type PgCommandBusConfig,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import { Effect, Layer, Schedule } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type AccountCommand,
	type AccountError,
	AccountRepository,
	AccountRepositoryLive,
	BALANCES_TABLE_SQL,
	Deposited,
	accountWorkflows,
	balancesProjection,
	readBalances,
} from "../support/account";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";

type Services = AccountRepository | SqlClient;

const Bus = PgCommandBus<AccountCommand, AccountError>();

describe.skipIf(!pgAvailable)("makePgCommandBusLayer", () => {
	let pg: PgFixture;

	beforeAll(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgCommandBus());
		await pg.run(installSchema([BALANCES_TABLE_SQL]));
	});

	afterEach(() => pg.closeNodes());

	afterAll(() => pg.teardown());

	const busNode = (
		config: Partial<
			PgCommandBusConfig<AccountCommand, AccountError, Services>
		> = {},
	) =>
		pg.node(
			makePgCommandBusLayer<AccountCommand, AccountError, Services>({
				workflows: accountWorkflows,
				projections: [balancesProjection],
				...config,
			}).pipe(Layer.provideMerge(AccountRepositoryLive)),
		);

	const dispatch = (
		command: AccountCommand,
		options?: Parameters<
			ReturnType<
				typeof PgCommandBus<AccountCommand, AccountError>
			>["Service"]["dispatch"]
		>[1],
	) =>
		Effect.flatMap(Effect.service(Bus), (bus) =>
			bus.dispatch(command, options),
		);

	const id = (name: string) => `${name}-${crypto.randomUUID()}`;

	const streamOf = (aggregateId: string) =>
		Effect.flatMap(makePgEventStoreReader(), (reader) =>
			reader.readStream("Account", aggregateId),
		);

	it("fails with a data error for an invalid projection version", async () => {
		const layer = makePgCommandBusLayer<AccountCommand, AccountError, Services>(
			{
				workflows: accountWorkflows,
				projections: [{ ...balancesProjection, version: 0 }],
			},
		).pipe(Layer.provideMerge(AccountRepositoryLive));

		const error = await pg.run(Effect.scoped(Effect.flip(Layer.build(layer))));

		expect(error._tag).toBe("StorageError");
		expect(error.message).toBe(
			"Invalid version 0 for projection account_balances",
		);
	});

	it("reads an invalid projection version only once", async () => {
		let reads = 0;
		const projection = {
			...balancesProjection,
			get version() {
				if (reads++ > 0) throw new Error("version read twice");

				return 0;
			},
		};

		const layer = makePgCommandBusLayer<AccountCommand, AccountError, Services>(
			{ workflows: accountWorkflows, projections: [projection] },
		).pipe(Layer.provideMerge(AccountRepositoryLive));

		const error = await pg.run(Effect.scoped(Effect.flip(Layer.build(layer))));

		expect(error._tag).toBe("StorageError");
		expect(error.message).toBe(
			"Invalid version 0 for projection account_balances",
		);
	});

	it("stores events and keeps an inline projection in the same transaction", async () => {
		const node = await busNode();
		const account = id("alice");

		const result = await node.run(
			Effect.gen(function* () {
				const opened = yield* dispatch(
					{ _tag: "OpenAccount", id: account, owner: "Alice" },
					{ actor: "teller-7", correlationId: "request-1" },
				);

				yield* dispatch({ _tag: "Deposit", id: account, amount: 70n });
				yield* dispatch({ _tag: "Withdraw", id: account, amount: 30n });

				return {
					opened,
					balances: yield* readBalances([account]),
					stream: yield* streamOf(account),
				};
			}),
		);

		expect(result.opened).toBe(account);
		expect(result.balances).toEqual([
			{ id: account, owner: "Alice", balance: 40n, events: 3 },
		]);
		expect(result.stream.map((event) => event.eventType)).toEqual([
			"AccountOpened",
			"Deposited",
			"Withdrawn",
		]);
		expect(result.stream[0]?.metadata).toEqual({
			correlationId: "request-1",
			causationId: "OpenAccount",
			actor: "teller-7",
		});
	});

	it("is reachable through the core CommandBus tag as well", async () => {
		const node = await busNode();
		const account = id("core");

		const opened = await node.run(
			Effect.flatMap(
				Effect.service(CommandBus<AccountCommand, AccountError>()),
				(bus) => bus.dispatch({ _tag: "OpenAccount", id: account, owner: "C" }),
			),
		);

		expect(opened).toBe(account);
	});

	it("commits a cascade across two aggregates as one transaction", async () => {
		const node = await busNode();
		const from = id("from");
		const to = id("to");

		const result = await node.run(
			Effect.gen(function* () {
				yield* dispatch({ _tag: "OpenAccount", id: from, owner: "F" });
				yield* dispatch({ _tag: "OpenAccount", id: to, owner: "T" });
				yield* dispatch({ _tag: "Deposit", id: from, amount: 100n });
				yield* dispatch(
					{ _tag: "Transfer", from, to, amount: 60n },
					{ correlationId: "transfer-1" },
				);

				return {
					balances: yield* readBalances([from, to]),
					deposit: (yield* streamOf(to)).at(-1),
					withdrawal: (yield* streamOf(from)).at(-1),
				};
			}),
		);

		expect(result.balances.map((row) => row.balance).toSorted()).toEqual([
			40n,
			60n,
		]);
		expect(result.withdrawal?.metadata).toMatchObject({
			correlationId: "transfer-1",
			causationId: "Transfer",
		});
		// The cascaded command is caused by the command that issued it.
		expect(result.deposit?.metadata).toMatchObject({
			correlationId: "transfer-1",
			causationId: "Transfer",
		});
		expect(result.deposit?.transactionId).toBe(
			result.withdrawal?.transactionId ?? -1n,
		);
	});

	it("rolls back the whole cascade when a later command is refused", async () => {
		const node = await busNode();
		const from = id("from");
		const missing = id("missing");

		const result = await node.run(
			Effect.gen(function* () {
				yield* dispatch({ _tag: "OpenAccount", id: from, owner: "F" });
				yield* dispatch({ _tag: "Deposit", id: from, amount: 100n });

				const outcome = yield* Effect.result(
					dispatch({ _tag: "Transfer", from, to: missing, amount: 60n }),
				);

				return {
					outcome,
					balances: yield* readBalances([from]),
					stream: yield* streamOf(from),
				};
			}),
		);

		expect(result.outcome._tag).toBe("Failure");

		if (result.outcome._tag === "Failure") {
			expect(result.outcome.failure).toEqual({
				_tag: "AccountNotOpen",
				id: missing,
			});
		}

		// The withdrawal that had already been written is gone with it.
		expect(result.balances[0]?.balance).toBe(100n);
		expect(result.stream).toHaveLength(2);
	});

	it("rolls back events when the read model refuses them", async () => {
		const node = await busNode();
		const account = id("ghost");

		const result = await node.run(
			Effect.gen(function* () {
				const sql = yield* SqlClient;

				yield* dispatch({ _tag: "OpenAccount", id: account, owner: "G" });
				yield* dispatch({ _tag: "Deposit", id: account, amount: 10n });
				// Make the read model disagree, so its CHECK refuses the next event.
				yield* sql`UPDATE account_balances SET balance = 0 WHERE id = ${account}`;

				const outcome = yield* Effect.result(
					dispatch({ _tag: "Withdraw", id: account, amount: 5n }),
				);

				return { outcome, stream: yield* streamOf(account) };
			}),
		);

		expect(result.outcome._tag).toBe("Failure");

		if (result.outcome._tag === "Failure") {
			expect(result.outcome.failure).toMatchObject({ _tag: "StorageError" });
		}

		expect(result.stream).toHaveLength(2);
	});

	it("runs handlers in the transaction and their thunks after it commits", async () => {
		const seen: string[] = [];

		const node = await busNode({
			eventHandlers: [
				eventHandler(Deposited, "Deposited", (event) =>
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						const rows = yield* sql<{ balance: bigint }>`
							SELECT balance FROM account_balances WHERE id = ${event.id}
						`.pipe(Effect.orDie);

						seen.push(`in-tx:${rows[0]?.balance}`);

						return () =>
							Effect.sync(() => {
								seen.push("after-commit");
							});
					}),
				),
			],
			postCommitListeners: [
				(events) =>
					Effect.sync(() => {
						seen.push(`listener:${events.length}`);
					}),
				() => Effect.die("a listener that breaks must not fail the dispatch"),
			],
		});

		const account = id("handler");

		await node.run(
			Effect.gen(function* () {
				yield* dispatch({ _tag: "OpenAccount", id: account, owner: "H" });
				seen.length = 0;
				yield* dispatch({ _tag: "Deposit", id: account, amount: 5n });
			}),
		);

		// The handler saw the projection's write: both are in one transaction.
		expect(seen).toEqual(["in-tx:5", "listener:1", "after-commit"]);
	});

	it("fails an unknown command without touching the database", async () => {
		const node = await busNode();

		const outcome = await node.run(
			Effect.result(dispatch({ _tag: "Close" } as unknown as AccountCommand)),
		);

		expect(outcome._tag).toBe("Failure");

		if (outcome._tag === "Failure") {
			expect(outcome.failure).toMatchObject({ _tag: "WorkflowInternalError" });
		}
	});

	describe("under concurrency", () => {
		const deposits = (account: string, count: number) =>
			Effect.forEach(
				Array.from({ length: count }, (_, n) => BigInt(n + 1)),
				(amount) =>
					Effect.result(dispatch({ _tag: "Deposit", id: account, amount })),
				{ concurrency: "unbounded" },
			);

		it("reports a conflict to the losers of a race and keeps the stream intact", async () => {
			const node = await busNode();
			const account = id("race");

			const result = await node.run(
				Effect.gen(function* () {
					yield* dispatch({ _tag: "OpenAccount", id: account, owner: "R" });

					const outcomes = yield* deposits(account, 8);

					return {
						outcomes,
						stream: yield* streamOf(account),
						balances: yield* readBalances([account]),
					};
				}),
			);

			const won = result.outcomes.filter((o) => o._tag === "Success").length;

			expect(won).toBeGreaterThanOrEqual(1);

			for (const outcome of result.outcomes) {
				if (outcome._tag === "Failure") {
					expect(outcome.failure).toMatchObject({
						_tag: "ConcurrencyConflict",
					});
				}
			}

			// Exactly the winners' events exist, with no version gaps, and the
			// read model agrees with the stream.
			expect(result.stream.map((event) => event.version)).toEqual(
				Array.from({ length: won + 1 }, (_, n) => n + 1),
			);

			const total = result.stream
				.filter((event) => event.eventType === "Deposited")
				.reduce(
					(sum, event) => sum + BigInt((event.payload as any).amount),
					0n,
				);

			expect(result.balances[0]?.balance).toBe(total);
		});

		it("lets every dispatch through when conflicts are retried, across two nodes", async () => {
			const retry = { conflictRetry: Schedule.spaced("1 millis") };
			const first = await busNode(retry);
			const second = await busNode(retry);
			const account = id("retry");

			await first.run(
				dispatch({ _tag: "OpenAccount", id: account, owner: "R" }),
			);

			const outcomes = await Promise.all([
				first.run(deposits(account, 10)),
				second.run(deposits(account, 10)),
			]);

			expect(outcomes.flat().every((o) => o._tag === "Success")).toBe(true);

			const result = await first.run(
				Effect.all({
					stream: streamOf(account),
					balances: readBalances([account]),
				}),
			);

			expect(result.stream).toHaveLength(21);
			expect(result.balances[0]?.balance).toBe(110n);
			expect(result.balances[0]?.events).toBe(21);
		});
	});

	describe("idempotent dispatch", () => {
		it("applies a keyed command once and answers repeats with the first result", async () => {
			const posted: string[] = [];

			const node = await busNode({
				postCommitListeners: [
					() =>
						Effect.sync(() => {
							posted.push("committed");
						}),
				],
			});

			const account = id("once");
			const key = id("key");

			const result = await node.run(
				Effect.gen(function* () {
					yield* dispatch({ _tag: "OpenAccount", id: account, owner: "O" });
					posted.length = 0;

					const first = yield* dispatch(
						{ _tag: "Deposit", id: account, amount: 9n },
						{ idempotencyKey: key },
					);

					const repeat = yield* dispatch(
						{ _tag: "Deposit", id: account, amount: 9n },
						{ idempotencyKey: key },
					);

					return { first, repeat, balances: yield* readBalances([account]) };
				}),
			);

			expect(result.first).toBe(account);
			expect(result.repeat).toBe(account);
			expect(result.balances[0]?.balance).toBe(9n);
			expect(posted).toEqual(["committed"]);
		});

		it("lets one of many concurrent dispatches with the same key through", async () => {
			const first = await busNode();
			const second = await busNode();
			const account = id("storm");
			const key = id("key");

			await first.run(
				dispatch({ _tag: "OpenAccount", id: account, owner: "S" }),
			);

			const storm = Effect.forEach(
				Array.from({ length: 6 }),
				() =>
					dispatch(
						{ _tag: "Deposit", id: account, amount: 4n },
						{ idempotencyKey: key },
					),
				{ concurrency: "unbounded" },
			);

			const ids = await Promise.all([first.run(storm), second.run(storm)]);

			expect(new Set(ids.flat())).toEqual(new Set([account]));

			const balances = await first.run(readBalances([account]));

			expect(balances[0]?.balance).toBe(4n);
		});

		it("releases the key when the dispatch it guarded fails", async () => {
			const node = await busNode();
			const account = id("release");
			const key = id("key");

			const result = await node.run(
				Effect.gen(function* () {
					yield* dispatch({ _tag: "OpenAccount", id: account, owner: "R" });

					const refused = yield* Effect.result(
						dispatch(
							{ _tag: "Withdraw", id: account, amount: 1n },
							{ idempotencyKey: key },
						),
					);

					yield* dispatch({ _tag: "Deposit", id: account, amount: 5n });

					// The same key works once the command can succeed.
					yield* dispatch(
						{ _tag: "Withdraw", id: account, amount: 1n },
						{ idempotencyKey: key },
					);

					return { refused, balances: yield* readBalances([account]) };
				}),
			);

			expect(result.refused._tag).toBe("Failure");
			expect(result.balances[0]?.balance).toBe(4n);
		});
	});
});
