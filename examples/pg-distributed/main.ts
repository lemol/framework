/**
 * Several processes sharing one Postgres. Here they are three runtimes in one
 * process, each with its own connection pool and its own copy of every
 * service — which is all that separate machines would have in common too.
 *
 *   bun examples/pg-distributed/main.ts
 *   PG_DRIVER=bun bun examples/pg-distributed/main.ts
 *
 * Shows: commands accepted into a durable queue and worked by any node, with
 * redeliveries that change nothing; a process manager that answers events with
 * commands; an outbox whose messages exist only if the transaction that wrote
 * them committed; a read model split into partitions that both nodes
 * advance, each event applied once; that read model paused from a node
 * that does not even run it, inspected, and resumed; a process manager that
 * times out an unpaid order, its timeout withdrawn when the order is paid; and
 * housekeeping on every node, pruning idempotency keys and completed queue
 * rows past a retention — seconds here, days in production; a dispatch
 * whose purpose reaches the event at the end of the chain it starts; and a
 * command holding a name, sealed while it waits, whose subject is forgotten
 * before it is due: it never runs, and nothing of it is left.
 */
import { randomBytes } from "node:crypto";
import {
	checkPolicy,
	definePolicy,
	eventMetadata,
	personal,
} from "@lemol/framework/core";
import {
	layerCommandWorkers,
	layerPartitionedProjector,
	layerPgQueues,
	layerProcessManager,
	makeCommandQueue,
	makePartitionedProjector,
	makeOutbox,
	processCommandId,
	react,
} from "@lemol/framework/distributed-pg";
import {
	type PgRepository,
	comparePositions,
	installPgEventStore,
	installSchema,
	makePgEventStoreReader,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { recordedEvents, recordingDecisions } from "@lemol/framework/inspect";
import { exportRecording } from "@lemol/framework/inspect-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	layerPgIdempotencyCleanup,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import { encrypted, layerLocalKeyWrap } from "@lemol/framework/privacy";
import {
	findPgValues,
	installPgErasure,
	installPgSubjectKeys,
	layerPgSubjectKeys,
	makePgErasure,
} from "@lemol/framework/privacy-pg";
import {
	installPgSubscriptions,
	listPgSubscriptions,
} from "@lemol/framework/utils-pg";
import {
	Config,
	Context,
	Effect,
	Layer,
	ManagedRuntime,
	Redacted,
	Schedule,
	Schema,
} from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	BALANCES_TABLE_SQL,
	type BalanceRow,
	balances,
	formatBalances,
	readBalances,
} from "../bank/balances-pg";
import {
	type Account,
	AccountCommand,
	type AccountError,
	type AccountEvent,
	AccountOpened,
	accountRepositoryConfig,
	accountSource,
	accountWorkflows,
	say,
} from "../bank/domain";
import { accountModel, describeBank } from "../bank/inspect";
import { layerSchema, resetSchema } from "../bank/pg";
import { expectMasked, publishBundle } from "../inspect";
import {
	type Order,
	OrderCommand,
	type OrderError,
	type OrderEvent,
	OrderPaid,
	orderRepositoryConfig,
	orderSource,
	orderWorkflows,
} from "./orders";

const SCHEMA = "example_pg_distributed";
const owners = ["Alice", "Bob", "Carol", "Dave", "Erin", "Frank"];

type AccountRepository = PgRepository<string, Account, AccountEvent>;

const AccountRepository = Context.Service<AccountRepository>(
	"examples/AccountRepository",
);

const Bus = PgCommandBus<AccountCommand, AccountError>();

const queueOptions = { commands: AccountCommand };

type OrderRepository = PgRepository<string, Order, OrderEvent>;

const OrderRepository = Context.Service<OrderRepository>(
	"examples/OrderRepository",
);

// A second bus, under a name of its own, with a queue of its own.
const OrderBus = PgCommandBus<OrderCommand, OrderError>("OrderBus");

const orderQueueOptions = { name: "orders", commands: OrderCommand };

/** An order unpaid this long after it was placed is cancelled. */
const UNPAID = "unpaid-orders";

/** The name the timeout of an order goes by, to withdraw it. */
const unpaidTimeout = (orderId: string) => processCommandId(UNPAID, orderId);

/** Mail to send: written in the transaction that opens the account. */
const Mail = Schema.Struct({ to: Schema.String, text: Schema.String });

const mailOptions = { name: "mail", schema: Mail };

/**
 * A signup holds a name, declared: it waits in the queue sealed under the
 * customer's key, and is indexed by the customer so `forget` can find it.
 */
const RegisterCustomer = Schema.TaggedStruct("RegisterCustomer", {
	id: Schema.String,
	name: personal(Schema.String, {
		category: "name",
		subject: "id",
		erased: "",
	}),
});

const signupOptions = {
	name: "signups",
	commands: RegisterCustomer,
	protect: encrypted(),
};

/** One master key for every node, as a secret store would give them. */
const KeyWrap = layerLocalKeyWrap(
	Config.succeed(Redacted.make(randomBytes(32).toString("base64"))),
	"master-1",
).pipe(Layer.orDie);

// What each node did, to print at the end.
const handled = new Map<string, number>();
const delivered: Array<string> = [];
const rejected: Array<string> = [];
const cancelledOrders: Array<string> = [];
const withdrawn: Array<boolean> = [];
const signedUp: Array<string> = [];

/** The database, the queues, and the write side: what every node has. */
const node = (name: string) => {
	const WriteSide = Layer.unwrap(
		Effect.gen(function* () {
			const mail = yield* makeOutbox(mailOptions);

			return makePgCommandBusLayer<
				AccountCommand,
				AccountError,
				AccountRepository
			>({
				workflows: accountWorkflows(AccountRepository),
				conflictRetry: Schedule.spaced("5 millis"),
				// In the dispatch's transaction: the mail is queued if and only if
				// the account was opened.
				transactionalListeners: [
					(events) =>
						Effect.forEach(
							events.filter(Schema.is(AccountOpened)),
							(event) =>
								mail.publish({
									to: event.owner,
									text: `Your account ${event.id} is open`,
								}),
							{ discard: true },
						),
				],
				postCommitListeners: [
					() =>
						Effect.sync(() => {
							handled.set(name, (handled.get(name) ?? 0) + 1);
						}),
				],
			});
		}),
	);

	const Orders = Layer.unwrap(
		Effect.gen(function* () {
			const orders = yield* makeCommandQueue(orderQueueOptions);

			return makePgCommandBusLayer<OrderCommand, OrderError, OrderRepository>(
				{
					workflows: orderWorkflows(OrderRepository),
					// Paid in time: the timeout is withdrawn in the payment's
					// transaction, so one never stands without the other.
					transactionalListeners: [
						(events) =>
							Effect.forEach(
								events.filter(Schema.is(OrderPaid)),
								(event) =>
									Effect.map(orders.cancel(unpaidTimeout(event.id)), (done) => {
										withdrawn.push(done);
									}),
								{ discard: true },
							),
					],
					postCommitListeners: [
						(events) =>
							Effect.sync(() => {
								for (const event of events as ReadonlyArray<OrderEvent>) {
									if (event._tag === "OrderCancelled") {
										cancelledOrders.push(`${event.id} by ${name}`);
									}
								}
							}),
					],
				},
				"OrderBus",
			);
		}),
	);

	return Layer.mergeAll(WriteSide, Orders).pipe(
		Layer.provideMerge(
			Layer.effect(
				AccountRepository,
				makePgRepository<string, Account, AccountEvent>(
					accountRepositoryConfig,
				),
			),
		),
		Layer.provideMerge(
			Layer.effect(
				OrderRepository,
				makePgRepository<string, Order, OrderEvent>(orderRepositoryConfig),
			),
		),
		Layer.provideMerge(
			Layer.orDie(
				layerPgQueues({
					pollInterval: "50 millis",
					// Completed messages go; failed ones stay, as dead letters.
					cleanup: { olderThan: "1 second", every: "200 millis" },
				}),
			),
		),
		// Keys go after a retention that has to outlast the longest
		// redelivery: a pruned key lets its command run again.
		Layer.provideMerge(
			layerPgIdempotencyCleanup({
				olderThan: "3 seconds",
				every: "200 millis",
			}),
		),
		Layer.provideMerge(
			layerPgSubjectKeys({ cacheFor: "30 seconds" }).pipe(
				Layer.provideMerge(KeyWrap),
			),
		),
		Layer.provideMerge(Layer.orDie(layerSchema(SCHEMA))),
	);
};

/** What runs in the background on a node, for as long as it lives. */
const Background = Layer.mergeAll(
	// Dispatch queued commands. A command's id is its idempotency key, so a
	// redelivery after a crash changes nothing.
	layerCommandWorkers(queueOptions, Bus, {
		concurrency: 4,
		onRejected: (command, error) =>
			Effect.sync(() => {
				rejected.push(`${command._tag} (${error._tag})`);
			}),
	}),
	// A saga: every new account is answered with a welcome deposit. The
	// command's id derives from the event, so no node can issue it twice.
	layerProcessManager({
		name: "welcome-bonus",
		queue: makeCommandQueue(queueOptions),
		on: [
			react(accountSource, {
				AccountOpened: (event): ReadonlyArray<AccountCommand> => [
					{ _tag: "Deposit", id: event.id, amount: 10n },
				],
			}),
		],
	}),
	layerCommandWorkers(orderQueueOptions, OrderBus),
	// A timeout: every order placed is answered with its own cancellation,
	// due two seconds later and named by the order, so a payment can withdraw
	// it. Scheduled with the checkpoint, like any command issued here.
	layerProcessManager(
		{
			name: UNPAID,
			queue: makeCommandQueue(orderQueueOptions),
			on: [
				react(orderSource, {
					OrderPlaced: (event) => [
						{
							command: {
								_tag: "CancelOrder",
								id: event.id,
								reason: "unpaid",
							} as const,
							after: "2 seconds",
							id: event.id,
						},
					],
				}),
			],
			// Looks often: a deadline two seconds off leaves little to wait.
		},
		{ pollInterval: "50 millis" },
	),
	// One read model, four lanes. Nodes compete for each lane's checkpoint;
	// the events of one account always go through the same lane, in order.
	layerPartitionedProjector(balances, { partitions: 4 }),
	// Signups, opened only to be dispatched: here, to a bus that notes the name.
	Layer.effectDiscard(
		Effect.gen(function* () {
			const signups = yield* makeCommandQueue(signupOptions);

			yield* Effect.forkScoped(
				signups.work({
					dispatch: (command) =>
						Effect.sync(() => {
							signedUp.push(command.name);

							return command.id;
						}),
				}),
			);
		}),
	),
	// Deliver the outbox, at least once.
	Layer.effectDiscard(
		Effect.gen(function* () {
			const mail = yield* makeOutbox(mailOptions);

			yield* Effect.forkScoped(
				mail.relay((message) =>
					Effect.sync(() => {
						delivered.push(message.to);
					}),
				),
			);
		}),
	),
);

const worker = (name: string) =>
	ManagedRuntime.make(Layer.orDie(Layer.provideMerge(Background, node(name))));

const eventually = <A, E, R>(
	read: Effect.Effect<A, E, R>,
	done: (value: A) => boolean,
) =>
	read.pipe(
		Effect.flatMap((value) =>
			done(value) ? Effect.succeed(value) : Effect.fail("not yet" as const),
		),
		Effect.retry(Schedule.spaced("20 millis")),
		Effect.timeout("20 seconds"),
	);

const total = (rows: ReadonlyArray<BalanceRow>) =>
	rows.reduce((sum, row) => sum + row.balance, 0n);

/** Rows the queues hold, by state. */
const queueRows = Effect.gen(function* () {
	const sql = yield* SqlClient;

	const rows = yield* sql<{ readonly state: string; readonly count: string }>`
		SELECT state, count(*)::text AS count FROM effect_queue GROUP BY state
	`;

	return Object.fromEntries(rows.map((row) => [row.state, Number(row.count)]));
});

const hasKey = (key: string) =>
	Effect.gen(function* () {
		const sql = yield* SqlClient;

		const rows = yield* sql`
			SELECT 1 FROM command_idempotency WHERE key = ${key}
		`;

		return rows.length > 0;
	});

/** Where a scheduled command stands: pending, moved, cancelled, or not there. */
const scheduledState = (id: string) =>
	Effect.gen(function* () {
		const sql = yield* SqlClient;

		const rows = yield* sql<{ readonly state: string }>`
			SELECT state FROM effect_queue_scheduled WHERE id = ${id}
		`;

		return rows[0]?.state ?? "none";
	});

/** The signups the queue holds, waiting or scheduled, with what they hold. */
const signupRows = Effect.gen(function* () {
	const sql = yield* SqlClient;

	return yield* sql<{ readonly id: string; readonly element: string }>`
		SELECT id, element FROM effect_queue WHERE queue_name = 'signups' AND state <> 'completed'
		UNION ALL
		SELECT id, element FROM effect_queue_scheduled WHERE queue_name = 'signups' AND state = 'pending'
	`;
});

const dispatchCount = () =>
	[...handled.values()].reduce((sum, count) => sum + count, 0);

// Queue command schemas are checked as a source with the queue's protection.
const signupPolicy = definePolicy({
	categories: { name: { protection: "encrypted" } },
});

await Effect.runPromise(
	checkPolicy(signupPolicy, {
		sources: [
			{
				aggregateType: signupOptions.name,
				events: Schema.toCodecJson(signupOptions.commands),
				schemaVersion: 1,
				protect: signupOptions.protect,
			},
		],
	}),
);
await Effect.runPromise(resetSchema(SCHEMA));

// Idempotent, safe on every start and from every node at once. It comes
// before any node is built: a node's housekeeping starts as it is built, and
// would find no table to prune.
const installer = ManagedRuntime.make(Layer.orDie(layerSchema(SCHEMA)));

await installer.runPromise(
	Effect.gen(function* () {
		yield* installPgEventStore();
		yield* installPgCommandBus();
		yield* installPgSubscriptions();
		yield* installSchema([BALANCES_TABLE_SQL]);
		yield* installPgSubjectKeys();
		yield* installPgErasure({ sources: [] });
	}),
);
await installer.dispose();

// A node that only accepts work: it has the write side but runs nothing.
const api = ManagedRuntime.make(node("api"));

const workers = [worker("node-a"), worker("node-b")];

// Building a runtime starts its background work.
await Promise.all(workers.map((runtime) => runtime.runPromise(Effect.void)));

const result = await api.runPromise(
	Effect.gen(function* () {
		const queue = yield* makeCommandQueue(queueOptions);

		yield* say("1. The API accepts commands into a durable queue");

		for (const delivery of [1, 2]) {
			// Delivered twice, as a retried request would be: the id makes the
			// second one a no-op.
			for (const owner of owners) {
				yield* queue.enqueue(
					{ _tag: "OpenAccount", id: owner.toLowerCase(), owner },
					{ id: `open:${owner}`, actor: `api delivery ${delivery}` },
				);
			}
		}

		yield* say(`    ${owners.length} accounts requested, each twice`);

		yield* say("2. Workers open them; a process manager adds a welcome bonus");

		const opened = yield* eventually(
			readBalances,
			(rows) => rows.length === owners.length && total(rows) === 60n,
		);

		yield* say(`    ${formatBalances(opened)}`);

		yield* say("3. More work, spread over the nodes");

		for (const owner of owners) {
			yield* queue.enqueue({
				_tag: "Deposit",
				id: owner.toLowerCase(),
				amount: 5n,
			});
		}

		// The queue as a `CommandBus`: for code that only knows how to dispatch.
		yield* queue.bus.dispatch({
			_tag: "Transfer",
			from: "alice",
			to: "bob",
			amount: 10n,
		});
		// One the domain refuses: handed to `onRejected`, and not retried.
		yield* queue.enqueue({ _tag: "Withdraw", id: "carol", amount: 999n });

		const settled = yield* eventually(
			readBalances,
			(rows) =>
				total(rows) === 90n &&
				rows.some((row) => row.id === "bob" && row.balance === 25n) &&
				rejected.length === 1,
		);

		yield* say(`    ${formatBalances(settled)}`);
		yield* say(`    rejected: ${rejected.join(", ")}`);

		yield* say("4. The API node pauses the read model; no node advances it");

		// The API node runs no projector, yet the pause holds on every node:
		// it is kept with the checkpoints.
		const projector = yield* makePartitionedProjector(balances, {
			partitions: 4,
		});

		yield* projector.pause;

		// A pause waits for a batch in flight, so the lanes stand still now.
		const before = yield* projector.status;
		const dispatched = dispatchCount();

		for (const owner of owners) {
			yield* queue.enqueue({
				_tag: "Deposit",
				id: owner.toLowerCase(),
				amount: 1n,
			});
		}

		// Commands go on being worked; only the read model waits.
		yield* eventually(
			Effect.sync(dispatchCount),
			(count) => count === dispatched + owners.length,
		);
		yield* Effect.sleep("300 millis");

		const paused = yield* projector.status;
		const unchanged = yield* readBalances;

		const moved = paused.some(
			(lane, index) =>
				comparePositions(
					lane.position,
					before[index]?.position ?? lane.position,
				) !== 0,
		);

		if (moved || total(unchanged) !== 90n) {
			throw new Error(
				`The paused read model moved: ${formatBalances(unchanged)}`,
			);
		}

		yield* say(`    ${formatBalances(unchanged)}`);

		// Every checkpoint in the table, from any node, knowing none of them.
		for (const each of yield* listPgSubscriptions()) {
			yield* say(
				`    ${each.name}: ${each.paused ? "paused, " : ""}${each.behind} behind, ${each.failures} failures, ${each.deadLetters} dead letters`,
			);
		}

		yield* projector.resume;

		const resumed = yield* eventually(
			readBalances,
			(rows) => total(rows) === 96n,
		);

		yield* say(`    resumed: ${formatBalances(resumed)}`);

		yield* say("5. Who did what");
		yield* eventually(
			Effect.sync(() => delivered.length),
			(count) => count >= owners.length,
		);
		yield* say(
			`    dispatches: ${[...handled].map(([name, count]) => `${name} ${count}`).join(", ")}`,
		);
		yield* say(`    mail delivered to: ${delivered.toSorted().join(", ")}`);

		yield* say("6. A process manager cancels an unpaid order after 2 seconds");

		const orderBus = yield* Effect.service(OrderBus);

		yield* orderBus.dispatch({ _tag: "PlaceOrder", id: "order-1" });
		yield* orderBus.dispatch({ _tag: "PlaceOrder", id: "order-2" });

		// The timeout exists once the process manager has seen the order.
		const scheduled = yield* eventually(
			scheduledState(unpaidTimeout("order-1")),
			(state) => state !== "none",
		);

		if (scheduled !== "pending") {
			throw new Error(`The timeout of order-1 was ${scheduled} before payment`);
		}

		// Paid in time: the payment's transaction withdraws the timeout.
		yield* orderBus.dispatch({ _tag: "PayOrder", id: "order-1" });

		// The other is left alone, and cancelled when its time comes.
		yield* eventually(
			Effect.sync(() => cancelledOrders.length),
			(count) => count > 0,
		);
		// Past both deadlines, on every node: nothing more is cancelled.
		yield* Effect.sleep("1 second");

		const timedOut = [...cancelledOrders];

		yield* say(
			`    withdrawn: ${withdrawn.join()}; cancelled: ${timedOut.join()}`,
		);

		if (
			withdrawn.join() === "true" &&
			timedOut.length === 1 &&
			timedOut[0]?.startsWith("order-2 by node-")
		) {
			yield* say(
				"    paid order's timeout withdrawn; unpaid order cancelled once, by one node",
			);
		}

		yield* say("7. Housekeeping on every node");

		const bus = yield* Effect.service(Bus);

		// A request answered long ago: its key goes after the retention.
		yield* bus.dispatch(
			{ _tag: "Deposit", id: "alice", amount: 1n },
			{ idempotencyKey: "request-old" },
		);

		const oldKeyLeft = yield* eventually(
			hasKey("request-old"),
			(present) => !present,
		);

		// A recent one, retried: the repeat gets the first one's answer.
		const first = yield* bus.dispatch(
			{ _tag: "Deposit", id: "bob", amount: 1n },
			{ idempotencyKey: "request-recent" },
		);

		const repeat = yield* bus.dispatch(
			{ _tag: "Deposit", id: "bob", amount: 1n },
			{ idempotencyKey: "request-recent" },
		);

		// Every command and mail done, and none of them left behind.
		const rows = yield* eventually(
			queueRows,
			(counts) => Object.keys(counts).length === 0,
		);

		yield* say(
			`    old key ${oldKeyLeft ? "kept" : "pruned"}; recent key answered ${repeat} again`,
		);
		yield* say(
			`    queue rows: ${Object.keys(rows).length === 0 ? "none" : JSON.stringify(rows)}`,
		);

		yield* say("8. Why, read off the event at the end of a chain");

		// The bonus deposit is the process manager's answer, run by a worker:
		// it inherits the context of the opening it answers, untouched.
		yield* bus.dispatch(
			{ _tag: "OpenAccount", id: "grace", owner: "Grace" },
			{
				actor: "agent-7",
				context: {
					purpose: "onboarding",
					lawfulBasis: "contract",
					onBehalfOf: "customer-grace",
				},
			},
		);

		const reader = yield* makePgEventStoreReader();

		const chain = yield* eventually(
			reader.readStream("Account", "grace"),
			(events) => events.length === 2,
		);

		const bonus = eventMetadata(chain[1] ?? { metadata: null });

		yield* say(
			`    ${chain[1]?.eventType} by ${bonus.actor} for ${bonus.context.onBehalfOf}: ${bonus.context.purpose} (${bonus.context.lawfulBasis})`,
		);

		yield* eventually(
			Effect.sync(() => delivered.length),
			(count) => count > owners.length,
		);

		yield* say("9. A signup waits, sealed; its customer is forgotten first");

		const signups = yield* makeCommandQueue(signupOptions);
		const due = new Date(Date.now() + 1500);

		yield* signups.enqueue(
			{ _tag: "RegisterCustomer", id: "cus-heidi", name: "Heidi Hargreaves" },
			{ id: "signup:heidi", deliverAt: due },
		);
		yield* signups.enqueue(
			{ _tag: "RegisterCustomer", id: "cus-ivan", name: "Ivan Ivanovich" },
			{ id: "signup:ivan", deliverAt: due },
		);

		const waiting = yield* signupRows;

		// Recorded now, while both wait: a queued message is told by its
		// queue, its id and how it stands, and its sealed body is not read.
		const whileWaiting = yield* exportRecording({
			system: "bank-distributed",
			title: "While two signups wait",
			sources: [accountSource, orderSource],
			models: { Account: accountModel },
		});

		// In no table of the schema: the queue holds them sealed.
		const inClear =
			(yield* findPgValues(["Heidi Hargreaves", "Ivan Ivanovich"])).length > 0;

		// No source of this application is encrypted: the queue is.
		const erasure = yield* makePgErasure({
			sources: [],
			queues: { encrypted: true },
		});

		yield* erasure.forget("cus-heidi", {
			reason: "erasure request",
			actor: "dpo",
		});

		// Past the time both were due, on every node.
		yield* eventually(
			Effect.sync(() => signedUp.length),
			(count) => count > 0,
		);
		yield* Effect.sleep("1 second");

		const left = (yield* signupRows).map((row) => row.id);
		const verified = yield* erasure.verifyForgotten("cus-heidi");
		const heidiFound = yield* findPgValues(["Heidi Hargreaves"]);

		yield* say(
			`    ${waiting.length} waiting, ${inClear ? "a name in the clear" : "no name in the clear"}; signed up: ${signedUp.join()}; left of Heidi's: ${left.length === 0 && verified.remaining.length === 0 ? "nothing" : left.join()}`,
		);

		const signup = {
			waiting: waiting.length,
			inClear,
			left,
			remaining: verified.remaining.length,
			heidiFound,
		};

		// The run as a recording, read from the tables by the node that took
		// the requests: the log every node wrote, where each consumer stands,
		// and whatever the queues still hold, told by how it stands and never
		// by what it carries.
		const recording = yield* exportRecording({
			system: "bank-distributed",
			title: "An API and three workers",
			sources: [accountSource, orderSource],
			models: { Account: accountModel },
		});

		for (const each of [whileWaiting, recording]) {
			expectMasked(each, [
				...owners.map((owner) => `"${owner}"`),
				"Heidi Hargreaves",
				"Ivan Ivanovich",
			]);
		}

		publishBundle(
			"bank-distributed",
			describeBank({
				name: "bank-distributed",
				decisions: recordingDecisions(recording),
			}),
			[whileWaiting, recording],
		);

		const inspected = {
			consumers: recording.entries
				.flatMap((entry) => (entry.kind === "consumer" ? [entry.name] : []))
				.toSorted(),
			orders: recordedEvents(recording).filter(
				(event) => event.aggregateType === "Order",
			).length,
			scheduled: whileWaiting.entries
				.flatMap((entry) =>
					entry.kind === "message" && entry.state === "scheduled"
						? [entry.id]
						: [],
				)
				.toSorted()
				.join(),
		};

		return {
			resumed,
			first,
			repeat,
			rows,
			timedOut,
			bonus,
			signup,
			inspected,
		};
	}),
);

await Promise.all(workers.map((runtime) => runtime.dispose()));
await api.dispose();

const dispatches = dispatchCount();

// 6 opened + 6 bonuses + 12 deposits + 1 transfer, each exactly once, the
// two keyed deposits of housekeeping, the repeat not counted, and the last
// opening with its bonus.
if (
	result.inspected.consumers.length !== 6 ||
	result.inspected.orders !== 4 ||
	result.inspected.scheduled !== "signup:heidi,signup:ivan"
) {
	throw new Error(`Unexpected recording: ${JSON.stringify(result.inspected)}`);
}

if (
	dispatches !== 29 ||
	result.resumed.map((row) => row.balance).join() !== "6,26,16,16,16,16" ||
	delivered.toSorted().join() !== [...owners, "Grace"].join() ||
	result.first !== "bob" ||
	result.repeat !== "bob" ||
	Object.keys(result.rows).length > 0 ||
	withdrawn.join() !== "true" ||
	result.timedOut.length !== 1 ||
	!result.timedOut[0]?.startsWith("order-2 by node-") ||
	result.bonus.actor !== "agent-7" ||
	result.bonus.context.purpose !== "onboarding" ||
	result.bonus.context.onBehalfOf !== "customer-grace" ||
	result.signup.waiting !== 2 ||
	result.signup.inClear ||
	signedUp.join() !== "Ivan Ivanovich" ||
	result.signup.left.length > 0 ||
	result.signup.remaining > 0 ||
	result.signup.heidiFound.length > 0
) {
	throw new Error(
		`Unexpected outcome: ${dispatches} dispatches, ${formatBalances(result.resumed)}, mail to ${delivered.join()}, queue rows ${JSON.stringify(result.rows)}, timeouts withdrawn ${withdrawn.join()}, orders cancelled ${result.timedOut.join()}, bonus metadata ${JSON.stringify(result.bonus)}, signups ${signedUp.join()} ${JSON.stringify(result.signup)}`,
	);
}
