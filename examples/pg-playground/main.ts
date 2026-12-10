/**
 * A playground on Postgres: orders, and the timeout that cancels an unpaid
 * one, with the process manager stepped by hand.
 *
 *   bun examples/pg-playground/main.ts
 *   INSPECT_SERVE=4703 bun examples/pg-playground/main.ts
 *
 * Shows: `inspectHandler` given actions over a process manager. An order
 * placed is answered with its own cancellation, due later and named by the
 * order so that a payment can withdraw it. Here nothing runs the process
 * manager: an action steps it, one event at a time, and what it scheduled
 * can be read in the queue before a worker takes it. The workers run on
 * their own, as in any node, and pausing the process manager stops it for
 * every node until it is resumed.
 *
 * With `INSPECT_SERVE` set to a port it stays up, and an order has longer to
 * be paid:
 *
 *   INSPECT_LIVE=http://localhost:4703/_inspect bun --cwd apps/inspector dev
 */
import type { AnyRepository } from "@lemol/framework/core";
import {
	layerCommandWorkers,
	layerPgQueues,
	makeCommandQueue,
	makeProcessManager,
	processCommandId,
	react,
} from "@lemol/framework/distributed-pg";
import {
	type PgRepository,
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	type ActionOutcome,
	type Recording,
	decodeActionOutcome,
	decodeActions,
	defineSimpleAction,
	describeSystem,
	dispatchAction,
	inspectHandler,
	recordedEvents,
} from "@lemol/framework/inspect";
import { exportRecording } from "@lemol/framework/inspect-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import { installPgSubscriptions } from "@lemol/framework/utils-pg";
import { Context, Effect, Layer, ManagedRuntime, Schema } from "effect";
import { say } from "../bank/domain";
import { layerSchema, resetSchema } from "../bank/pg";
import {
	type Order,
	OrderCommand,
	type OrderError,
	type OrderEvent,
	OrderPaid,
	orderRepositoryConfig,
	orderSource,
	orderWorkflows,
} from "../pg-distributed/orders";

const SCHEMA = "example_pg_playground";
const port = Number(process.env.INSPECT_SERVE) || 0;

/**
 * How long an order may stay unpaid. Short while this file plays through
 * its own orders; longer afterwards, when someone is there to pay one.
 */
let timeout: "1 second" | "30 seconds" = "1 second";

type OrderRepository = PgRepository<string, Order, OrderEvent>;

const OrderRepository = Context.Service<OrderRepository>(
	"examples/OrderRepository",
);

const OrderBus = PgCommandBus<OrderCommand, OrderError>("OrderBus");
const queueOptions = { name: "orders", commands: OrderCommand };
const UNPAID = "unpaid-orders";

/** The name the timeout of an order goes by, to withdraw it. */
const unpaidTimeout = (orderId: string) => processCommandId(UNPAID, orderId);

const Orders = Layer.unwrap(
	Effect.gen(function* () {
		const orders = yield* makeCommandQueue(queueOptions);

		return makePgCommandBusLayer<OrderCommand, OrderError, OrderRepository>(
			{
				workflows: orderWorkflows(OrderRepository),
				// Paid in time: the timeout is withdrawn in the payment's
				// transaction, so one never stands without the other.
				transactionalListeners: [
					(events) =>
						Effect.forEach(
							events.filter(Schema.is(OrderPaid)),
							(event) => orders.cancel(unpaidTimeout(event.id)),
							{ discard: true },
						),
				],
			},
			"OrderBus",
		);
	}),
);

const Node = Orders.pipe(
	Layer.provideMerge(
		Layer.effect(
			OrderRepository,
			makePgRepository<string, Order, OrderEvent>(orderRepositoryConfig),
		),
	),
	Layer.provideMerge(Layer.orDie(layerPgQueues({ pollInterval: "50 millis" }))),
	Layer.provideMerge(Layer.orDie(layerSchema(SCHEMA))),
);

await Effect.runPromise(resetSchema(SCHEMA));

// Before the node is built: its workers start as it is, and would find no
// table to read.
const installer = ManagedRuntime.make(Layer.orDie(layerSchema(SCHEMA)));

await installer.runPromise(
	Effect.gen(function* () {
		yield* installPgEventStore();
		yield* installPgCommandBus();
		yield* installPgSubscriptions();
	}),
);
await installer.dispose();

// The workers run in the background, as on any node. The process manager is
// not among them: this playground steps it.
const app = ManagedRuntime.make(
	Layer.orDie(
		Layer.provideMerge(layerCommandWorkers(queueOptions, OrderBus), Node),
	),
);

// An order placed is answered with its own cancellation, due later.
const unpaidOrders = react<OrderEvent, OrderCommand>(orderSource, {
	OrderPlaced: (event) => [
		{
			command: {
				_tag: "CancelOrder",
				id: event.id,
				reason: "unpaid",
			} as const,
			after: timeout,
			id: event.id,
		},
	],
});

const manager = await app.runPromise(
	Effect.gen(function* () {
		return yield* makeProcessManager<OrderCommand>({
			name: UNPAID,
			queue: yield* makeCommandQueue(queueOptions),
			on: [unpaidOrders],
		});
	}),
);

const actions = {
	dispatch: dispatchAction({
		commands: OrderCommand,
		dispatch: (command) =>
			Effect.gen(function* () {
				const bus = yield* Effect.service(OrderBus);

				yield* bus.dispatch(command);

				return { accepted: true };
			}),
	}),
	react: defineSimpleAction({
		label: "Step the process manager one event",
		about: `${UNPAID} takes the next event and stops. An order placed is answered with its cancellation, due 30 seconds later and held in the queue until then.`,
		run: manager.step(1),
	}),
	pause: defineSimpleAction({
		label: "Pause the process manager",
		about:
			"Kept with its checkpoint: it stops on every node, and a step handles nothing.",
		run: Effect.as(manager.pause, { paused: true }),
	}),
	resume: defineSimpleAction({
		label: "Resume the process manager",
		run: Effect.as(manager.resume, { paused: false }),
	}),
};

const Described = Context.Service<AnyRepository<string, Order, OrderEvent>>(
	"examples/DescribedOrders",
);

const inspect = inspectHandler(
	{
		description: describeSystem({
			name: "orders",
			sources: [orderSource],
			workflows: orderWorkflows(Described),
			processes: [
				{
					name: UNPAID,
					reactions: [unpaidOrders],
					issues: ["CancelOrder"],
				},
			],
		}),
		recording: Effect.suspend(() =>
			exportRecording({
				system: "orders",
				title: "Orders, to play with",
				sources: [orderSource],
				consumers: { [UNPAID]: "process" },
			}),
		),
	},
	app,
	{ basePath: "/_inspect", actions },
);

const tell = (line: string) => Effect.runPromise(say(line));

const server = Bun.serve({
	port,
	// Whoever reaches this may ask for every action: it listens on this
	// machine only.
	hostname: "127.0.0.1",
	fetch: (request) =>
		new URL(request.url).pathname.startsWith("/_inspect/")
			? inspect(request)
			: new Response("the application's own routes", { status: 404 }),
});

const at = (path: string) => `http://127.0.0.1:${server.port}/_inspect${path}`;

const ask = async (name: string, body: object = {}): Promise<ActionOutcome> =>
	decodeActionOutcome(
		await (
			await fetch(at(`/actions/${name}`), {
				method: "POST",
				headers: { "content-type": "application/json" },
				body: JSON.stringify(body),
			})
		).json(),
	);

const resultOf = (outcome: ActionOutcome) =>
	outcome.status === "done" ? (outcome.result as Record<string, unknown>) : {};

const recordingNow = async () =>
	(await (await fetch(at("/recording"))).json()) as Recording;

/** The orders queue as a recording tells it: each message and how it stands. */
const queued = async () =>
	(await recordingNow()).entries.flatMap((entry) =>
		entry.kind === "message" && entry.queue === "orders" ? [entry.state] : [],
	);

const typesStored = async () =>
	recordedEvents(await recordingNow()).map((event) => event.type);

/** Asks again until it is so, for as long as a timeout may take. */
const until = async <A>(
	read: () => Promise<A>,
	done: (value: A) => boolean,
) => {
	const deadline = Date.now() + 20_000;

	while (true) {
		const value = await read();

		if (done(value) || Date.now() > deadline) return value;

		await new Promise((resolve) => setTimeout(resolve, 50));
	}
};

const offered = decodeActions(await (await fetch(at("/actions"))).json());

await tell(
	`1. What may be done here: ${offered.actions.map((each) => each.name).join(", ")}`,
);

await tell("2. Two orders placed; nothing has reacted yet");

await ask("dispatch", { input: { _tag: "PlaceOrder", id: "order-1" } });
await ask("dispatch", { input: { _tag: "PlaceOrder", id: "order-2" } });

const again = await ask("dispatch", {
	input: { _tag: "PlaceOrder", id: "order-1" },
});

const before = await queued();

await tell(
	`    placed again: ${again.status === "refused" ? again.error : again.status}; the queue holds ${before.length}`,
);

await tell("3. The process manager, one event at a time");

// An event is handled once it is final: another transaction still open
// anywhere in the database holds that back, and a step then finds nothing
// yet. So a step is asked again until it has taken its event.
const stepped = () =>
	until(
		() => ask("react"),
		(asked) => resultOf(asked).status === "processed",
	);

const first = await stepped();
const afterOne = await queued();
const second = await stepped();
const afterTwo = await queued();
const idle = await ask("react");

await tell(
	`    a step: ${String(resultOf(first).status)}, ${afterOne.length} timeout waiting; another: ${afterTwo.length}; a third: ${String(resultOf(idle).status)}`,
);

await tell("4. One paid in time, one left: withdrawn, and cancelled when due");

await ask("dispatch", { input: { _tag: "PayOrder", id: "order-1" } });

const stored = await until(typesStored, (types) =>
	types.includes("OrderCancelled"),
);

await tell(`    the log: ${stored.join(", ")}`);

await tell("5. Paused, it handles nothing; resumed, it goes on");

await ask("pause");
await ask("dispatch", { input: { _tag: "PlaceOrder", id: "order-3" } });

const whilePaused = await ask("react");

await ask("resume");

const resumed = await stepped();

await tell(
	`    paused: ${String(resultOf(whilePaused).status)}; resumed: ${String(resultOf(resumed).status)}`,
);

const last = await recordingNow();

const outcome = {
	offered: offered.actions.length,
	again: again.status === "refused" ? again.error : again.status,
	steps: `${String(resultOf(first).status)},${String(resultOf(second).status)},${String(resultOf(idle).status)}`,
	queue: `${before.length},${afterOne.length},${afterTwo.length}`,
	stored: stored.join(),
	paused: `${String(resultOf(whilePaused).status)},${String(resultOf(resumed).status)}`,
	consumer: last.entries.some(
		(entry) => entry.kind === "consumer" && entry.name === UNPAID,
	),
};

if (
	outcome.offered !== 4 ||
	outcome.again !== "OrderNotPlaced" ||
	outcome.steps !== "processed,processed,idle" ||
	outcome.queue !== "0,1,2" ||
	outcome.stored !== "OrderPlaced,OrderPlaced,OrderPaid,OrderCancelled" ||
	outcome.paused !== "paused,processed" ||
	!outcome.consumer
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(outcome)}`);
}

await tell(
	"played with: a process manager stepped by hand, its workers left to run",
);

if (port === 0) {
	await server.stop(true);
	await app.dispose();
} else {
	timeout = "30 seconds";
	await tell(`acting on: ${at("/actions")} (Ctrl-C stops it)`);
}
