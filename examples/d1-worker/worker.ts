/**
 * The bank as a Cloudflare Worker on D1. `main.ts` beside this file runs it
 * locally; `wrangler.toml` deploys it.
 *
 * D1 has no transaction to hold open: its unit of work is a batch of
 * statements that commit together. So a dispatch reads first, decides, and
 * then commits the events, and whatever else must be consistent with them,
 * as one batch. The domain is the same file the other examples use.
 */
import {
	CommandBus,
	checkPolicy,
	definePolicy,
	defineProjection,
	emptyMetadata,
	on,
	personal,
	statementEventHandler,
} from "@lemol/framework/core";
import {
	type D1DatabaseLike,
	installD1EventStore,
	layerD1,
	makeD1TaggedEventStore,
} from "@lemol/framework/eventstore-d1";
import {
	type AsyncSQLiteRepository,
	SqliteAsyncDatabase,
	makeAsyncSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { makeBatchCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import {
	SubjectKeys,
	encrypted,
	layerLocalKeyWrap,
} from "@lemol/framework/privacy";
import {
	installSqliteAsyncSubjectKeys,
	layerSqliteAsyncSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import {
	execute,
	makeSqliteBatchProjector,
} from "@lemol/framework/utils-sqlite";
import { Config, Context, Effect, Layer, Redacted, Schema } from "effect";
import {
	BALANCES_TABLE_SQL,
	type BalanceRow,
	balances,
} from "../bank/balances-sqlite";
import {
	type Account,
	type AccountCommand,
	type AccountError,
	type AccountEvent,
	AccountOpened,
	accountRepositoryConfig,
	accountWorkflows,
} from "../bank/domain";
import { describeBank } from "../bank/inspect";
import { campusSource, register } from "../campus/domain";

export interface Env {
	/** The D1 binding, as `wrangler.toml` names it. */
	readonly DB: D1DatabaseLike;
	/** Base64-encoded 32-byte master key for wrapping per-subject keys. */
	readonly MASTER_KEY: string;
}

const customerName = personal(Schema.String, { category: "name", erased: "" });

const CustomerRegistered = Schema.TaggedStruct("CustomerRegistered", {
	id: Schema.String,
	name: customerName,
});

type CustomerEvent = Schema.Schema.Type<typeof CustomerRegistered>;

const CustomerState = Schema.toCodecJson(
	Schema.Struct({ id: Schema.String, name: customerName }),
);

type Customer = Schema.Schema.Type<typeof CustomerState>;

const customerSource = {
	aggregateType: "Customer",
	events: Schema.toCodecJson(CustomerRegistered),
	schemaVersion: 1,
	subject: "id",
	protect: encrypted(),
} as const;

type CustomerRepository = AsyncSQLiteRepository<
	string,
	Customer,
	CustomerEvent
>;

const CustomerRepository = Context.Service<CustomerRepository>(
	"examples/CustomerRepository",
);

const directory = defineProjection({
	name: "customer-directory",
	on: [
		on(
			customerSource,
			{
				CustomerRegistered: (event) =>
					execute(
						"INSERT INTO customer_directory (id, name) VALUES (?, ?) ON CONFLICT(id) DO UPDATE SET name = excluded.name",
						event.id,
						event.name,
					),
			},
			{ erased: "skip" },
		),
	],
	// Reached at a subject's `SubjectForgotten` marker, in log order.
	forget: (subject) =>
		execute("DELETE FROM customer_directory WHERE id = ?", subject),
	reset: execute("DELETE FROM customer_directory"),
});

type AccountRepository = AsyncSQLiteRepository<string, Account, AccountEvent>;

const AccountRepository = Context.Service<AccountRepository>(
	"examples/AccountRepository",
);

const Bus = CommandBus<AccountCommand, AccountError>();

const BusLive = makeBatchCommandBusLayer<
	AccountCommand,
	AccountError,
	AccountRepository
>({
	workflows: accountWorkflows(AccountRepository),
	// In the batch with the events: a directory of owners that is never behind.
	statementHandlers: [
		statementEventHandler(AccountOpened, "AccountOpened", (event) =>
			Effect.succeed([
				{
					sql: "INSERT INTO account_owners (owner, id) VALUES (?, ?)",
					params: [event.owner, event.id],
				},
			]),
		),
	],
});

const checkExamplePolicy = () => {
	const policy = definePolicy({
		categories: { name: { protection: "encrypted" } },
	});

	Effect.runSync(
		checkPolicy(policy, {
			sources: [{ ...customerSource, snapshots: { codec: CustomerState } }],
		}),
	);
};

const app = (env: Env) => {
	checkExamplePolicy();

	const wrap = layerLocalKeyWrap(
		Config.succeed(Redacted.make(env.MASTER_KEY)),
		"master",
	).pipe(Layer.orDie);

	const keys = layerSqliteAsyncSubjectKeys().pipe(Layer.provide(wrap));

	const customers = Layer.effect(
		CustomerRepository,
		makeAsyncSQLiteRepository({
			...customerSource,
			tableName: "events",
			initial: (id: string) => ({ id, name: "" }),
			evolve: (_state, event) => ({ id: event.id, name: event.name }),
			snapshots: {
				tableName: "customer_snapshots",
				codec: CustomerState,
				schemaVersion: 1,
				every: 1,
			},
		}),
	);

	return Layer.merge(BusLive, customers).pipe(
		Layer.provideMerge(keys),
		Layer.provideMerge(
			Layer.effect(
				AccountRepository,
				makeAsyncSQLiteRepository({
					...accountRepositoryConfig,
					tableName: "events",
				}),
			),
		),
		Layer.provideMerge(layerD1(env.DB)),
	);
};

/**
 * The balances follow the log behind a checkpoint. Any number of requests may
 * catch up at once: a batch built from a checkpoint that has since moved is
 * refused whole, so each event is applied exactly once.
 */
const catchUp = Effect.flatMap(
	makeSqliteBatchProjector(balances),
	(projector) => projector.catchUp,
);

const install = Effect.andThen(
	installD1EventStore({
		snapshotTables: ["customer_snapshots"],
		statements: [
			BALANCES_TABLE_SQL,
			"CREATE TABLE IF NOT EXISTS account_owners (owner TEXT PRIMARY KEY, id TEXT NOT NULL)",
			"CREATE TABLE IF NOT EXISTS customer_directory (id TEXT PRIMARY KEY, name TEXT NOT NULL)",
		],
	}),
	installSqliteAsyncSubjectKeys(),
);

const json = (body: unknown, status = 200) =>
	new Response(JSON.stringify(body), {
		status,
		headers: { "content-type": "application/json" },
	});

const commandOf = (
	path: string,
	body: Record<string, unknown>,
): AccountCommand | undefined => {
	const amount = BigInt(Number(body.amount ?? 0));

	switch (path) {
		case "/open":
			return {
				_tag: "OpenAccount",
				id: String(body.id),
				owner: String(body.owner),
			};
		case "/deposit":
			return { _tag: "Deposit", id: String(body.id), amount };
		case "/withdraw":
			return { _tag: "Withdraw", id: String(body.id), amount };
		case "/transfer":
			return {
				_tag: "Transfer",
				from: String(body.from),
				to: String(body.to),
				amount,
			};
		default:
			return undefined;
	}
};

const handle = Effect.fnUntraced(function* (request: Request) {
	const { pathname } = new URL(request.url);
	const db = yield* Effect.service(SqliteAsyncDatabase);

	// Cheap and idempotent. A real deployment keeps its schema in
	// `wrangler d1 migrations` instead: see `makeD1EventStoreSchemaSql`.
	yield* install;

	if (request.method === "GET" && pathname === "/description") {
		// What this worker declares, as JSON: read from its definitions, with
		// no store asked.
		return json(
			describeBank({
				name: "bank-d1",
				sources: [
					{ ...customerSource, snapshots: { codec: CustomerState } },
					campusSource,
				],
			}),
		);
	}

	if (request.method === "GET" && pathname === "/balances") {
		// Read your writes: apply whatever the log has that the model lacks.
		yield* catchUp;

		return json(
			yield* Effect.promise(() =>
				db.all<BalanceRow>(
					"SELECT id, owner, balance, movements FROM account_balances ORDER BY id",
				),
			),
		);
	}

	if (request.method === "GET" && pathname === "/owners") {
		return json(
			yield* Effect.promise(() =>
				db.all("SELECT owner, id FROM account_owners ORDER BY owner"),
			),
		);
	}

	if (request.method === "POST" && pathname === "/rebuild") {
		const projector = yield* makeSqliteBatchProjector(balances);

		return json({ replayed: yield* projector.rebuild });
	}

	if (request.method === "POST" && pathname === "/customers") {
		const body = (yield* Effect.promise(() => request.json())) as Record<
			string,
			unknown
		>;

		const id = String(body.id);
		const name = String(body.name);
		const customers = yield* Effect.service(CustomerRepository);

		yield* customers.save(
			id,
			0,
			[{ _tag: "CustomerRegistered", id, name }],
			emptyMetadata,
		);
		yield* customers.load(id);

		return json({ ok: true, id }, 201);
	}

	if (request.method === "GET" && pathname === "/customers-stored") {
		const events = yield* Effect.promise(() =>
			db.all<{ aggregate_id: string; payload: string }>(
				"SELECT aggregate_id, payload FROM events WHERE aggregate_type = 'Customer' ORDER BY aggregate_id",
			),
		);

		const snapshots = yield* Effect.promise(() =>
			db.all<{ aggregate_id: string; payload: string }>(
				"SELECT aggregate_id, payload FROM customer_snapshots ORDER BY aggregate_id",
			),
		);

		return json({ events, snapshots });
	}

	if (request.method === "GET" && pathname.startsWith("/customers/")) {
		const id = pathname.slice("/customers/".length);
		const customers = yield* Effect.service(CustomerRepository);
		const loaded = yield* customers.load(id);

		return json({
			id: loaded.id,
			version: loaded.version,
			name: loaded.state.name,
		});
	}

	if (
		request.method === "POST" &&
		pathname.startsWith("/customers/") &&
		pathname.endsWith("/forget")
	) {
		const id = pathname.slice("/customers/".length, -"/forget".length);
		const keys = yield* Effect.service(SubjectKeys);

		yield* keys.destroy(id);

		return json({ ok: true });
	}

	if (request.method === "GET" && pathname === "/directory") {
		const projector = yield* makeSqliteBatchProjector(directory);

		yield* projector.catchUp;

		return json(
			yield* Effect.promise(() =>
				db.all<{ id: string; name: string }>(
					"SELECT id, name FROM customer_directory ORDER BY id",
				),
			),
		);
	}

	if (request.method === "POST" && pathname === "/directory/rebuild") {
		const projector = yield* makeSqliteBatchProjector(directory);

		yield* projector.rebuild;

		return json(
			yield* Effect.promise(() =>
				db.all<{ id: string; name: string }>(
					"SELECT id, name FROM customer_directory ORDER BY id",
				),
			),
		);
	}

	// A username with no aggregate to own it: the same campus decision the
	// SQLite example keeps, with the condition traveling as guard statements
	// of the batch. Two concurrent requests for one name commit exactly one
	// batch; the loser is told to retry.
	if (request.method === "POST" && pathname === "/register") {
		const body = (yield* Effect.promise(() => request.json())) as Record<
			string,
			unknown
		>;

		const store = yield* makeD1TaggedEventStore(campusSource);

		return yield* register(store, String(body.id), String(body.username)).pipe(
			Effect.map(() => json({ ok: true }, 201)),
			Effect.catch((error) =>
				Effect.succeed(
					json(
						{ error: error._tag },
						error._tag === "AppendConditionFailed"
							? 409
							: error._tag === "StorageError"
								? 500
								: 422,
					),
				),
			),
		);
	}

	const command =
		request.method === "POST"
			? commandOf(
					pathname,
					(yield* Effect.promise(() => request.json())) as Record<
						string,
						unknown
					>,
				)
			: undefined;

	if (command === undefined) return json({ error: "NotFound" }, 404);

	const bus = yield* Effect.service(Bus);

	return yield* bus.dispatch(command).pipe(
		Effect.map((id) => json({ ok: true, id }, 201)),
		// A refusal by the domain, a conflict with another writer, or a failure
		// of the store: each is a value here, with a tag to tell them apart.
		Effect.catch((error) =>
			Effect.succeed(
				json(
					{ error: error._tag },
					error._tag === "ConcurrencyConflict"
						? 409
						: error._tag === "StorageError"
							? 500
							: 422,
				),
			),
		),
	);
});

export default {
	fetch: (request: Request, env: Env): Promise<Response> =>
		Effect.runPromise(
			handle(request).pipe(
				Effect.catch((error) =>
					Effect.succeed(json({ error: error._tag }, 500)),
				),
				Effect.provide(app(env)),
			),
		),

	/** A cron trigger keeps the read model fresh between requests. */
	scheduled: (_controller: unknown, env: Env): Promise<void> => {
		checkExamplePolicy();

		return Effect.runPromise(
			Effect.andThen(install, catchUp).pipe(
				Effect.asVoid,
				Effect.provide(layerD1(env.DB)),
			),
		);
	},
};
