/**
 * The bank as a Cloudflare Worker on D1. `main.ts` beside this file runs it
 * locally; `wrangler.toml` deploys it.
 *
 * D1 has no transaction to hold open: its unit of work is a batch of
 * statements that commit together. So a dispatch reads first, decides, and
 * then commits the events, and whatever else must be consistent with them,
 * as one batch. The domain is the same file the other examples use.
 */
import { CommandBus, statementEventHandler } from "@lemol/framework/core";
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
import { makeSqliteBatchProjector } from "@lemol/framework/utils-sqlite";
import { Context, Effect, Layer } from "effect";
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
import { campusSource, register } from "../campus/domain";

export interface Env {
	/** The D1 binding, as `wrangler.toml` names it. */
	readonly DB: D1DatabaseLike;
}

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

const app = (env: Env) =>
	BusLive.pipe(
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

/**
 * The balances follow the log behind a checkpoint. Any number of requests may
 * catch up at once: a batch built from a checkpoint that has since moved is
 * refused whole, so each event is applied exactly once.
 */
const catchUp = Effect.flatMap(
	makeSqliteBatchProjector(balances),
	(projector) => projector.catchUp,
);

const install = installD1EventStore({
	statements: [
		BALANCES_TABLE_SQL,
		"CREATE TABLE IF NOT EXISTS account_owners (owner TEXT PRIMARY KEY, id TEXT NOT NULL)",
	],
});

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
	scheduled: (_controller: unknown, env: Env): Promise<void> =>
		Effect.runPromise(
			Effect.andThen(install, catchUp).pipe(
				Effect.asVoid,
				Effect.provide(layerD1(env.DB)),
			),
		),
};
