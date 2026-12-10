import { CommandBus, defineProjection, on } from "@lemol/framework/core";
import {
	installDurableObjectEventStore,
	layerDurableObject,
} from "@lemol/framework/eventstore-do";
import {
	type SQLiteRepository,
	SqliteDatabase,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { makeCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import {
	execute,
	makeSqliteProjector,
	query,
} from "@lemol/framework/utils-sqlite";
/**
 * The bank as a Cloudflare Durable Object. `main.ts` beside this file runs it
 * locally on Miniflare; `wrangler.toml` deploys it.
 *
 * Unlike D1, a SQLite-backed Durable Object has synchronous `sql.exec` and
 * `transactionSync`, so it fits `SqliteDatabase` directly. The synchronous
 * repository, the monolith command bus, and `makeSqliteProjector` run here
 * unchanged — including projection handlers that read before they write, and
 * one object per branch of the bank.
 */
import { DurableObject } from "cloudflare:workers";
import { Context, Effect, Layer } from "effect";
import {
	type Account,
	type AccountCommand,
	type AccountError,
	type AccountEvent,
	accountRepositoryConfig,
	accountSource,
	accountWorkflows,
} from "../bank/domain";

interface DurableObjectStubLike {
	readonly fetch: (request: Request) => Promise<Response>;
}

interface DurableObjectNamespaceLike {
	readonly idFromName: (name: string) => unknown;
	readonly get: (id: unknown) => DurableObjectStubLike;
}

export interface Env {
	/** The Durable Object binding, as `wrangler.toml` names it. */
	readonly BANK: DurableObjectNamespaceLike;
}

const SUMMARY_TABLE_SQL = `CREATE TABLE IF NOT EXISTS account_summary (
  id TEXT PRIMARY KEY,
  owner TEXT NOT NULL,
  balance TEXT NOT NULL,
  peak_balance TEXT NOT NULL,
  movements INTEGER NOT NULL DEFAULT 0
)`;

export interface SummaryRow {
	readonly id: string;
	readonly owner: string;
	readonly balance: string;
	readonly peak_balance: string;
	readonly movements: number;
}

/**
 * An inline read model whose handlers read the current row before writing the
 * next one — what D1's batch-only projector cannot do. Balances are kept as
 * decimal `TEXT` and computed with `bigint` so amounts beyond
 * `Number.MAX_SAFE_INTEGER` stay exact.
 */
const accountSummary = defineProjection({
	name: "account_summary",
	on: [
		on(accountSource, {
			AccountOpened: (event) =>
				execute(
					"INSERT INTO account_summary (id, owner, balance, peak_balance, movements) VALUES (?, ?, '0', '0', 0)",
					event.id,
					event.owner,
				),
			Deposited: (event) =>
				Effect.gen(function* () {
					const rows = yield* query<{
						readonly balance: string;
						readonly peak_balance: string;
						readonly movements: number;
					}>(
						"SELECT balance, peak_balance, movements FROM account_summary WHERE id = ?",
						event.id,
					);

					const current = rows[0];

					if (current === undefined) return;

					const nextBalance = BigInt(current.balance) + event.amount;
					const currentPeak = BigInt(current.peak_balance);
					const nextPeak =
						nextBalance > currentPeak ? nextBalance : currentPeak;

					yield* execute(
						"UPDATE account_summary SET balance = ?, peak_balance = ?, movements = ? WHERE id = ?",
						nextBalance.toString(),
						nextPeak.toString(),
						current.movements + 1,
						event.id,
					);
				}),
			Withdrawn: (event) =>
				Effect.gen(function* () {
					const rows = yield* query<{
						readonly balance: string;
						readonly movements: number;
					}>(
						"SELECT balance, movements FROM account_summary WHERE id = ?",
						event.id,
					);

					const current = rows[0];

					if (current === undefined) return;

					const nextBalance = BigInt(current.balance) - event.amount;

					yield* execute(
						"UPDATE account_summary SET balance = ?, movements = ? WHERE id = ?",
						nextBalance.toString(),
						current.movements + 1,
						event.id,
					);
				}),
		}),
	],
	forget: (subject) =>
		execute("DELETE FROM account_summary WHERE id = ?", subject),
	reset: execute("DELETE FROM account_summary"),
});

type AccountRepository = SQLiteRepository<string, Account, AccountEvent>;

const AccountRepository = Context.Service<AccountRepository>(
	"examples/do-worker/AccountRepository",
);

const AccountRepositoryLive = Layer.effect(
	AccountRepository,
	makeSQLiteRepository({
		...accountRepositoryConfig,
		tableName: "events",
	}),
);

const Bus = CommandBus<AccountCommand, AccountError>();

const BusLive = Layer.unwrap(
	Effect.gen(function* () {
		const projector = yield* makeSqliteProjector(accountSummary);

		return makeCommandBusLayer<
			AccountCommand,
			AccountError,
			AccountRepository | SqliteDatabase
		>({
			workflows: accountWorkflows(AccountRepository),
			// Inline in the dispatch's transaction: reads and writes commit
			// with the events, or roll back with them.
			transactionalListeners: [projector.inline],
		});
	}),
);

const install = installDurableObjectEventStore({
	statements: [SUMMARY_TABLE_SQL],
});

const json = (body: unknown, status = 200) =>
	new Response(JSON.stringify(body), {
		status,
		headers: { "content-type": "application/json" },
	});

const parseAmount = (value: unknown): bigint | undefined => {
	if (typeof value === "bigint") return value;

	if (typeof value === "number") {
		return Number.isSafeInteger(value) ? BigInt(value) : undefined;
	}

	if (typeof value === "string" && /^-?\d+$/.test(value)) {
		return BigInt(value);
	}

	return undefined;
};

type ParsedCommand =
	| { readonly ok: true; readonly command: AccountCommand }
	| { readonly ok: false; readonly status: number; readonly error: string };

const commandOf = (
	path: string,
	body: Record<string, unknown>,
): ParsedCommand => {
	switch (path) {
		case "/open":
			return {
				ok: true,
				command: {
					_tag: "OpenAccount",
					id: String(body.id),
					owner: String(body.owner),
				},
			};
		case "/deposit": {
			const amount = parseAmount(body.amount);

			if (amount === undefined) {
				return { ok: false, status: 400, error: "InvalidAmount" };
			}

			return {
				ok: true,
				command: { _tag: "Deposit", id: String(body.id), amount },
			};
		}
		case "/withdraw": {
			const amount = parseAmount(body.amount);

			if (amount === undefined) {
				return { ok: false, status: 400, error: "InvalidAmount" };
			}

			return {
				ok: true,
				command: { _tag: "Withdraw", id: String(body.id), amount },
			};
		}
		case "/transfer": {
			const amount = parseAmount(body.amount);

			if (amount === undefined) {
				return { ok: false, status: 400, error: "InvalidAmount" };
			}

			return {
				ok: true,
				command: {
					_tag: "Transfer",
					from: String(body.from),
					to: String(body.to),
					amount,
				},
			};
		}
		default:
			return { ok: false, status: 404, error: "NotFound" };
	}
};

const handle = Effect.fnUntraced(function* (request: Request) {
	const { pathname } = new URL(request.url);

	if (request.method === "GET" && pathname === "/summary") {
		const rows = yield* query<SummaryRow>(
			"SELECT id, owner, balance, peak_balance, movements FROM account_summary ORDER BY id",
		);

		return json(rows);
	}

	if (request.method === "POST" && pathname === "/rebuild") {
		const projector = yield* makeSqliteProjector(accountSummary);

		return json({ replayed: yield* projector.rebuild });
	}

	if (request.method !== "POST") return json({ error: "NotFound" }, 404);

	const parsed = commandOf(
		pathname,
		(yield* Effect.promise(() => request.json())) as Record<string, unknown>,
	);

	if (!parsed.ok) return json({ error: parsed.error }, parsed.status);

	const bus = yield* Effect.service(Bus);

	return yield* bus.dispatch(parsed.command).pipe(
		Effect.map((id) => json({ ok: true, id }, 201)),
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

export class Bank extends DurableObject<Env> {
	// The synchronous bus and the projector that reads, as on a SQLite file.
	readonly app = BusLive.pipe(
		Layer.provideMerge(AccountRepositoryLive),
		Layer.provideMerge(Layer.effectDiscard(install)),
		Layer.provideMerge(layerDurableObject(this.ctx.storage)),
	);

	fetch(request: Request): Promise<Response> {
		return Effect.runPromise(
			handle(request).pipe(
				Effect.catch((error) =>
					Effect.succeed(json({ error: error._tag }, 500)),
				),
				Effect.provide(this.app),
			),
		);
	}
}

export default {
	fetch(request: Request, env: Env): Promise<Response> {
		const url = new URL(request.url);
		const match = url.pathname.match(/^\/branches\/([^/]+)(\/.*)$/);

		if (match === null) {
			return Promise.resolve(json({ error: "NotFound" }, 404));
		}

		const [, branch = "default", rest = "/"] = match;

		if (rest.startsWith("//")) {
			return Promise.resolve(json({ error: "NotFound" }, 404));
		}

		const stub = env.BANK.get(env.BANK.idFromName(branch));
		const forwarded = new URL(url.toString());

		forwarded.pathname = rest;

		return stub.fetch(new Request(forwarded.toString(), request));
	},
};
