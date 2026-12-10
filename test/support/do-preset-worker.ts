/**
 * A Durable Object that builds a repository under `layerPrivacy(gdpr())` on
 * its own storage, for `test/eventstore-do/preset.test.ts`. It runs with
 * `nodejs_compat`, as a worker that encrypts synchronously does.
 */
import { PolicyViolation } from "@lemol/framework/core";
import {
	type DurableObjectStorageLike,
	installDurableObjectEventStore,
	layerDurableObject,
} from "@lemol/framework/eventstore-do";
import {
	SqliteDatabase,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import {
	gdpr,
	layerLocalKeyWrap,
	layerPrivacy,
} from "@lemol/framework/privacy";
import {
	installSqliteSubjectKeys,
	layerSqliteSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import { DurableObject } from "cloudflare:workers";
import {
	Cause,
	Config,
	Context,
	Effect,
	Exit,
	Layer,
	Redacted,
	Result,
} from "effect";
import {
	CustomerState,
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "./customer";

const masterKey = btoa("0123456789abcdef0123456789abcdef");

const customers = {
	...customerSource,
	tableName: "events",
	evolve: evolveCustomer,
	initial: initialCustomer,
	snapshots: {
		tableName: "customer_snapshots",
		codec: CustomerState,
		schemaVersion: 1,
		every: 1,
	},
};

const Repo = Context.Service<{
	readonly repository: Effect.Success<
		ReturnType<typeof makeSQLiteRepository<string, any, any>>
	>;
}>("test/do-preset/Repo");

const sealed = (value: unknown) =>
	typeof value === "string" && value.startsWith("pd1.A256GCM.");

export class PresetDO extends DurableObject {
	async fetch(request: Request): Promise<Response> {
		const mode = new URL(request.url).searchParams.get("mode") ?? "preset";
		const storage = this.ctx.storage as unknown as DurableObjectStorageLike;
		const db = layerDurableObject(storage);

		const wrap = layerLocalKeyWrap(
			Config.succeed(Redacted.make(masterKey)),
			"master-1",
		).pipe(Layer.orDie);

		const installed = Layer.effectDiscard(
			Effect.all([
				installDurableObjectEventStore({
					snapshotTables: ["customer_snapshots"],
				}),
				installSqliteSubjectKeys(),
			]).pipe(Effect.orDie),
		);

		const keys = layerSqliteSubjectKeys().pipe(Layer.provideMerge(wrap));
		const privacy = layerPrivacy(gdpr()).pipe(Layer.provide(keys));

		const repository = Layer.effect(
			Repo,
			Effect.map(makeSQLiteRepository(customers), (built) => ({
				repository: built,
			})),
		);

		// `preset` builds the repository under the preset; `outside` builds it
		// beside it, on the same storage, where it takes nothing from it.
		const app =
			mode === "outside"
				? Layer.merge(privacy, repository)
				: repository.pipe(Layer.provideMerge(privacy));

		const exit = await Effect.runPromiseExit(
			Effect.gen(function* () {
				const { repository } = yield* Repo;

				Result.getOrThrow(
					repository.save(
						"cus-1",
						0,
						[registered("cus-1", "Secret Name", "secret@example.com")],
						metadata,
					),
				);

				return Result.getOrThrow(repository.load("cus-1")).state as {
					readonly email: string;
				};
			}).pipe(
				Effect.provide(
					app.pipe(
						Layer.provideMerge(keys),
						Layer.provideMerge(installed),
						Layer.provideMerge(db),
					),
				),
			),
		);

		const rows = Effect.runSync(
			Effect.map(Effect.service(SqliteDatabase), (sqlite) => ({
				events: (
					sqlite.all as (
						sql: string,
					) => ReadonlyArray<{ readonly payload: string }>
				)("SELECT payload FROM events WHERE aggregate_type = 'Customer'"),
				snapshots:
					sqlite.all(
						"SELECT name FROM sqlite_master WHERE name = 'customer_snapshots'",
					).length === 0
						? []
						: (
								sqlite.all as (
									sql: string,
								) => ReadonlyArray<{ readonly payload: string }>
							)("SELECT payload FROM customer_snapshots"),
			})).pipe(Effect.provide(db)),
		);

		const summary = (list: ReadonlyArray<{ readonly payload: string }>) => ({
			count: list.length,
			everyEncrypted:
				list.length > 0 &&
				list.every((row) => {
					const payload = JSON.parse(row.payload) as Record<string, unknown>;

					return sealed(payload.email) && sealed(payload.name);
				}),
		});

		const failure = Exit.isFailure(exit) ? Cause.squash(exit.cause) : undefined;

		return Response.json({
			email: Exit.isSuccess(exit) ? exit.value.email : undefined,
			refused:
				failure instanceof PolicyViolation
					? failure.findings.map((each) => [
							each.rule,
							each.source,
							each.path,
							each.clause,
						])
					: failure === undefined
						? undefined
						: String(failure),
			events: summary(rows.events),
			snapshots: summary(rows.snapshots),
		});
	}
}

interface Env {
	readonly PRESET_DO: {
		readonly idFromName: (name: string) => unknown;
		readonly get: (id: unknown) => {
			readonly fetch: (request: Request) => Promise<Response>;
		};
	};
}

export default {
	fetch(request: Request, env: Env): Promise<Response> {
		const name = new URL(request.url).searchParams.get("do") ?? "default";

		return env.PRESET_DO.get(env.PRESET_DO.idFromName(name)).fetch(request);
	},
};
