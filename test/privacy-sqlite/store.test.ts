import { afterAll } from "bun:test";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
} from "@lemol/framework/eventstore-sqlite";
import {
	installSqliteSubjectKeys,
	installSqliteAsyncSubjectKeys,
	layerSqliteSubjectKeys,
	layerSqliteAsyncSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import { Effect, Layer, ManagedRuntime } from "effect";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";
import { runSubjectKeysSuite, wrapLayer } from "../support/subject-keys-suite";

for (const [name, open] of sqliteDrivers) {
	runSubjectKeysSuite(`sqlite ${name}`, async () => {
		const handle = open();
		const db = Layer.succeed(SqliteDatabase, handle.db);

		await Effect.runPromise(
			installSqliteSubjectKeys().pipe(Effect.provide(db)),
		);
		const runtimes: Array<ManagedRuntime.ManagedRuntime<any, any>> = [];

		return {
			nodes: async (count, wrap = wrapLayer) =>
				Array.from({ length: count }, () => {
					const runtime = ManagedRuntime.make(
						layerSqliteSubjectKeys({ cacheFor: "1 second" }).pipe(
							Layer.provideMerge(Layer.merge(db, wrap)),
						),
					);

					runtimes.push(runtime);

					return { run: (effect) => runtime.runPromise(effect) };
				}),
			teardown: async () => {
				await Promise.all(runtimes.map((r) => r.dispose()));
				handle.close();
			},
		};
	});
}

for (const [name, open] of asyncSqliteDrivers) {
	runSubjectKeysSuite(`async sqlite ${name}`, async () => {
		const handle = await open();
		const db = Layer.succeed(SqliteAsyncDatabase, handle.db);

		await Effect.runPromise(
			installSqliteAsyncSubjectKeys().pipe(Effect.provide(db)),
		);
		const runtimes: Array<ManagedRuntime.ManagedRuntime<any, any>> = [];

		return {
			nodes: async (count, wrap = wrapLayer) =>
				Array.from({ length: count }, () => {
					const runtime = ManagedRuntime.make(
						layerSqliteAsyncSubjectKeys({ cacheFor: "1 second" }).pipe(
							Layer.provideMerge(Layer.merge(db, wrap)),
						),
					);

					runtimes.push(runtime);

					return { run: (effect) => runtime.runPromise(effect) };
				}),
			teardown: async () => {
				await Promise.all(runtimes.map((r) => r.dispose()));
				handle.close();
			},
		};
	});
}

afterAll(closeD1);
