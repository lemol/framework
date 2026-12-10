import {
	afterAll,
	afterEach,
	beforeEach,
	describe,
	expect,
	it,
} from "bun:test";
import { createCipheriv, randomBytes } from "node:crypto";
import {
	type BatchEncodedPayload,
	SqliteAsyncDatabase,
	SqliteDatabase,
	type SqliteBatchPayloadTransform,
	type SqlitePayloadTransform,
	makeAsyncSQLiteRepository,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import {
	type EventDigest,
	type Seal,
	type SealSigner,
	type VerifyLogOptions,
	type VerifyLogReport,
	ed25519Seal,
	ed25519SealVerifier,
	generateEd25519SealKeyPair,
	hashPayload,
	hmacSeal,
} from "@lemol/framework/integrity";
import {
	type SqliteLogSealer,
	type SqliteLogSealerOptions,
	type SqliteLogVerifierOptions,
	installSqliteAsyncLogSealer,
	installSqliteLogSealer,
	layerSqliteBatchLogSealer,
	layerSqliteLogSealer,
	makeD1IntegritySchemaSql,
	makeSqliteAsyncLogVerifier,
	makeSqliteBatchLogSealer,
	makeSqliteIntegritySchemaSql,
	makeSqliteLogSealer,
	makeSqliteLogVerifier,
} from "@lemol/framework/integrity-sqlite";
import {
	SubjectKeys,
	recordAccess,
	withAccess,
} from "@lemol/framework/privacy";
import {
	installSqliteAsyncSubjectAccess,
	installSqliteAsyncSubjectKeys,
	installSqliteSubjectAccess,
	installSqliteSubjectKeys,
	layerSqliteAccessLog,
	layerSqliteAsyncAccessLog,
	layerSqliteAsyncSubjectKeys,
	layerSqliteSubjectKeys,
} from "@lemol/framework/privacy-sqlite";
import { makeSqliteEventStoreSchemaSql } from "@lemol/framework/utils-sqlite";
import {
	type Duration,
	Effect,
	Exit,
	Layer,
	ManagedRuntime,
	Redacted,
	Result,
	type Schema,
} from "effect";
import {
	type CounterEvent,
	counted,
	counterConfig,
	metadata,
} from "../support/counter";
import {
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata as customerMetadata,
	registered,
} from "../support/customer";
import { asyncSqliteDrivers, closeD1, sqliteDrivers } from "../support/sqlite";
import { wrapLayer } from "../support/subject-keys-suite";

afterAll(closeD1);

const key = hmacSeal(Redacted.make("seal-key-1"));
const otherKey = hmacSeal(Redacted.make("seal-key-2"));

interface EventRowSummary {
	readonly event_id: string;
	readonly aggregate_id: string;
	readonly global_seq: number;
}

/** What a test needs of one database, whichever way it is reached. */
interface Fixture {
	readonly exec: (
		sql: string,
		...params: ReadonlyArray<unknown>
	) => Promise<void>;
	readonly all: <T>(
		sql: string,
		...params: ReadonlyArray<unknown>
	) => Promise<ReadonlyArray<T>>;
	readonly save: (
		id: string,
		version: number,
		events: ReadonlyArray<CounterEvent>,
	) => Promise<void>;
	readonly tombstone: (id: string) => Promise<void>;
	readonly archive: (id: string) => Promise<void>;
	readonly sealer: (
		options?: SqliteLogSealerOptions<never, never>,
	) => Promise<SqliteLogSealer>;
	readonly verify: (
		options?: VerifyLogOptions,
		verifierOptions?: SqliteLogVerifierOptions,
	) => Promise<VerifyLogReport>;
	readonly hashOf: (eventId: string) => Promise<EventDigest | undefined>;
	/** Runs a sealer as a layer until the returned function is called. */
	readonly background: (
		options: SqliteLogSealerOptions<never, never> & {
			readonly interval: Duration.Input;
		},
	) => Promise<() => Promise<void>>;
	/** Writes two customers with payloads encrypted under their keys, then destroys one key. */
	readonly encryptedCustomers: (
		seal: (every: number) => Promise<void>,
	) => Promise<void>;
	readonly installSealer: () => Promise<void>;
	readonly installAccess: (table?: string) => Promise<void>;
	readonly writeAccesses: (count: number, table?: string) => Promise<void>;
	readonly close: () => void;
}

/** A payload encrypted as stored: ciphertext the verifier never opens. */
const encrypt = (rawKey: Uint8Array, payload: Schema.Json): Schema.Json => {
	const iv = randomBytes(12);
	const cipher = createCipheriv("aes-256-gcm", rawKey, iv);

	const body = Buffer.concat([
		cipher.update(JSON.stringify(payload), "utf8"),
		cipher.final(),
	]);

	return {
		iv: iv.toString("base64"),
		body: body.toString("base64"),
		tag: cipher.getAuthTag().toString("base64"),
	};
};

const keysOf = Effect.fnUntraced(function* (subjects: ReadonlyArray<string>) {
	const keys = yield* SubjectKeys;
	const found = new Map<string, Uint8Array>();

	for (const subject of subjects) {
		found.set(subject, (yield* keys.keyFor(subject)).key);
	}

	return found;
});

const decodeIdentity = {
	decode: (payload: Schema.Json) => ({ payload }),
};

const syncFixture = (open: (typeof sqliteDrivers)[number][1]) => async () => {
	const handle = open();
	const layer = Layer.succeed(SqliteDatabase, handle.db);

	const run = <A, E>(effect: Effect.Effect<A, E, SqliteDatabase>) =>
		Effect.runPromise(Effect.provide(effect, layer));

	for (const statement of makeSqliteEventStoreSchemaSql()) {
		handle.db.exec(statement);
	}

	await run(installSqliteLogSealer());

	const counters = await run(
		makeSQLiteRepository({ ...counterConfig, tableName: "events" }),
	);

	const ok = <A, E>(result: Result.Result<A, E>): A => {
		if (Result.isFailure(result)) throw result.failure;

		return result.success;
	};

	return {
		exec: async (sql, ...params) => handle.db.run(sql, ...params),
		all: async <T>(sql: string, ...params: ReadonlyArray<unknown>) =>
			handle.db.all(sql, ...params) as ReadonlyArray<T>,
		save: async (id, version, events) => {
			ok(counters.save(id, version, events, metadata));
		},
		tombstone: async (id) => {
			ok(counters.tombstone(id));
		},
		archive: async (id) => {
			ok(counters.archive(id));
		},
		sealer: (options = {}) => run(makeSqliteLogSealer(options)),
		verify: (options = {}, verifierOptions = {}) =>
			run(
				Effect.flatMap(makeSqliteLogVerifier(verifierOptions), (each) =>
					each.verifyLog(options),
				),
			),
		hashOf: (eventId) =>
			run(
				Effect.flatMap(makeSqliteLogVerifier(), (each) => each.hashOf(eventId)),
			),
		background: async (options) => {
			const runtime = ManagedRuntime.make(
				layerSqliteLogSealer(options).pipe(Layer.provide(layer)),
			);

			await runtime.runPromise(Effect.void);

			return () => runtime.dispose();
		},
		encryptedCustomers: async (seal) => {
			const keysLayer = layerSqliteSubjectKeys({ cacheFor: "1 hour" }).pipe(
				Layer.provide(Layer.merge(layer, wrapLayer)),
			);

			await run(installSqliteSubjectKeys());

			const keys = await Effect.runPromise(
				Effect.provide(keysOf(["cus-1", "cus-2"]), keysLayer),
			);

			const payload: SqlitePayloadTransform = {
				encode: (each, context) =>
					encrypt(keys.get(context.aggregateId) as Uint8Array, each),
				...decodeIdentity,
			};

			const customers = await run(
				makeSQLiteRepository({
					...customerSource,
					tableName: "events",
					evolve: evolveCustomer,
					initial: initialCustomer,
					payload,
				}),
			);

			ok(
				customers.save(
					"cus-1",
					0,
					[registered("cus-1", "Alice", "alice@example.com")],
					customerMetadata,
				),
			);
			ok(
				customers.save(
					"cus-2",
					0,
					[registered("cus-2", "Bob", "bob@example.com")],
					customerMetadata,
				),
			);

			await seal(2);
			await Effect.runPromise(
				Effect.provide(
					Effect.flatMap(SubjectKeys, (each) => each.destroy("cus-1")),
					keysLayer,
				),
			);
		},
		installSealer: () => run(installSqliteLogSealer()),
		installAccess: (table) => run(installSqliteSubjectAccess({ table })),
		writeAccesses: (count, table) => {
			const accessLayer = layerSqliteAccessLog({ table }).pipe(
				Layer.provide(layer),
			);

			return Effect.runPromise(
				Effect.gen(function* () {
					for (let n = 1; n <= count; n++) {
						yield* withAccess(
							{ actor: `dr-${n}`, purpose: "treatment" },
							recordAccess(`pat-${n}`, {
								what: { readModel: "chart" },
							}),
						);
					}
				}).pipe(Effect.provide(accessLayer)),
			);
		},
		close: handle.close,
	} satisfies Fixture;
};

const asyncFixture =
	(open: (typeof asyncSqliteDrivers)[number][1]) => async () => {
		const handle = await open();
		const db = handle.db;
		const layer = Layer.succeed(SqliteAsyncDatabase, db);

		const run = <A, E>(effect: Effect.Effect<A, E, SqliteAsyncDatabase>) =>
			Effect.runPromise(Effect.provide(effect, layer));

		await db.batch(makeSqliteEventStoreSchemaSql().map((sql) => ({ sql })));
		await run(installSqliteAsyncLogSealer());

		const counters = await run(
			makeAsyncSQLiteRepository({ ...counterConfig, tableName: "events" }),
		);

		return {
			exec: async (sql, ...params) => {
				await db.batch([{ sql, params }]);
			},
			all: (sql, ...params) => db.all(sql, ...params),
			save: (id, version, events) =>
				Effect.runPromise(counters.save(id, version, events, metadata)),
			tombstone: (id) => Effect.runPromise(counters.tombstone(id)),
			archive: (id) => Effect.runPromise(counters.archive(id)),
			sealer: (options = {}) => run(makeSqliteBatchLogSealer(options)),
			verify: (options = {}, verifierOptions = {}) =>
				run(
					Effect.flatMap(makeSqliteAsyncLogVerifier(verifierOptions), (each) =>
						each.verifyLog(options),
					),
				),
			hashOf: (eventId) =>
				run(
					Effect.flatMap(makeSqliteAsyncLogVerifier(), (each) =>
						each.hashOf(eventId),
					),
				),
			background: async (options) => {
				const runtime = ManagedRuntime.make(
					layerSqliteBatchLogSealer(options).pipe(Layer.provide(layer)),
				);

				await runtime.runPromise(Effect.void);

				return () => runtime.dispose();
			},
			encryptedCustomers: async (seal) => {
				const keysLayer = layerSqliteAsyncSubjectKeys({
					cacheFor: "1 hour",
				}).pipe(Layer.provide(Layer.merge(layer, wrapLayer)));

				await run(installSqliteAsyncSubjectKeys());

				const keys = await Effect.runPromise(
					Effect.provide(keysOf(["cus-1", "cus-2"]), keysLayer),
				);

				const payload: SqliteBatchPayloadTransform = {
					encode: (each, context) =>
						Effect.succeed<BatchEncodedPayload>({
							payload: encrypt(
								keys.get(context.aggregateId) as Uint8Array,
								each,
							),
						}),
					decode: (each) => Effect.succeed({ payload: each }),
				};

				const customers = await run(
					makeAsyncSQLiteRepository({
						...customerSource,
						tableName: "events",
						evolve: evolveCustomer,
						initial: initialCustomer,
						payload,
					}),
				);

				await Effect.runPromise(
					customers.save(
						"cus-1",
						0,
						[registered("cus-1", "Alice", "alice@example.com")],
						customerMetadata,
					),
				);
				await Effect.runPromise(
					customers.save(
						"cus-2",
						0,
						[registered("cus-2", "Bob", "bob@example.com")],
						customerMetadata,
					),
				);

				await seal(2);
				await Effect.runPromise(
					Effect.provide(
						Effect.flatMap(SubjectKeys, (each) => each.destroy("cus-1")),
						keysLayer,
					),
				);
			},
			installSealer: () => run(installSqliteAsyncLogSealer()),
			installAccess: (table) => run(installSqliteAsyncSubjectAccess({ table })),
			writeAccesses: (count, table) => {
				const accessLayer = layerSqliteAsyncAccessLog({ table }).pipe(
					Layer.provide(layer),
				);

				return Effect.runPromise(
					Effect.gen(function* () {
						for (let n = 1; n <= count; n++) {
							yield* withAccess(
								{ actor: `dr-${n}`, purpose: "treatment" },
								recordAccess(`pat-${n}`, {
									what: { readModel: "chart" },
								}),
							);
						}
					}).pipe(Effect.provide(accessLayer)),
				);
			},
			close: handle.close,
		} satisfies Fixture;
	};

const kinds: ReadonlyArray<readonly [string, () => Promise<Fixture>]> = [
	...sqliteDrivers.map(
		([name, open]) => [`${name}, synchronous`, syncFixture(open)] as const,
	),
	...asyncSqliteDrivers.map(
		([name, open]) => [`${name}, batch`, asyncFixture(open)] as const,
	),
];

it("D1's schema is SQLite's", () => {
	expect(makeD1IntegritySchemaSql()).toEqual(makeSqliteIntegritySchemaSql());
	expect(makeSqliteIntegritySchemaSql("ledger").join("\n")).toContain(
		"ledger_seals",
	);
});

describe.each(kinds)("integrity on %s", (_name, open) => {
	let fx: Fixture;

	beforeEach(async () => {
		fx = await open();
	});

	afterEach(() => fx.close());

	/** `aggregates` counters, each written `each` times, one append per event. */
	const writeCounters = async (
		aggregates: number,
		each: number,
		prefix = "c",
	) => {
		for (let version = 0; version < each; version++) {
			for (let n = 1; n <= aggregates; n++) {
				const id = `${prefix}-${n}`;

				await fx.save(id, version, [counted(id, BigInt(version + 1))]);
			}
		}
	};

	const eventRows = async () =>
		(
			await fx.all<EventRowSummary>(
				"SELECT event_id, aggregate_id, global_seq FROM events ORDER BY global_seq",
			)
		).map((row) => ({ ...row, global_seq: Number(row.global_seq) }));

	const sealsOf = async (
		options: SqliteLogSealerOptions<never, never> = {},
	) => {
		const offered: Array<Seal> = [];

		const sealer = await fx.sealer({
			every: 5,
			sign: key,
			onSeal: (seal) =>
				Effect.sync(() => {
					offered.push(seal);
				}),
			...options,
		});

		return { sealer, offered };
	};

	describe("the sealer", () => {
		it("seals every N events, chains each seal to the last and offers each one", async () => {
			const { sealer, offered } = await sealsOf();

			await writeCounters(3, 4);

			const seals = await Effect.runPromise(sealer.catchUp);
			const report = await fx.verify({ verifier: key });
			const events = await eventRows();

			expect(seals.map((seal) => seal.sealSeq)).toEqual([1, 2]);
			expect(seals.map((seal) => seal.eventCount)).toEqual([5, 5]);
			expect(seals[1]?.previousHash).toBe(seals[0]?.sealHash ?? "");
			expect(seals.every((seal) => seal.signature !== undefined)).toBe(true);
			expect(offered).toEqual([...seals]);
			expect(seals[1]?.position).toEqual({
				globalSeq: events[9]?.global_seq ?? 0,
			});
			expect(report).toMatchObject({
				status: "sound",
				sealCount: 2,
				verifiedEvents: 10,
				unsealed: 2,
				sealedTo: seals[1]?.position,
			});
		});

		it("sealNow seals what is left, fewer than N, and new events wait for the next seal", async () => {
			const { sealer } = await sealsOf();

			await writeCounters(1, 7);

			const first = await Effect.runPromise(sealer.sealNow);
			const empty = await Effect.runPromise(sealer.sealNow);

			await writeCounters(1, 1, "later");

			expect(first.map((seal) => seal.eventCount)).toEqual([5, 2]);
			expect(empty).toEqual([]);
			expect(await fx.verify()).toMatchObject({
				status: "sound",
				verifiedEvents: 7,
				unsealed: 1,
			});
		});

		it("seals nothing until N events are there, then step seals once", async () => {
			const { sealer } = await sealsOf();

			await writeCounters(1, 4);

			const early = await Effect.runPromise(sealer.step);

			await writeCounters(1, 1, "fifth");

			const due = await Effect.runPromise(sealer.step);

			expect(early).toBeUndefined();
			expect(due?.eventCount).toBe(5);
		});

		it("three nodes sealing at once make one chain of seals, and offer only the seals that committed", async () => {
			await writeCounters(5, 6);

			// A signer that waits makes the three read the same checkpoint
			// before any of them commits.
			const slow: SealSigner = {
				...key,
				sign: (seal) => Effect.delay(key.sign(seal), "2 millis"),
			};

			const offered: Array<Seal> = [];

			const nodes = await Promise.all(
				[1, 2, 3].map(() =>
					fx.sealer({
						every: 3,
						sign: slow,
						onSeal: (seal) =>
							Effect.sync(() => {
								offered.push(seal);
							}),
					}),
				),
			);

			const sealed = await Promise.all(
				nodes.map((node) => Effect.runPromise(node.catchUp)),
			);

			const all = sealed.flat().toSorted((a, b) => a.sealSeq - b.sealSeq);

			expect(all.map((seal) => seal.sealSeq)).toEqual([
				1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
			]);

			for (let n = 1; n < all.length; n++) {
				expect(all[n]?.previousHash).toBe(all[n - 1]?.sealHash ?? "");
			}

			// Only committed seals are offered: a seal offered twice is the same
			// seal, never a fork under one number.
			const kept = new Map(offered.map((seal) => [seal.sealSeq, seal]));

			for (const seal of offered) {
				expect(seal).toEqual(all[seal.sealSeq - 1] as Seal);
			}

			expect(
				[...kept.values()].toSorted((a, b) => a.sealSeq - b.sealSeq),
			).toEqual(all);

			const hashes = await fx.all<{ readonly n: number; readonly d: number }>(
				"SELECT count(*) AS n, count(DISTINCT global_seq) AS d FROM events_hashes",
			);

			expect(hashes.map((row) => [Number(row.n), Number(row.d)])).toEqual([
				[30, 30],
			]);
			expect(
				await fx.verify({ verifier: key, externalSeals: [...kept.values()] }),
			).toMatchObject({
				status: "sound",
				sealCount: 10,
				verifiedEvents: 30,
				unsealed: 0,
			});
		});

		it("offers a committed seal again on the next pass when onSeal failed", async () => {
			const offered: Array<Seal> = [];
			let fail = true;

			const sealer = await fx.sealer({
				every: 2,
				onSeal: (seal) =>
					fail
						? Effect.die(new Error("storage is down"))
						: Effect.sync(() => {
								offered.push(seal);
							}),
			});

			await writeCounters(1, 2);

			const failed = await Effect.runPromiseExit(sealer.catchUp);

			fail = false;

			const again = await Effect.runPromise(sealer.catchUp);

			expect(Exit.isFailure(failed)).toBe(true);
			expect(again).toEqual([]);
			expect(offered.map((seal) => seal.sealSeq)).toEqual([1]);
			expect(await fx.verify({ externalSeals: offered })).toMatchObject({
				status: "sound",
				sealCount: 1,
			});
		});

		it("runs in the background as a layer", async () => {
			const stop = await fx.background({ every: 2, interval: "10 millis" });

			try {
				await writeCounters(1, 4);

				const deadline = Date.now() + 5000;
				let report = await fx.verify();

				while (
					!(report.status === "sound" && report.sealCount === 2) &&
					Date.now() < deadline
				) {
					await new Promise((resolve) => setTimeout(resolve, 10));
					report = await fx.verify();
				}

				expect(report).toMatchObject({
					status: "sound",
					sealCount: 2,
					verifiedEvents: 4,
				});
			} finally {
				await stop();
			}
		});
	});

	describe("verifyLog", () => {
		/** Twelve events in seals of five, the last two unsealed. */
		const sealedLog = async () => {
			await writeCounters(3, 4);

			const sealer = await fx.sealer({ every: 5, sign: key });

			await Effect.runPromise(sealer.catchUp);

			return eventRows();
		};

		const tamper = async (statement: string) => {
			const events = await sealedLog();
			const target = events[6] as EventRowSummary;

			await fx.exec(statement, target.event_id);

			return { target, report: await fx.verify({ verifier: key }) };
		};

		it("finds a payload changed by SQL, at that event", async () => {
			const out = await tamper(
				`UPDATE events SET payload = json_set(payload, '$.amount', '999') WHERE event_id = ?`,
			);

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "altered",
				eventId: out.target.event_id,
				at: { globalSeq: out.target.global_seq },
				sealSeq: 2,
				verifiedTo: { globalSeq: 5 },
			});
		});

		it("finds a metadata value changed by SQL", async () => {
			const out = await tamper(
				`UPDATE events SET metadata = json_set(metadata, '$.actor', 'mallory') WHERE event_id = ?`,
			);

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "altered",
				eventId: out.target.event_id,
			});
		});

		it("finds an event type changed by SQL", async () => {
			const out = await tamper(
				`UPDATE events SET event_type = 'Reset' WHERE event_id = ?`,
			);

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "altered",
				eventId: out.target.event_id,
			});
		});

		it("finds an occurred_at changed by SQL", async () => {
			const out = await tamper(
				`UPDATE events SET occurred_at = strftime('%Y-%m-%dT%H:%M:%fZ', occurred_at, '-1 day') WHERE event_id = ?`,
			);

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "altered",
				eventId: out.target.event_id,
			});
		});

		it("finds a deleted event", async () => {
			const out = await tamper(`DELETE FROM events WHERE event_id = ?`);

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "missing",
				eventId: out.target.event_id,
				at: { globalSeq: out.target.global_seq },
			});
		});

		it("finds a whole aggregate deleted, at its first event", async () => {
			const events = await sealedLog();

			await fx.exec(`DELETE FROM events WHERE aggregate_id = 'c-2'`);

			const first = events.find((event) => event.aggregate_id === "c-2");

			expect(await fx.verify()).toMatchObject({
				status: "broken",
				kind: "missing",
				eventId: first?.event_id,
				sealSeq: 1,
			});
		});

		it("finds two events with their positions swapped", async () => {
			const events = await sealedLog();
			const a = events[1] as EventRowSummary;
			const b = events[3] as EventRowSummary;

			// SQLite checks the key row by row: through a free value.
			const swap = "UPDATE events SET global_seq = ? WHERE global_seq = ?";

			await fx.exec(swap, -1, a.global_seq);
			await fx.exec(swap, a.global_seq, b.global_seq);
			await fx.exec(swap, b.global_seq, -1);

			expect(await fx.verify()).toMatchObject({
				status: "broken",
				kind: "out_of_order",
				eventId: a.event_id,
				sealSeq: 1,
			});
		});

		it("finds an event changed together with its stored hash, at its seal", async () => {
			const events = await sealedLog();
			const target = events[2] as EventRowSummary;

			await fx.exec(
				`UPDATE events SET event_type = 'Reset' WHERE event_id = ?`,
				target.event_id,
			);

			// What the verifier recomputes, written where it compares.
			const recomputed = await fx.hashOf(target.event_id);

			await fx.exec(
				`UPDATE events_hashes SET envelope_hash = ?, event_hash = ? WHERE event_id = ?`,
				recomputed?.envelopeHash,
				recomputed?.eventHash,
				target.event_id,
			);

			expect(await fx.verify()).toMatchObject({
				status: "broken",
				kind: "altered",
				sealSeq: 1,
			});
		});

		it("refuses a seal signed with another key", async () => {
			await sealedLog();

			expect(await fx.verify({ verifier: otherKey })).toMatchObject({
				status: "broken",
				kind: "invalid_signature",
				sealSeq: 1,
			});
			expect((await fx.verify({ verifier: key })).status).toBe("sound");
		});

		it("verifies Ed25519 seals with the public key alone", async () => {
			const pair = generateEd25519SealKeyPair();
			const other = generateEd25519SealKeyPair();

			await writeCounters(1, 5);

			const sealer = await fx.sealer({
				every: 5,
				sign: ed25519Seal(pair.privateKey),
			});

			await Effect.runPromise(sealer.catchUp);

			expect(
				(await fx.verify({ verifier: ed25519SealVerifier(pair.publicKey) }))
					.status,
			).toBe("sound");
			expect(
				await fx.verify({ verifier: ed25519SealVerifier(other.publicKey) }),
			).toMatchObject({ kind: "invalid_signature" });
		});

		it("refuses an unsigned seal when a verifier is given", async () => {
			await writeCounters(1, 5);

			const sealer = await fx.sealer({ every: 5 });

			await Effect.runPromise(sealer.catchUp);

			expect(await fx.verify({ verifier: key })).toMatchObject({
				kind: "invalid_signature",
				sealSeq: 1,
			});
		});

		it("finds a seal removed from the database when the seals kept outside say so", async () => {
			const { sealer, offered } = await sealsOf();

			await writeCounters(2, 5);
			await Effect.runPromise(sealer.catchUp);

			const sound = await fx.verify({ externalSeals: offered });

			await fx.exec(`DELETE FROM events_seals WHERE seal_seq = 2`);

			expect(sound.status).toBe("sound");
			// Without the seals kept outside, a removed last seal only leaves its
			// events unsealed.
			expect(await fx.verify()).toMatchObject({ status: "sound", unsealed: 5 });
			expect(await fx.verify({ externalSeals: offered })).toMatchObject({
				status: "broken",
				kind: "broken_chain",
				sealSeq: 2,
			});
		});

		it("finds a seal whose chain is broken", async () => {
			await sealedLog();
			await fx.exec(
				`UPDATE events_seals SET previous_hash = ? WHERE seal_seq = 2`,
				"f".repeat(64),
			);

			expect(await fx.verify()).toMatchObject({
				status: "broken",
				kind: "broken_chain",
				sealSeq: 2,
			});
		});

		it("verifies from and to a position", async () => {
			await writeCounters(3, 5);

			const sealer = await fx.sealer({ every: 5 });
			const seals = await Effect.runPromise(sealer.catchUp);

			expect(
				await fx.verify({ from: seals[0]?.position, to: seals[1]?.position }),
			).toMatchObject({
				status: "sound",
				sealCount: 1,
				verifiedEvents: 5,
				sealedTo: seals[1]?.position,
			});
		});
	});

	describe("changes that are meant", () => {
		it("reports a tombstoned aggregate as tombstoned, sealed in its turn", async () => {
			await writeCounters(2, 3);

			const sealer = await fx.sealer({ every: 3, sign: key });

			await Effect.runPromise(sealer.catchUp);
			await fx.tombstone("c-1");

			const pending = await fx.verify({ verifier: key });
			const sealed = await Effect.runPromise(sealer.sealNow);
			const after = await fx.verify({ verifier: key });

			expect(pending).toMatchObject({
				status: "sound",
				verifiedEvents: 3,
				tombstoned: [
					{ aggregateType: "Counter", aggregateId: "c-1", sealed: false },
				],
			});
			expect(sealed.map((seal) => seal.eventCount)).toEqual([0]);
			expect(after).toMatchObject({
				status: "sound",
				sealCount: 3,
				tombstoned: [
					{ aggregateType: "Counter", aggregateId: "c-1", sealed: true },
				],
			});
		});

		it("verifies an archived aggregate's events", async () => {
			await writeCounters(2, 2);
			await fx.archive("c-1");

			const sealer = await fx.sealer({ every: 2 });

			await Effect.runPromise(sealer.catchUp);
			await fx.archive("c-2");

			expect(await fx.verify()).toMatchObject({
				status: "sound",
				sealCount: 2,
				verifiedEvents: 4,
				unsealed: 0,
			});
		});

		describe("a recorded rewrite", () => {
			const rewrite = async (record: boolean) => {
				await fx.exec(`CREATE TABLE event_rewrites (
					event_id TEXT NOT NULL,
					rewritten_at TEXT NOT NULL,
					reason TEXT NOT NULL,
					actor TEXT NOT NULL,
					payload_hash_before TEXT NOT NULL,
					payload_hash_after TEXT NOT NULL
				)`);
				await writeCounters(1, 5);

				const sealer = await fx.sealer({ every: 5, sign: key });

				await Effect.runPromise(sealer.catchUp);

				const target = (await eventRows())[2] as EventRowSummary;

				const [before] = await fx.all<{ readonly payload: string }>(
					"SELECT payload FROM events WHERE event_id = ?",
					target.event_id,
				);

				const old = JSON.parse(before?.payload ?? "null") as Schema.Json;
				const next = { ...(old as object), amount: "redacted" };

				await fx.exec(
					"UPDATE events SET payload = ? WHERE event_id = ?",
					JSON.stringify(next),
					target.event_id,
				);

				if (record) {
					await fx.exec(
						"INSERT INTO event_rewrites VALUES (?, ?, 'redaction', 'dpo', ?, ?)",
						target.event_id,
						new Date().toISOString(),
						hashPayload(old),
						hashPayload(next),
					);
				}

				const pending = await fx.verify({ verifier: key });
				const sealed = await Effect.runPromise(sealer.sealNow);
				const after = await fx.verify({ verifier: key });

				return { target, pending, sealed, after };
			};

			it("is reported as a rewrite, not as tampering, and sealed in its turn", async () => {
				const out = await rewrite(true);

				expect(out.pending).toMatchObject({
					status: "sound",
					verifiedEvents: 5,
					rewritten: [{ eventId: out.target.event_id, sealed: false }],
				});
				expect(
					out.pending.rewritten[0]?.rewrites.map((each) => each.reason),
				).toEqual(["redaction"]);
				expect(out.sealed).toHaveLength(1);
				expect(out.after).toMatchObject({
					status: "sound",
					sealCount: 2,
					rewritten: [{ eventId: out.target.event_id, sealed: true }],
				});
			});

			it("without its record is tampering", async () => {
				const out = await rewrite(false);

				expect(out.pending).toMatchObject({
					status: "broken",
					kind: "altered",
					eventId: out.target.event_id,
				});
			});
		});

		it("a key destroyed for a subject breaks nothing", async () => {
			await fx.encryptedCustomers(async (every) => {
				const sealer = await fx.sealer({ every, sign: key });

				await Effect.runPromise(sealer.catchUp);
			});

			const stored = await fx.all<{ readonly payload: string }>(
				"SELECT payload FROM events",
			);

			expect(stored.every((row) => !row.payload.includes("Alice"))).toBe(true);
			expect(await fx.verify({ verifier: key })).toMatchObject({
				status: "sound",
				verifiedEvents: 2,
				unsealed: 0,
			});
		});
	});

	describe("access record sealing", () => {
		interface AccessRowSummary {
			readonly seq: number;
			readonly id: string;
		}

		const accessRows = async (): Promise<ReadonlyArray<AccessRowSummary>> =>
			(
				await fx.all<{ readonly seq: number | string; readonly id: string }>(
					"SELECT CAST(sa.seq AS TEXT) AS seq, sa.id FROM subject_access AS sa ORDER BY sa.seq",
				)
			).map((row) => ({ seq: Number(row.seq), id: row.id }));

		const dropAccessTriggers = async () => {
			await fx.exec("DROP TRIGGER subject_access_no_update");
			await fx.exec("DROP TRIGGER subject_access_no_delete");
		};

		const sealedAccesses = async () => {
			await fx.installAccess();
			await writeCounters(1, 2);
			await fx.writeAccesses(7);

			const { sealer, offered } = await sealsOf({ every: 3 });
			const seals = await Effect.runPromise(sealer.catchUp);

			return { seals, offered, rows: await accessRows() };
		};

		it("seals subject_access rows in seq order with the same signing and onSeal", async () => {
			const { seals, offered, rows } = await sealedAccesses();
			const report = await fx.verify({ verifier: key, externalSeals: offered });

			expect(seals.map((seal) => seal.sealSeq)).toEqual([1, 2]);
			expect(offered).toEqual([...seals]);
			expect(report).toMatchObject({
				status: "sound",
				sealCount: 2,
				verifiedEvents: 2,
				unsealed: 0,
				verifiedAccesses: 6,
				unsealedAccesses: 1,
				accessSealedTo: rows[5]?.seq,
			});
		});

		it("reports an access record altered by SQL", async () => {
			const { offered, rows } = await sealedAccesses();
			const target = rows[2] as AccessRowSummary;

			await dropAccessTriggers();
			await fx.exec(
				"UPDATE subject_access SET actor = ? WHERE id = ?",
				"mallory",
				target.id,
			);

			const report = await fx.verify({ verifier: key, externalSeals: offered });

			expect(report).toMatchObject({
				status: "broken",
				kind: "altered",
				accessId: target.id,
				accessSeq: target.seq,
				sealSeq: 1,
			});
		});

		it("reports an access record deleted by SQL as missing", async () => {
			const { offered, rows } = await sealedAccesses();
			const target = rows[4] as AccessRowSummary;

			await dropAccessTriggers();
			await fx.exec("DELETE FROM subject_access WHERE id = ?", target.id);

			const report = await fx.verify({ verifier: key, externalSeals: offered });

			expect(report).toMatchObject({
				status: "broken",
				kind: "missing",
				accessId: target.id,
				accessSeq: target.seq,
				sealSeq: 2,
			});
		});

		it("reports two access records with their seq swapped as out_of_order", async () => {
			const { rows } = await sealedAccesses();
			const a = rows[0] as AccessRowSummary;
			const b = rows[2] as AccessRowSummary;

			await dropAccessTriggers();
			await fx.exec("UPDATE subject_access SET seq = 9999 WHERE id = ?", a.id);
			await fx.exec(
				"UPDATE subject_access SET seq = ? WHERE id = ?",
				a.seq,
				b.id,
			);
			await fx.exec(
				"UPDATE subject_access SET seq = ? WHERE id = ?",
				b.seq,
				a.id,
			);

			expect(await fx.verify()).toMatchObject({
				status: "broken",
				kind: "out_of_order",
				accessId: a.id,
				accessSeq: a.seq,
				sealSeq: 1,
			});
		});

		it("reports an access record inserted into a sealed seq gap", async () => {
			await fx.installAccess();
			await fx.writeAccesses(3);
			await dropAccessTriggers();

			const initial = await accessRows();
			const middle = initial[1] as AccessRowSummary;

			await fx.exec("DELETE FROM subject_access WHERE id = ?", middle.id);

			const sealer = await fx.sealer({ every: 5, sign: key });

			await Effect.runPromise(sealer.sealNow);

			await fx.exec(
				`INSERT INTO subject_access (seq, id, subject, actor, purpose, emergency, what, at, instance, kind)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				middle.seq,
				"forged-access",
				"pat-x",
				"mallory",
				"treatment",
				0,
				JSON.stringify({ kind: "read-model", model: "chart", id: "pat-x" }),
				Date.now(),
				"host:1",
				"query",
			);

			expect(await fx.verify({ verifier: key })).toMatchObject({
				status: "broken",
				kind: "altered",
				accessId: "forged-access",
				accessSeq: middle.seq,
				sealSeq: 1,
			});
		});

		it("seals remaining access records on sealNow even with no new events", async () => {
			await fx.installAccess();
			await fx.writeAccesses(2);

			const sealer = await fx.sealer({ every: 5, sign: key });
			const sealed = await Effect.runPromise(sealer.sealNow);
			const empty = await Effect.runPromise(sealer.sealNow);
			const report = await fx.verify({ verifier: key });

			expect(sealed.map((seal) => seal.eventCount)).toEqual([0]);
			expect(empty).toEqual([]);
			expect(report).toMatchObject({
				status: "sound",
				sealCount: 1,
				verifiedEvents: 0,
				verifiedAccesses: 2,
				unsealedAccesses: 0,
			});
		});

		it("reports non-boolean emergency values and invalid JSON in what as altered", async () => {
			await fx.installAccess();
			await fx.writeAccesses(2);

			const sealer = await fx.sealer({ every: 5, sign: key });

			await Effect.runPromise(sealer.sealNow);

			const rows = await accessRows();
			const first = rows[0] as AccessRowSummary;
			const second = rows[1] as AccessRowSummary;

			await dropAccessTriggers();
			await fx.exec(
				"UPDATE subject_access SET emergency = 2 WHERE id = ?",
				first.id,
			);

			expect(await fx.verify({ verifier: key })).toMatchObject({
				status: "broken",
				kind: "altered",
				accessId: first.id,
				accessSeq: first.seq,
				sealSeq: 1,
			});

			await fx.exec(
				"UPDATE subject_access SET emergency = 0 WHERE id = ?",
				first.id,
			);
			await fx.exec(
				"UPDATE subject_access SET what = '{' WHERE id = ?",
				second.id,
			);

			expect(await fx.verify({ verifier: key })).toMatchObject({
				status: "broken",
				kind: "altered",
				accessId: second.id,
				accessSeq: second.seq,
				sealSeq: 1,
			});
		});

		it("reports high-precision, overflow and duplicate-key JSON changes in what as altered", async () => {
			await fx.installAccess();
			await fx.exec(
				`INSERT INTO subject_access (id, subject, actor, purpose, emergency, what, at, instance, kind)
				VALUES ('edge-1', 'pat-1', 'dr-1', 'treatment', 0, '{"n":1}', ?, 'host:1', 'query')`,
				Date.UTC(2026, 0, 15, 10, 30, 0, 123),
			);

			const sealer = await fx.sealer({ every: 1, sign: key });

			await Effect.runPromise(sealer.sealNow);
			await dropAccessTriggers();

			for (const badJson of [
				'{"n":1.00000000000000000001}',
				'{"n":1e400}',
				'{"n":2,"n":1}',
			]) {
				await fx.exec(
					"UPDATE subject_access SET what = ? WHERE id = 'edge-1'",
					badJson,
				);

				expect(await fx.verify({ verifier: key })).toMatchObject({
					status: "broken",
					kind: "altered",
					accessId: "edge-1",
					accessSeq: 1,
					sealSeq: 1,
				});
			}
		});

		it("does not let rows written after catchUp or sealNow entry fill another seal", async () => {
			await fx.installAccess();
			await fx.writeAccesses(3);

			let inserted = 0;

			const catchUpSealer = await fx.sealer({
				every: 2,
				sign: key,
				onSeal: () =>
					Effect.promise(async () => {
						if (inserted > 0) return;

						inserted++;
						await fx.writeAccesses(1);
					}),
			});

			const catchUpSeals = await Effect.runPromise(catchUpSealer.catchUp);

			expect(catchUpSeals.map((seal) => seal.sealSeq)).toEqual([1]);
			expect(await fx.verify({ verifier: key })).toMatchObject({
				status: "sound",
				verifiedAccesses: 2,
				unsealedAccesses: 2,
			});

			// Now start sealNow with 3 more unsealed accesses (2 from before + 1 new = 3),
			// every=2, and onSeal inserts a 4th while sealing the first page.
			await fx.writeAccesses(1);

			let nowInserted = 0;

			const sealNowSealer = await fx.sealer({
				every: 2,
				sign: key,
				onSeal: () =>
					Effect.promise(async () => {
						if (nowInserted > 0) return;

						nowInserted++;
						await fx.writeAccesses(1);
					}),
			});

			const sealNowSeals = await Effect.runPromise(sealNowSealer.sealNow);

			expect(sealNowSeals.map((seal) => seal.sealSeq)).toEqual([2, 3]);
			expect(await fx.verify({ verifier: key })).toMatchObject({
				status: "sound",
				verifiedAccesses: 5,
				unsealedAccesses: 1,
			});
		});

		it("does not let events written after catchUp entry fill another seal", async () => {
			await writeCounters(1, 3, "a");

			let inserted = 0;

			const sealer = await fx.sealer({
				every: 2,
				sign: key,
				onSeal: () =>
					Effect.promise(async () => {
						if (inserted > 0) return;

						inserted++;
						await writeCounters(1, 1, "b");
					}),
			});

			const seals = await Effect.runPromise(sealer.catchUp);

			expect(seals.map((seal) => seal.sealSeq)).toEqual([1]);
			expect(await fx.verify({ verifier: key })).toMatchObject({
				status: "sound",
				verifiedEvents: 2,
				unsealed: 2,
			});
		});

		it("reports an access record inserted at seq 0 before the first sealed record", async () => {
			await fx.installAccess();
			await fx.writeAccesses(1);

			const sealer = await fx.sealer({ every: 1, sign: key });

			await Effect.runPromise(sealer.sealNow);
			await fx.exec(
				`INSERT INTO subject_access (seq, id, subject, actor, purpose, emergency, what, at, instance, kind)
				VALUES (0, 'forged-zero', 'pat-x', 'mallory', 'treatment', 0, ?, ?, 'host:1', 'query')`,
				JSON.stringify({ kind: "read-model", model: "chart", id: "pat-x" }),
				Date.now(),
			);

			expect(await fx.verify({ verifier: key })).toMatchObject({
				status: "broken",
				kind: "altered",
				accessId: "forged-zero",
				accessSeq: 0,
				sealSeq: 1,
			});
		});

		it("resumes verification across consecutive access-only seals with afterSealSeq", async () => {
			await fx.installAccess();
			await fx.writeAccesses(1);

			const sealer = await fx.sealer({ every: 5, sign: key });

			await Effect.runPromise(sealer.sealNow);

			const first = await fx.verify({ verifier: key });

			expect(first).toMatchObject({
				status: "sound",
				sealCount: 1,
				lastSealSeq: 1,
			});

			await fx.writeAccesses(1);
			await Effect.runPromise(sealer.sealNow);

			const rows = await accessRows();
			const secondRow = rows[1] as AccessRowSummary;

			await dropAccessTriggers();
			await fx.exec(
				"UPDATE subject_access SET actor = 'mallory' WHERE id = ?",
				secondRow.id,
			);

			const resumed = await fx.verify({
				verifier: key,
				afterSealSeq: first.status === "sound" ? first.lastSealSeq : undefined,
			});

			expect(resumed).toMatchObject({
				status: "broken",
				kind: "altered",
				accessId: secondRow.id,
				accessSeq: secondRow.seq,
				sealSeq: 2,
			});
		});

		it("handles spaced, keyword, and mixed-case accessTable identifiers", async () => {
			const cases: ReadonlyArray<readonly [string, string]> = [
				["Access log", "Access log"],
				["select", "select"],
				["Subject_Access", "subject_access"],
			];

			for (const [createdAs] of cases) {
				await fx.installAccess(createdAs);
				await fx.writeAccesses(1, createdAs);
			}

			for (const [, configuredAs] of cases) {
				const sealer = await fx.sealer({
					every: 5,
					sign: key,
					accessTable: configuredAs,
				});

				// Reset access hashes between independent table checks.
				await fx.exec("DELETE FROM events_access_hashes");
				await fx.exec("DELETE FROM events_seals");

				const sealed = await Effect.runPromise(sealer.sealNow);

				expect(sealed).toHaveLength(1);
				expect(
					await fx.verify({ verifier: key }, { accessTable: configuredAs }),
				).toMatchObject({
					status: "sound",
					verifiedAccesses: 1,
					unsealedAccesses: 0,
				});
			}
		});

		it("upgrades an existing integrity schema with signed event seals and pre-existing access rows", async () => {
			await writeCounters(1, 2);

			const sealer = await fx.sealer({ every: 2, sign: key });

			await Effect.runPromise(sealer.catchUp);

			// Simulate an existing deployment created before events_access_hashes existed.
			await fx.exec("DROP TABLE events_access_hashes");
			await fx.installAccess();
			await fx.writeAccesses(2);

			// Re-running the installer adds the access hashes table without touching existing seals.
			await fx.installSealer();
			await Effect.runPromise(sealer.sealNow);

			expect(await fx.verify({ verifier: key })).toMatchObject({
				status: "sound",
				sealCount: 2,
				verifiedEvents: 2,
				verifiedAccesses: 2,
				unsealed: 0,
				unsealedAccesses: 0,
			});
		});

		it("seals and verifies access records past seq 10 through step, catchUp, sealNow and anchored verify", async () => {
			await fx.installAccess();
			await fx.writeAccesses(14);

			const sealer = await fx.sealer({ every: 4, sign: key });
			const first = await Effect.runPromise(sealer.step);

			expect(first?.sealSeq).toBe(1);

			const caughtUp = await Effect.runPromise(sealer.catchUp);

			expect(caughtUp.map((seal) => seal.sealSeq)).toEqual([2, 3]);

			const flushed = await Effect.runPromise(sealer.sealNow);

			expect(flushed.map((seal) => seal.sealSeq)).toEqual([4]);

			const full = await fx.verify({ verifier: key });

			expect(full).toMatchObject({
				status: "sound",
				sealCount: 4,
				lastSealSeq: 4,
				verifiedAccesses: 14,
				unsealedAccesses: 0,
				accessSealedTo: 14,
			});

			// Anchor past seq 10 (seal 3 covers seq 9..12) and verify seal 4 (seq 13..14).
			const anchoredBySeal = await fx.verify({
				verifier: key,
				afterSealSeq: 3,
			});

			expect(anchoredBySeal).toMatchObject({
				status: "sound",
				sealCount: 1,
				lastSealSeq: 4,
				verifiedAccesses: 2,
				unsealedAccesses: 0,
				accessSealedTo: 14,
			});

			// Write events and more accesses so `from` anchors past seq 10 too.
			await writeCounters(1, 2, "a");
			await fx.writeAccesses(2);

			const eventSeal = await Effect.runPromise(sealer.sealNow);

			expect(eventSeal.map((seal) => seal.sealSeq)).toEqual([5]);

			await writeCounters(1, 2, "b");
			await fx.writeAccesses(2);
			await Effect.runPromise(sealer.sealNow);

			const anchoredByPos = await fx.verify({
				verifier: key,
				from: eventSeal[0]?.position,
			});

			expect(anchoredByPos).toMatchObject({
				status: "sound",
				sealCount: 1,
				lastSealSeq: 6,
				verifiedEvents: 2,
				verifiedAccesses: 2,
				unsealed: 0,
				unsealedAccesses: 0,
				accessSealedTo: 18,
			});
		});
	});
});

describe("concurrent access-only batch sealing", () => {
	it("returns undefined instead of failing when another batch sealer commits an access-only seal mid-step", async () => {
		const [, open] = asyncSqliteDrivers[0]!;
		const handle = await open();

		try {
			const baseDb = handle.db;
			const baseLayer = Layer.succeed(SqliteAsyncDatabase, baseDb);

			await baseDb.batch(
				makeSqliteEventStoreSchemaSql().map((sql) => ({ sql })),
			);
			await Effect.runPromise(
				installSqliteAsyncLogSealer().pipe(Effect.provide(baseLayer)),
			);
			await Effect.runPromise(
				installSqliteAsyncSubjectAccess().pipe(Effect.provide(baseLayer)),
			);
			await Effect.runPromise(
				withAccess(
					{ actor: "dr-1", purpose: "treatment" },
					recordAccess("pat-1", { what: { readModel: "chart" } }),
				).pipe(
					Effect.provide(
						layerSqliteAsyncAccessLog().pipe(Layer.provide(baseLayer)),
					),
				),
			);

			const paused = Promise.withResolvers<void>();
			const resume = Promise.withResolvers<void>();
			let intercepted = false;

			const delayedDb: typeof baseDb = {
				...baseDb,
				all: async <T>(sql: string, ...params: ReadonlyArray<unknown>) => {
					const rows = await baseDb.all<T>(sql, ...params);

					if (
						(!intercepted && sql.includes('FROM "subject_access" AS sa')) ||
						(!intercepted && sql.includes("FROM subject_access AS sa"))
					) {
						intercepted = true;
						paused.resolve();
						await resume.promise;
					}

					return rows;
				},
			};

			const sealerA = await Effect.runPromise(
				makeSqliteBatchLogSealer({ every: 1, sign: key }).pipe(
					Effect.provide(Layer.succeed(SqliteAsyncDatabase, delayedDb)),
				),
			);

			const sealerB = await Effect.runPromise(
				makeSqliteBatchLogSealer({ every: 1, sign: key }).pipe(
					Effect.provide(baseLayer),
				),
			);

			const stepA = Effect.runPromise(sealerA.step);

			await paused.promise;

			const sealB = await Effect.runPromise(sealerB.step);

			expect(sealB?.sealSeq).toBe(1);

			resume.resolve();

			const sealA = await stepA;

			expect(sealA).toBeUndefined();

			const retryA = await Effect.runPromise(sealerA.step);

			expect(retryA).toBeUndefined();

			const report = await Effect.runPromise(
				Effect.flatMap(makeSqliteAsyncLogVerifier(), (each) =>
					each.verifyLog({ verifier: key }),
				).pipe(Effect.provide(baseLayer)),
			);

			expect(report).toMatchObject({
				status: "sound",
				sealCount: 1,
				verifiedAccesses: 1,
				unsealedAccesses: 0,
			});
		} finally {
			handle.close();
		}
	});
});
