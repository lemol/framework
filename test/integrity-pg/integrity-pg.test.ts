import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	installPgEventStore,
	installSchema,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	type Seal,
	type SealSigner,
	ed25519Seal,
	ed25519SealVerifier,
	generateEd25519SealKeyPair,
	hashAccessRecord,
	hashPayload,
	hmacSeal,
} from "@lemol/framework/integrity";
import {
	type PgLogSealerOptions,
	installPgLogSealer,
	layerPgLogSealer,
	makePgLogSealer,
	makePgLogVerifier,
	makePgRevokeEventsWriteSql,
	verifyPgLog,
} from "@lemol/framework/integrity-pg";
import {
	SubjectKeys,
	encrypted,
	recordAccess,
	withAccess,
} from "@lemol/framework/privacy";
import {
	installPgSubjectAccess,
	installPgSubjectKeys,
	layerPgAccessLog,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import { Effect, Layer, Redacted, type Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type Counter,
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
import { eventually } from "../support/eventually";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";

const key = hmacSeal(Redacted.make("seal-key-1"));
const otherKey = hmacSeal(Redacted.make("seal-key-2"));

const counters = makePgRepository<string, Counter, CounterEvent>(counterConfig);

/** `aggregates` counters, each written `each` times, one append per event. */
const writeCounters = (aggregates: number, each: number, prefix = "c") =>
	Effect.gen(function* () {
		const repository = yield* counters;

		for (let version = 0; version < each; version++) {
			for (let n = 1; n <= aggregates; n++) {
				const id = `${prefix}-${n}`;

				yield* repository.save(
					id,
					version,
					[counted(id, BigInt(version + 1))],
					metadata,
				);
			}
		}
	});

interface EventRowSummary {
	readonly event_id: string;
	readonly aggregate_id: string;
	readonly version: number;
	readonly global_seq: string;
	readonly transaction_text: string;
}

const eventRows = Effect.flatMap(Effect.service(SqlClient), (sql) =>
	sql<EventRowSummary>`
		SELECT event_id::text AS event_id, aggregate_id, version,
			global_seq::text AS global_seq, transaction_id::text AS transaction_text
		FROM events ORDER BY transaction_id, global_seq
	`.pipe(
		Effect.map((rows) =>
			rows.map((row) => ({ ...row, version: Number(row.version) })),
		),
	),
);

const exec = (statement: string) =>
	Effect.flatMap(Effect.service(SqlClient), (sql) =>
		Effect.asVoid(sql.unsafe(statement)),
	);

const sealsOf = (options: Partial<PgLogSealerOptions> = {}) => {
	const offered: Array<Seal> = [];

	const sealer = makePgLogSealer({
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

describe.skipIf(!pgAvailable)("integrity on Postgres", () => {
	let pg: PgFixture;

	beforeEach(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgLogSealer());
	});

	afterEach(() => pg.teardown());

	describe("the sealer", () => {
		it("seals every N events, chains each seal to the last and offers each one", async () => {
			const { sealer, offered } = sealsOf();

			const out = await pg.run(
				Effect.gen(function* () {
					yield* writeCounters(3, 4);

					const seals = yield* Effect.flatMap(sealer, (each) => each.catchUp);
					const report = yield* verifyPgLog({ verifier: key });

					return { seals, report, events: yield* eventRows };
				}),
			);

			expect(out.seals.map((seal) => seal.sealSeq)).toEqual([1, 2]);
			expect(out.seals.map((seal) => seal.eventCount)).toEqual([5, 5]);
			expect(out.seals[1]?.previousHash).toBe(out.seals[0]?.sealHash);
			expect(out.seals.every((seal) => seal.signature !== undefined)).toBe(
				true,
			);
			expect(offered).toEqual([...out.seals]);

			const tenth = out.events[9];

			expect(out.seals[1]?.position).toEqual({
				globalSeq: Number(tenth?.global_seq),
				transactionId: tenth?.transaction_text,
			});
			expect(out.report).toMatchObject({
				status: "sound",
				sealCount: 2,
				verifiedEvents: 10,
				unsealed: 2,
				sealedTo: out.seals[1]?.position,
			});
		});

		it("sealNow seals what is left, fewer than N, and new events wait for the next seal", async () => {
			const { sealer } = sealsOf();

			const out = await pg.run(
				Effect.gen(function* () {
					const each = yield* sealer;

					yield* writeCounters(1, 7);

					// catchUp seals whole batches only, so the first five seal
					// as one however the horizon moves; sealNow seals the rest.
					const first = [...(yield* each.catchUp), ...(yield* each.sealNow)];
					const empty = yield* each.sealNow;

					yield* writeCounters(1, 1, "later");

					const before = yield* verifyPgLog();

					return { first, empty, before };
				}),
			);

			expect(out.first.map((seal) => seal.eventCount)).toEqual([5, 2]);
			expect(out.empty).toEqual([]);
			expect(out.before).toMatchObject({
				status: "sound",
				verifiedEvents: 7,
				unsealed: 1,
			});
		});

		// The retry waits out a transaction open anywhere in the database, so
		// this allows time for another run's to clear.
		it("seals nothing until N events are there, then step seals once", async () => {
			const { sealer } = sealsOf();

			const out = await pg.run(
				Effect.gen(function* () {
					const each = yield* sealer;

					yield* writeCounters(1, 4);

					const early = yield* each.step;

					yield* writeCounters(1, 1, "fifth");

					// Another transaction anywhere in the database can hold the
					// horizon back for seconds, so retry until the fifth event
					// is final. The usual run seals on the first step.
					const deadline = Date.now() + 20_000;

					let due: Seal | undefined;

					while (due === undefined && Date.now() < deadline) {
						due = yield* eventually(each.step, (seal) => seal !== undefined);
					}

					return { early, due };
				}),
			);

			expect(out.early).toBeUndefined();
			expect(out.due?.eventCount).toBe(5);
		}, 30_000);

		it("three nodes sealing at once make one chain of seals", async () => {
			await pg.run(writeCounters(5, 6));

			const nodes = await Promise.all([
				pg.node(Layer.empty),
				pg.node(Layer.empty),
				pg.node(Layer.empty),
			]);

			const sealed = await Promise.all(
				nodes.map((node) =>
					node.run(
						Effect.flatMap(
							makePgLogSealer({ every: 3, sign: key }),
							(sealer) => sealer.catchUp,
						),
					),
				),
			);

			const all = sealed.flat().toSorted((a, b) => a.sealSeq - b.sealSeq);

			expect(all.map((seal) => seal.sealSeq)).toEqual([
				1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
			]);

			for (let n = 1; n < all.length; n++) {
				expect(all[n]?.previousHash).toBe(all[n - 1]?.sealHash ?? "");
			}

			const out = await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					const hashes = yield* sql<{ readonly n: string; readonly d: string }>`
						SELECT count(*)::text AS n, count(DISTINCT global_seq)::text AS d
						FROM events_hashes
					`;

					return { hashes, report: yield* verifyPgLog({ verifier: key }) };
				}),
			);

			expect(out.hashes[0]).toEqual({ n: "30", d: "30" });
			expect(out.report).toMatchObject({
				status: "sound",
				sealCount: 10,
				verifiedEvents: 30,
				unsealed: 0,
			});
		});

		it("runs in the background as a layer", async () => {
			const node = await pg.node(
				layerPgLogSealer({ every: 2, interval: "10 millis" }),
			);

			await pg.run(writeCounters(1, 4));

			const report = await node.run(
				Effect.gen(function* () {
					while (true) {
						const each = yield* verifyPgLog();

						if (each.status === "sound" && each.sealCount === 2) return each;

						yield* Effect.sleep("10 millis");
					}
				}).pipe(Effect.timeout("5 seconds")),
			);

			expect(report).toMatchObject({ status: "sound", verifiedEvents: 4 });
		});
	});

	describe("verifyLog", () => {
		/** Twelve events in seals of five, the last two unsealed. */
		const sealedLog = Effect.gen(function* () {
			yield* writeCounters(3, 4);

			const sealer = yield* makePgLogSealer({ every: 5, sign: key });

			yield* sealer.catchUp;

			return yield* eventRows;
		});

		const tamper = async (statement: (target: EventRowSummary) => string) =>
			pg.run(
				Effect.gen(function* () {
					const events = yield* sealedLog;
					const target = events[6] as EventRowSummary;

					yield* exec(statement(target));

					return { target, report: yield* verifyPgLog({ verifier: key }) };
				}),
			);

		const at = (target: EventRowSummary) => ({
			globalSeq: Number(target.global_seq),
			transactionId: target.transaction_text,
		});

		it("finds a payload changed by SQL, at that event", async () => {
			const out = await tamper(
				(target) =>
					`UPDATE events SET payload = jsonb_set(payload, '{amount}', '"999"') WHERE event_id = '${target.event_id}'`,
			);

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "altered",
				eventId: out.target.event_id,
				at: at(out.target),
				sealSeq: 2,
			});
			expect(
				out.report.status === "broken" ? out.report.verifiedTo : undefined,
			).toBeDefined();
		});

		it("finds a metadata value changed by SQL", async () => {
			const out = await tamper(
				(target) =>
					`UPDATE events SET metadata = jsonb_set(metadata, '{actor}', '"mallory"') WHERE event_id = '${target.event_id}'`,
			);

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "altered",
				eventId: out.target.event_id,
			});
		});

		it("finds an event type changed by SQL", async () => {
			const out = await tamper(
				(target) =>
					`UPDATE events SET event_type = 'Reset' WHERE event_id = '${target.event_id}'`,
			);

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "altered",
				eventId: out.target.event_id,
			});
		});

		it("finds an occurred_at changed by SQL", async () => {
			const out = await tamper(
				(target) =>
					`UPDATE events SET occurred_at = occurred_at - interval '1 day' WHERE event_id = '${target.event_id}'`,
			);

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "altered",
				eventId: out.target.event_id,
			});
		});

		it("finds a deleted event", async () => {
			const out = await tamper(
				(target) => `DELETE FROM events WHERE event_id = '${target.event_id}'`,
			);

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "missing",
				eventId: out.target.event_id,
				at: at(out.target),
			});
		});

		it("finds a whole aggregate deleted, at its first event", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					const events = yield* sealedLog;

					yield* exec(`DELETE FROM events WHERE aggregate_id = 'c-2'`);

					return { events, report: yield* verifyPgLog() };
				}),
			);

			const first = out.events.find((event) => event.aggregate_id === "c-2");

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "missing",
				eventId: first?.event_id,
				sealSeq: 1,
			});
		});

		it("finds two events with their positions swapped", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					const events = yield* sealedLog;
					const a = events[1] as EventRowSummary;
					const b = events[3] as EventRowSummary;

					yield* exec(
						`UPDATE events SET transaction_id = CASE event_id
							WHEN '${a.event_id}' THEN '${b.transaction_text}'::xid8
							ELSE '${a.transaction_text}'::xid8 END
						WHERE event_id IN ('${a.event_id}', '${b.event_id}')`,
					);

					return { a, report: yield* verifyPgLog() };
				}),
			);

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "out_of_order",
				eventId: out.a.event_id,
				sealSeq: 1,
			});
		});

		it("finds an event slipped into a sealed range", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					const events = yield* sealedLog;
					const second = events[1] as EventRowSummary;

					yield* exec(
						`INSERT INTO events (transaction_id, event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
						VALUES ('${second.transaction_text}'::xid8, gen_random_uuid(), 'Counter', 'forged', 1, 'Counted', 1, '{"_tag":"Counted","id":"forged","amount":"1"}', '{}', now())`,
					);

					return yield* verifyPgLog();
				}),
			);

			expect(out).toMatchObject({
				status: "broken",
				kind: "altered",
				sealSeq: 1,
			});
		});

		it("finds an event changed together with its stored hash, at its seal", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					const events = yield* sealedLog;
					const target = events[2] as EventRowSummary;

					yield* exec(
						`UPDATE events SET event_type = 'Reset' WHERE event_id = '${target.event_id}'`,
					);
					// What the verifier recomputes, written where it compares.
					const sql = yield* SqlClient;
					const verifier = yield* makePgLogVerifier();
					const recomputed = yield* verifier.hashOf(target.event_id);

					yield* sql`
						UPDATE events_hashes
						SET envelope_hash = ${recomputed?.envelopeHash ?? ""},
							event_hash = ${recomputed?.eventHash ?? ""}
						WHERE event_id = ${target.event_id}::uuid
					`;

					return yield* verifyPgLog();
				}),
			);

			expect(out).toMatchObject({
				status: "broken",
				kind: "altered",
				sealSeq: 1,
			});
		});

		it("refuses a seal signed with another key", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* sealedLog;

					return {
						wrong: yield* verifyPgLog({ verifier: otherKey }),
						right: yield* verifyPgLog({ verifier: key }),
					};
				}),
			);

			expect(out.wrong).toMatchObject({
				status: "broken",
				kind: "invalid_signature",
				sealSeq: 1,
			});
			expect(out.right.status).toBe("sound");
		});

		it("verifies Ed25519 seals with the public key alone", async () => {
			const pair = generateEd25519SealKeyPair();
			const other = generateEd25519SealKeyPair();
			const signer: SealSigner = ed25519Seal(pair.privateKey);

			const out = await pg.run(
				Effect.gen(function* () {
					yield* writeCounters(1, 5);

					const sealer = yield* makePgLogSealer({ every: 5, sign: signer });

					yield* sealer.catchUp;

					return {
						right: yield* verifyPgLog({
							verifier: ed25519SealVerifier(pair.publicKey),
						}),
						wrong: yield* verifyPgLog({
							verifier: ed25519SealVerifier(other.publicKey),
						}),
					};
				}),
			);

			expect(out.right.status).toBe("sound");
			expect(out.wrong).toMatchObject({ kind: "invalid_signature" });
		});

		it("refuses an unsigned seal when a verifier is given", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* writeCounters(1, 5);

					const sealer = yield* makePgLogSealer({ every: 5 });

					yield* sealer.catchUp;

					return yield* verifyPgLog({ verifier: key });
				}),
			);

			expect(out).toMatchObject({ kind: "invalid_signature", sealSeq: 1 });
		});

		it("finds a seal removed from the database when the seals kept outside say so", async () => {
			const { sealer, offered } = sealsOf();

			const out = await pg.run(
				Effect.gen(function* () {
					yield* writeCounters(2, 5);
					yield* Effect.flatMap(sealer, (each) => each.catchUp);

					const sound = yield* verifyPgLog({ externalSeals: offered });

					yield* exec(`DELETE FROM events_seals WHERE seal_seq = 2`);

					return {
						sound,
						alone: yield* verifyPgLog(),
						checked: yield* verifyPgLog({ externalSeals: offered }),
					};
				}),
			);

			expect(out.sound.status).toBe("sound");
			// Without the seals kept outside, a removed last seal only leaves its
			// events unsealed.
			expect(out.alone).toMatchObject({ status: "sound", unsealed: 5 });
			expect(out.checked).toMatchObject({
				status: "broken",
				kind: "broken_chain",
				sealSeq: 2,
			});
		});

		it("finds a seal whose chain is broken", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* sealedLog;
					yield* exec(
						`UPDATE events_seals SET previous_hash = repeat('f', 64) WHERE seal_seq = 2`,
					);

					return yield* verifyPgLog();
				}),
			);

			expect(out).toMatchObject({
				status: "broken",
				kind: "broken_chain",
				sealSeq: 2,
			});
		});

		it("verifies from and to a position", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* writeCounters(3, 5);

					const sealer = yield* makePgLogSealer({ every: 5 });
					const seals = yield* sealer.catchUp;

					return {
						seals,
						middle: yield* verifyPgLog({
							from: seals[0]?.position,
							to: seals[1]?.position,
						}),
					};
				}),
			);

			expect(out.middle).toMatchObject({
				status: "sound",
				sealCount: 1,
				verifiedEvents: 5,
				sealedTo: out.seals[1]?.position,
			});
		});
	});

	describe("changes that are meant", () => {
		it("reports a tombstoned aggregate as tombstoned, sealed in its turn", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* writeCounters(2, 3);

					const sealer = yield* makePgLogSealer({ every: 3, sign: key });

					yield* sealer.catchUp;

					const repository = yield* counters;

					yield* repository.tombstone("c-1");

					const pending = yield* verifyPgLog({ verifier: key });
					const sealed = yield* sealer.sealNow;
					const after = yield* verifyPgLog({ verifier: key });

					return { pending, sealed, after };
				}),
			);

			expect(out.pending).toMatchObject({
				status: "sound",
				verifiedEvents: 3,
				tombstoned: [
					{ aggregateType: "Counter", aggregateId: "c-1", sealed: false },
				],
			});
			expect(out.sealed.map((seal) => seal.eventCount)).toEqual([0]);
			expect(out.after).toMatchObject({
				status: "sound",
				sealCount: 3,
				tombstoned: [
					{ aggregateType: "Counter", aggregateId: "c-1", sealed: true },
				],
			});
		});

		it("verifies an archived aggregate's events", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* writeCounters(2, 2);

					const repository = yield* counters;

					yield* repository.archive("c-1");

					const sealer = yield* makePgLogSealer({ every: 2 });

					yield* sealer.catchUp;
					yield* repository.archive("c-2");

					return yield* verifyPgLog();
				}),
			);

			expect(out).toMatchObject({
				status: "sound",
				sealCount: 2,
				verifiedEvents: 4,
				unsealed: 0,
			});
		});

		describe("a recorded rewrite", () => {
			const rewritesTable = `CREATE TABLE event_rewrites (
				event_id uuid NOT NULL,
				rewritten_at timestamptz NOT NULL,
				reason text NOT NULL,
				actor text NOT NULL,
				payload_hash_before text NOT NULL,
				payload_hash_after text NOT NULL
			)`;

			const rewrite = (record: boolean) =>
				Effect.gen(function* () {
					yield* installSchema([rewritesTable]);
					yield* writeCounters(1, 5);

					const sealer = yield* makePgLogSealer({ every: 5, sign: key });

					yield* sealer.catchUp;

					const sql = yield* SqlClient;
					const target = (yield* eventRows)[2] as EventRowSummary;

					const [before] = yield* sql<{ readonly payload: string }>`
						SELECT payload::text AS payload FROM events WHERE event_id = ${target.event_id}::uuid
					`;

					const old = JSON.parse(before?.payload ?? "null") as Schema.Json;
					const next = { ...(old as object), amount: "redacted" };

					yield* sql`
						UPDATE events SET payload = ${JSON.stringify(next)}::text::jsonb
						WHERE event_id = ${target.event_id}::uuid
					`;

					if (record) {
						yield* sql`
							INSERT INTO event_rewrites VALUES (
								${target.event_id}::uuid, now(), 'redaction', 'dpo',
								${hashPayload(old)}, ${hashPayload(next)}
							)
						`;
					}

					const pending = yield* verifyPgLog({ verifier: key });
					const sealed = yield* sealer.sealNow;
					const after = yield* verifyPgLog({ verifier: key });

					return { target, pending, sealed, after };
				});

			it("is reported as a rewrite, not as tampering, and sealed in its turn", async () => {
				const out = await pg.run(rewrite(true));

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
				const out = await pg.run(rewrite(false));

				expect(out.pending).toMatchObject({
					status: "broken",
					kind: "altered",
					eventId: out.target.event_id,
				});
			});
		});

		it("a key destroyed for a subject breaks nothing", async () => {
			await pg.run(installPgSubjectKeys());

			const node = await pg.node(
				layerPgSubjectKeys({ cacheFor: "1 hour" }).pipe(
					Layer.provideMerge(wrapLayer),
				),
			);

			const out = await node.run(
				Effect.gen(function* () {
					const customers = yield* makePgRepository({
						...customerSource,
						protect: encrypted(),
						evolve: evolveCustomer,
						initial: initialCustomer,
					});

					yield* customers.save(
						"cus-1",
						0,
						[registered("cus-1", "Alice", "alice@example.com")],
						customerMetadata,
					);
					yield* customers.save(
						"cus-2",
						0,
						[registered("cus-2", "Bob", "bob@example.com")],
						customerMetadata,
					);

					const sealer = yield* makePgLogSealer({ every: 2, sign: key });

					yield* sealer.catchUp;

					const keys = yield* SubjectKeys;

					yield* keys.destroy("cus-1");

					return yield* verifyPgLog({ verifier: key });
				}),
			);

			expect(out).toMatchObject({
				status: "sound",
				verifiedEvents: 2,
				unsealed: 0,
			});
		});
	});

	describe("refusing the write", () => {
		it("revokes UPDATE and DELETE on the events table from the application's role", async () => {
			const role = `app_${crypto.randomUUID().replaceAll("-", "")}`;

			const statements = makePgRevokeEventsWriteSql(role);

			expect(statements[0]).toBe(
				`REVOKE UPDATE, DELETE, TRUNCATE ON "events" FROM "${role}"`,
			);
			expect(statements.length).toBe(2);
			expect(statements[1]).toContain(`"subject_access"`);

			try {
				const out = await pg.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						yield* writeCounters(1, 1);
						yield* sql.unsafe(`CREATE ROLE "${role}" NOLOGIN`);
						yield* sql.unsafe(
							`GRANT USAGE ON SCHEMA "${pg.schema}" TO "${role}"`,
						);
						yield* sql.unsafe(
							`GRANT SELECT, INSERT, UPDATE, DELETE ON events TO "${role}"`,
						);
						yield* installSchema(makePgRevokeEventsWriteSql(role));

						const as = (statement: string) =>
							sql
								.withTransaction(
									Effect.andThen(
										sql.unsafe(`SET LOCAL ROLE "${role}"`),
										sql.unsafe(statement),
									),
								)
								.pipe(
									Effect.as("allowed"),
									Effect.catch((error) =>
										Effect.succeed(
											`${error.reason._tag}: ${String(error.reason.cause)}`,
										),
									),
								);

						return {
							select: yield* as(`SELECT count(*) FROM events`),
							update: yield* as(`UPDATE events SET event_type = 'x'`),
							remove: yield* as(`DELETE FROM events`),
						};
					}),
				);

				expect(out.select).toBe("allowed");
				expect(out.update).toContain("AuthorizationError");
				expect(out.update).toContain("permission denied");
				expect(out.remove).toContain("AuthorizationError");
				expect(out.remove).toContain("permission denied");
			} finally {
				await pg.run(
					Effect.flatMap(Effect.service(SqlClient), (sql) =>
						Effect.ignore(
							sql.unsafe(
								`DROP OWNED BY "${role}"; DROP ROLE IF EXISTS "${role}"`,
							),
						),
					),
				);
			}
		});

		it("revokes UPDATE, DELETE and TRUNCATE on subject_access from the application's role", async () => {
			const role = `app_${crypto.randomUUID().replaceAll("-", "")}`;

			try {
				const out = await pg.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						yield* installPgSubjectAccess();
						yield* withAccess(
							{ actor: "dr-1", purpose: "treatment" },
							recordAccess("pat-1", {
								what: { readModel: "chart" },
							}),
						).pipe(Effect.provide(layerPgAccessLog()));

						// Drop the append-only triggers so the grant itself is what refuses.
						yield* sql.unsafe(
							`DROP TRIGGER subject_access_append_only ON subject_access`,
						);
						yield* sql.unsafe(
							`DROP TRIGGER subject_access_no_truncate ON subject_access`,
						);

						yield* sql.unsafe(`CREATE ROLE "${role}" NOLOGIN`);
						yield* sql.unsafe(
							`GRANT USAGE ON SCHEMA "${pg.schema}" TO "${role}"`,
						);
						yield* sql.unsafe(
							`GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON subject_access TO "${role}"`,
						);
						yield* sql.unsafe(
							`GRANT USAGE, SELECT ON SEQUENCE subject_access_seq_seq TO "${role}"`,
						);
						yield* installSchema(makePgRevokeEventsWriteSql(role));

						const as = (statement: string) =>
							sql
								.withTransaction(
									Effect.andThen(
										sql.unsafe(`SET LOCAL ROLE "${role}"`),
										sql.unsafe(statement),
									),
								)
								.pipe(
									Effect.as("allowed"),
									Effect.catch((error) =>
										Effect.succeed(
											`${error.reason._tag}: ${String(error.reason.cause)}`,
										),
									),
								);

						return {
							select: yield* as(`SELECT count(*) FROM subject_access`),
							update: yield* as(`UPDATE subject_access SET actor = 'mallory'`),
							remove: yield* as(`DELETE FROM subject_access`),
							truncate: yield* as(`TRUNCATE subject_access`),
						};
					}),
				);

				expect(out.select).toBe("allowed");
				expect(out.update).toContain("AuthorizationError");
				expect(out.update).toContain("permission denied");
				expect(out.remove).toContain("AuthorizationError");
				expect(out.remove).toContain("permission denied");
				expect(out.truncate).toContain("AuthorizationError");
				expect(out.truncate).toContain("permission denied");
			} finally {
				await pg.run(
					Effect.flatMap(Effect.service(SqlClient), (sql) =>
						Effect.ignore(
							sql.unsafe(
								`DROP OWNED BY "${role}"; DROP ROLE IF EXISTS "${role}"`,
							),
						),
					),
				);
			}
		});

		it("revokes writes on schema-qualified access tables and roles with dollar delimiters", async () => {
			const suffix = crypto.randomUUID().replaceAll("-", "");
			const role = `app$revoke$${suffix}`;
			const qualifiedTable = `${pg.schema}.audit$$records`;

			try {
				const out = await pg.run(
					Effect.gen(function* () {
						const sql = yield* SqlClient;

						yield* sql.unsafe(
							`CREATE TABLE "${pg.schema}"."audit$$records" (seq bigserial PRIMARY KEY, actor text)`,
						);
						yield* sql.unsafe(`CREATE ROLE "${role}" NOLOGIN`);
						yield* sql.unsafe(
							`GRANT USAGE ON SCHEMA "${pg.schema}" TO "${role}"`,
						);
						yield* sql.unsafe(
							`GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON "${pg.schema}"."audit$$records" TO "${role}"`,
						);
						yield* installSchema(
							makePgRevokeEventsWriteSql(role, "events", qualifiedTable),
						);

						const as = (statement: string) =>
							sql
								.withTransaction(
									Effect.andThen(
										sql.unsafe(`SET LOCAL ROLE "${role}"`),
										sql.unsafe(statement),
									),
								)
								.pipe(
									Effect.as("allowed"),
									Effect.catch((error) =>
										Effect.succeed(
											`${error.reason._tag}: ${String(error.reason.cause)}`,
										),
									),
								);

						return {
							select: yield* as(
								`SELECT count(*) FROM "${pg.schema}"."audit$$records"`,
							),
							update: yield* as(
								`UPDATE "${pg.schema}"."audit$$records" SET actor = 'mallory'`,
							),
							remove: yield* as(`DELETE FROM "${pg.schema}"."audit$$records"`),
						};
					}),
				);

				expect(out.select).toBe("allowed");
				expect(out.update).toContain("permission denied");
				expect(out.remove).toContain("permission denied");
			} finally {
				await pg.run(
					Effect.flatMap(Effect.service(SqlClient), (sql) =>
						Effect.ignore(
							sql.unsafe(
								`DROP OWNED BY "${role}"; DROP ROLE IF EXISTS "${role}"`,
							),
						),
					),
				);
			}
		});
	});

	describe("access record sealing", () => {
		interface AccessRowSummary {
			readonly seq: number;
			readonly id: string;
		}

		const accessRows = Effect.flatMap(Effect.service(SqlClient), (sql) =>
			sql<{
				readonly seq: string;
				readonly id: string;
			}>`
				SELECT sa.seq::text AS seq, sa.id
				FROM subject_access AS sa
				ORDER BY sa.seq
			`.pipe(
				Effect.map((rows): ReadonlyArray<AccessRowSummary> =>
					rows.map((row) => ({
						seq: Number(row.seq),
						id: row.id,
					})),
				),
			),
		);

		const writeAccesses = (count: number) =>
			Effect.gen(function* () {
				for (let n = 1; n <= count; n++) {
					yield* withAccess(
						{ actor: `dr-${n}`, purpose: "treatment" },
						recordAccess(`pat-${n}`, {
							what: { readModel: "chart" },
						}),
					);
				}
			}).pipe(Effect.provide(layerPgAccessLog()));

		const dropAccessTriggers = Effect.gen(function* () {
			yield* exec(`DROP TRIGGER subject_access_append_only ON subject_access`);
			yield* exec(`DROP TRIGGER subject_access_no_truncate ON subject_access`);
		});

		const sealedAccesses = Effect.gen(function* () {
			yield* installPgSubjectAccess();
			yield* writeCounters(1, 2);
			yield* writeAccesses(7);

			const { sealer, offered } = sealsOf({ every: 3 });
			const created = yield* sealer;
			const seals = yield* created.catchUp;

			return { seals, offered, rows: yield* accessRows };
		});

		it("seals subject_access rows in seq order with the same signing and onSeal", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					const { seals, offered, rows } = yield* sealedAccesses;
					const report = yield* verifyPgLog({
						verifier: key,
						externalSeals: offered,
					});

					return { seals, offered, rows, report };
				}),
			);

			// 7 accesses with every=3 -> 2 full seals (3 + 3), 1 unsealed.
			expect(out.seals.map((seal) => seal.sealSeq)).toEqual([1, 2]);
			expect(out.offered).toEqual([...out.seals]);
			expect(out.report).toMatchObject({
				status: "sound",
				sealCount: 2,
				verifiedEvents: 2,
				unsealed: 0,
				verifiedAccesses: 6,
				unsealedAccesses: 1,
				accessSealedTo: out.rows[5]?.seq,
			});
		});

		it("reports an access record altered by SQL", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					const { offered, rows } = yield* sealedAccesses;
					const target = rows[2] as AccessRowSummary;

					yield* dropAccessTriggers;
					yield* exec(
						`UPDATE subject_access SET actor = 'mallory' WHERE id = '${target.id}'`,
					);

					return {
						target,
						report: yield* verifyPgLog({
							verifier: key,
							externalSeals: offered,
						}),
					};
				}),
			);

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "altered",
				accessId: out.target.id,
				accessSeq: out.target.seq,
				sealSeq: 1,
			});
		});

		it("reports an access record altered together with its stored hash, at its seal", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;
					const { offered, rows } = yield* sealedAccesses;
					const target = rows[2] as AccessRowSummary;

					yield* dropAccessTriggers;
					yield* exec(
						`UPDATE subject_access SET actor = 'mallory' WHERE id = '${target.id}'`,
					);

					const altered = yield* sql<{
						readonly id: string;
						readonly subject: string;
						readonly actor: string | null;
						readonly purpose: string | null;
						readonly emergency: boolean;
						readonly what: string;
						readonly at: string;
						readonly instance: string;
						readonly kind: string;
					}>`
						SELECT id, subject, actor, purpose, emergency, what::text AS what,
							to_char(at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS at,
							instance, kind
						FROM subject_access WHERE id = ${target.id}
					`;

					const row = altered[0]!;
					const forgedHash = hashAccessRecord({
						...row,
						what: JSON.parse(row.what) as Schema.Json,
					});

					yield* exec(
						`UPDATE events_access_hashes SET access_hash = '${forgedHash}' WHERE access_id = '${target.id}'`,
					);

					return yield* verifyPgLog({
						verifier: key,
						externalSeals: offered,
					});
				}),
			);

			expect(out).toMatchObject({
				status: "broken",
				kind: "altered",
				sealSeq: 1,
			});
			expect(
				out.status === "broken" ? out.accessId : "unexpected",
			).toBeUndefined();
		});

		it("reports an access record deleted by SQL as missing", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					const { offered, rows } = yield* sealedAccesses;
					const target = rows[4] as AccessRowSummary;

					yield* dropAccessTriggers;
					yield* exec(`DELETE FROM subject_access WHERE id = '${target.id}'`);

					return {
						target,
						report: yield* verifyPgLog({
							verifier: key,
							externalSeals: offered,
						}),
					};
				}),
			);

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "missing",
				accessId: out.target.id,
				accessSeq: out.target.seq,
				sealSeq: 2,
			});
		});

		it("reports two access records with their seq swapped as out_of_order", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					const { rows } = yield* sealedAccesses;
					const a = rows[0] as AccessRowSummary;
					const b = rows[2] as AccessRowSummary;

					yield* dropAccessTriggers;
					yield* exec(
						`UPDATE subject_access SET seq = 9999 WHERE id = '${a.id}'`,
					);
					yield* exec(
						`UPDATE subject_access SET seq = ${a.seq} WHERE id = '${b.id}'`,
					);
					yield* exec(
						`UPDATE subject_access SET seq = ${b.seq} WHERE id = '${a.id}'`,
					);

					return { a, report: yield* verifyPgLog() };
				}),
			);

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "out_of_order",
				accessId: out.a.id,
				accessSeq: out.a.seq,
				sealSeq: 1,
			});
		});

		it("reports an access record inserted into a sealed seq gap", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* installPgSubjectAccess();
					yield* writeAccesses(1);
					// Advance the sequence past a gap (simulating a rolled-back tx).
					yield* exec(`SELECT nextval('subject_access_seq_seq')`);
					yield* writeAccesses(1);

					const sealer = yield* makePgLogSealer({ every: 5, sign: key });

					// catchUp waits until both accesses are final, so sealNow
					// seals them in one seal however the horizon moved.
					yield* sealer.catchUp;
					yield* sealer.sealNow;

					const rows = yield* accessRows;
					const first = rows[0] as AccessRowSummary;
					const gapSeq = first.seq + 1;

					yield* exec(
						`INSERT INTO subject_access (seq, id, subject, actor, purpose, emergency, what, at, instance, kind)
						VALUES (${gapSeq}, 'forged-access', 'pat-x', 'mallory', 'treatment', false, '{"kind":"read-model","model":"chart","id":"pat-x"}'::jsonb, now(), 'host:1', 'query')`,
					);

					return { gapSeq, report: yield* verifyPgLog({ verifier: key }) };
				}),
			);

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "altered",
				accessId: "forged-access",
				accessSeq: out.gapSeq,
				sealSeq: 1,
			});
		});

		it("seals remaining access records on sealNow even with no new events", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* installPgSubjectAccess();
					yield* writeAccesses(2);

					const sealer = yield* makePgLogSealer({ every: 5, sign: key });

					// catchUp waits until both accesses are final, so the
					// forced seal covers them together however the horizon moved.
					yield* sealer.catchUp;

					const sealed = yield* sealer.sealNow;
					const empty = yield* sealer.sealNow;
					const report = yield* verifyPgLog({ verifier: key });

					return { sealed, empty, report };
				}),
			);

			expect(out.sealed.map((seal) => seal.eventCount)).toEqual([0]);
			expect(out.empty).toEqual([]);
			expect(out.report).toMatchObject({
				status: "sound",
				sealCount: 1,
				verifiedEvents: 0,
				verifiedAccesses: 2,
				unsealedAccesses: 0,
			});
		});

		it("detects a sub-millisecond alteration to subject_access.at", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* installPgSubjectAccess();
					yield* writeAccesses(1);

					const sealer = yield* makePgLogSealer({ every: 1, sign: key });

					yield* sealer.sealNow;

					const rows = yield* accessRows;
					const target = rows[0] as AccessRowSummary;

					yield* dropAccessTriggers;
					yield* exec(
						`UPDATE subject_access SET at = at + interval '1 microsecond' WHERE id = '${target.id}'`,
					);

					return {
						target,
						report: yield* verifyPgLog({ verifier: key }),
					};
				}),
			);

			expect(out.report).toMatchObject({
				status: "broken",
				kind: "altered",
				accessId: out.target.id,
				accessSeq: out.target.seq,
				sealSeq: 1,
			});
		});

		it("reports an access record inserted at seq 0 before the first sealed record", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* installPgSubjectAccess();
					yield* writeAccesses(1);

					const sealer = yield* makePgLogSealer({ every: 1, sign: key });

					yield* sealer.sealNow;
					yield* exec(
						`INSERT INTO subject_access (seq, id, subject, actor, purpose, emergency, what, at, instance, kind)
						VALUES (0, 'forged-zero', 'pat-x', 'mallory', 'treatment', false, '{"kind":"read-model","model":"chart","id":"pat-x"}'::jsonb, now(), 'host:1', 'query')`,
					);

					return yield* verifyPgLog({ verifier: key });
				}),
			);

			expect(out).toMatchObject({
				status: "broken",
				kind: "altered",
				accessId: "forged-zero",
				accessSeq: 0,
				sealSeq: 1,
			});
		});

		it("resumes verification across consecutive access-only seals with afterSealSeq", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* installPgSubjectAccess();
					yield* writeAccesses(1);

					const sealer = yield* makePgLogSealer({ every: 5, sign: key });

					yield* sealer.sealNow;

					const first = yield* verifyPgLog({ verifier: key });

					yield* writeAccesses(1);
					yield* sealer.sealNow;

					const rows = yield* accessRows;
					const secondRow = rows[1] as AccessRowSummary;

					yield* dropAccessTriggers;
					yield* exec(
						`UPDATE subject_access SET actor = 'mallory' WHERE id = '${secondRow.id}'`,
					);

					const resumed = yield* verifyPgLog({
						verifier: key,
						afterSealSeq:
							first.status === "sound" ? first.lastSealSeq : undefined,
					});

					return { first, secondRow, resumed };
				}),
			);

			expect(out.first).toMatchObject({
				status: "sound",
				sealCount: 1,
				lastSealSeq: 1,
			});
			expect(out.resumed).toMatchObject({
				status: "broken",
				kind: "altered",
				accessId: out.secondRow.id,
				accessSeq: out.secondRow.seq,
				sealSeq: 2,
			});
		});

		it("bounds catchUp to the access tip captured on entry under continuous reads", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* installPgSubjectAccess();
					yield* writeAccesses(1);

					let inserted = 0;

					const sealer = yield* makePgLogSealer({
						every: 1,
						sign: key,
						onSeal: () =>
							Effect.gen(function* () {
								if (inserted >= 5) return;

								inserted++;
								yield* writeAccesses(1);
							}),
					});

					const seals = yield* sealer.catchUp;

					return { seals, inserted };
				}),
			);

			expect(out.seals.map((seal) => seal.sealSeq)).toEqual([1]);
			expect(out.inserted).toBe(1);
		});

		it("seals access records in strict seq order across concurrent overlapping transactions", async () => {
			await pg.run(installPgSubjectAccess());

			const runAccessTx = (
				acquireXidFirst: boolean,
				ready: PromiseWithResolvers<void>,
				proceed: PromiseWithResolvers<void>,
				abort: boolean,
			) =>
				pg.run(
					Effect.flatMap(Effect.service(SqlClient), (sql) =>
						sql.withTransaction(
							Effect.gen(function* () {
								if (acquireXidFirst) {
									yield* sql`SELECT pg_current_xact_id()::text`;
									ready.resolve();
									yield* Effect.promise(() => proceed.promise);
									yield* withAccess(
										{ actor: "tx-a", purpose: "treatment" },
										recordAccess("pat-a", { what: { readModel: "chart" } }),
									).pipe(Effect.provide(layerPgAccessLog()));
								} else {
									yield* withAccess(
										{ actor: "tx-b", purpose: "treatment" },
										recordAccess("pat-b", { what: { readModel: "chart" } }),
									).pipe(Effect.provide(layerPgAccessLog()));
									ready.resolve();
									yield* Effect.promise(() => proceed.promise);

									if (abort) return yield* Effect.fail("abort" as const);
								}
							}),
						),
					).pipe(Effect.catch(() => Effect.void)),
				);

			// Commit case: A acquires older XID, B allocates seq 1 with newer XID and
			// stays open, A allocates seq 2 with older XID and commits. seq 2 must be
			// held back until B finishes, then both seal in strict seq order (1, 2).
			const aReady = Promise.withResolvers<void>();
			const aProceed = Promise.withResolvers<void>();
			const bReady = Promise.withResolvers<void>();
			const bProceed = Promise.withResolvers<void>();

			const txA = runAccessTx(true, aReady, aProceed, false);
			let txB: Promise<void> | undefined;

			try {
				await aReady.promise;

				txB = runAccessTx(false, bReady, bProceed, false);

				await bReady.promise;
				aProceed.resolve();
				await txA;

				const whileOpen = await pg.run(
					Effect.gen(function* () {
						const sealer = yield* makePgLogSealer({ every: 1, sign: key });

						return yield* sealer.step;
					}),
				);

				expect(whileOpen).toBeUndefined();
			} finally {
				aProceed.resolve();
				bProceed.resolve();
				await txA;

				if (txB !== undefined) await txB;
			}

			const afterCommit = await pg.run(
				Effect.gen(function* () {
					const sealer = yield* makePgLogSealer({ every: 1, sign: key });
					const seals = yield* sealer.catchUp;
					const report = yield* verifyPgLog({ verifier: key });
					const sql = (yield* Effect.service(SqlClient)).withoutTransforms();
					const hashed = yield* sql<{
						readonly seq: string;
						readonly seal_seq: number;
					}>`SELECT seq::text AS seq, seal_seq FROM events_access_hashes ORDER BY seal_seq`;

					return { seals, report, hashed };
				}),
			);

			expect(afterCommit.seals.map((seal) => seal.sealSeq)).toEqual([1, 2]);
			expect(
				afterCommit.hashed.map((row) => [
					Number(row.seq),
					Number(row.seal_seq),
				]),
			).toEqual([
				[1, 1],
				[2, 2],
			]);
			expect(afterCommit.report).toMatchObject({
				status: "sound",
				verifiedAccesses: 2,
				unsealedAccesses: 0,
				accessSealedTo: 2,
			});

			// Older XID open while newer XID commits: the newer XID is held back
			// until the older XID finishes (commit or abort).
			const olderReady = Promise.withResolvers<void>();
			const olderProceed = Promise.withResolvers<void>();
			const olderTx = runAccessTx(false, olderReady, olderProceed, true);

			try {
				await olderReady.promise;
				await pg.run(writeAccesses(1));

				const heldBack = await pg.run(
					Effect.gen(function* () {
						const sealer = yield* makePgLogSealer({ every: 1, sign: key });

						return yield* sealer.step;
					}),
				);

				expect(heldBack).toBeUndefined();
			} finally {
				olderProceed.resolve();
				await olderTx;
			}

			const afterAbort = await pg.run(
				Effect.gen(function* () {
					const sealer = yield* makePgLogSealer({ every: 1, sign: key });
					const seals = yield* sealer.catchUp;
					const report = yield* verifyPgLog({ verifier: key });

					return { seals, report };
				}),
			);

			expect(afterAbort.seals.map((seal) => seal.sealSeq)).toEqual([3]);
			expect(afterAbort.report).toMatchObject({
				status: "sound",
				verifiedAccesses: 3,
				unsealedAccesses: 0,
			});
		});

		it("reports era, infinity, high-precision JSON and overflow JSON changes to subject_access as altered", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* installPgSubjectAccess();
					yield* exec(
						`INSERT INTO subject_access (id, subject, actor, purpose, emergency, what, at, instance, kind)
						VALUES ('edge-1', 'pat-1', 'dr-1', 'treatment', false, '{"n":1}'::jsonb, '2026-01-15T10:30:00.123Z'::timestamptz, 'host:1', 'query')`,
					);

					const sealer = yield* makePgLogSealer({ every: 1, sign: key });

					yield* sealer.sealNow;
					yield* dropAccessTriggers;

					yield* exec(
						`UPDATE subject_access SET at = '2026-01-15 10:30:00.123+00 BC'::timestamptz WHERE id = 'edge-1'`,
					);

					const era = yield* verifyPgLog({ verifier: key });

					yield* exec(
						`UPDATE subject_access SET at = 'infinity'::timestamptz WHERE id = 'edge-1'`,
					);

					const posInf = yield* verifyPgLog({ verifier: key });

					yield* exec(
						`UPDATE subject_access SET at = '-infinity'::timestamptz WHERE id = 'edge-1'`,
					);

					const negInf = yield* verifyPgLog({ verifier: key });

					yield* exec(
						`UPDATE subject_access SET at = '2026-01-15T10:30:00.123Z'::timestamptz, what = '{"n":1.00000000000000000001}'::jsonb WHERE id = 'edge-1'`,
					);

					const highPrecision = yield* verifyPgLog({ verifier: key });

					yield* exec(
						`UPDATE subject_access SET what = '{"n":1e400}'::jsonb WHERE id = 'edge-1'`,
					);

					const overflow = yield* verifyPgLog({ verifier: key });

					return { era, posInf, negInf, highPrecision, overflow };
				}),
			);

			for (const report of [
				out.era,
				out.posInf,
				out.negInf,
				out.highPrecision,
				out.overflow,
			]) {
				expect(report).toMatchObject({
					status: "broken",
					kind: "altered",
					accessId: "edge-1",
					accessSeq: 1,
					sealSeq: 1,
				});
			}
		});

		it("reports tampering when both subject_access.seq and events_access_hashes.seq are rewritten together", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* installPgSubjectAccess();
					yield* writeAccesses(2);

					const external: Array<Seal> = [];

					const sealer = yield* makePgLogSealer({
						every: 2,
						sign: key,
						onSeal: (seal) =>
							Effect.sync(() => {
								external.push(seal);
							}),
					});

					// catchUp waits until both accesses are final and seals
					// them as one whole batch, so the tamper lands in seal 1.
					yield* sealer.catchUp;
					yield* sealer.sealNow;

					const rows = yield* accessRows;
					const second = rows[1] as AccessRowSummary;

					yield* dropAccessTriggers;
					yield* exec(
						`UPDATE subject_access SET seq = 9 WHERE id = '${second.id}'`,
					);
					yield* exec(
						`UPDATE events_access_hashes SET seq = 9 WHERE access_id = '${second.id}'`,
					);

					return yield* verifyPgLog({
						verifier: key,
						externalSeals: external,
					});
				}),
			);

			expect(out).toMatchObject({
				status: "broken",
				kind: "altered",
				sealSeq: 1,
			});
		});

		it("does not let rows written after catchUp entry fill another seal", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* installPgSubjectAccess();
					yield* writeAccesses(3);

					let inserted = 0;

					const sealer = yield* makePgLogSealer({
						every: 2,
						sign: key,
						onSeal: () =>
							Effect.gen(function* () {
								if (inserted > 0) return;

								inserted++;
								yield* writeAccesses(1);
							}),
					});

					const seals = yield* sealer.catchUp;
					const report = yield* verifyPgLog({ verifier: key });

					return { seals, report };
				}),
			);

			expect(out.seals.map((seal) => seal.sealSeq)).toEqual([1]);
			expect(out.report).toMatchObject({
				status: "sound",
				verifiedAccesses: 2,
				unsealedAccesses: 2,
			});
		});

		it("does not let rows written after sealNow entry be pulled into the pass", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* installPgSubjectAccess();
					yield* writeAccesses(3);

					let inserted = 0;

					const sealer = yield* makePgLogSealer({
						every: 2,
						sign: key,
						onSeal: () =>
							Effect.gen(function* () {
								if (inserted > 0) return;

								inserted++;
								yield* writeAccesses(1);
							}),
					});

					const seals = yield* sealer.sealNow;
					const report = yield* verifyPgLog({ verifier: key });

					return { seals, report };
				}),
			);

			expect(out.seals.map((seal) => seal.sealSeq)).toEqual([1, 2]);
			expect(out.report).toMatchObject({
				status: "sound",
				verifiedAccesses: 3,
				unsealedAccesses: 1,
			});
		});

		it("does not let events written after catchUp entry fill another seal", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* writeCounters(1, 3, "a");

					let inserted = 0;

					const sealer = yield* makePgLogSealer({
						every: 2,
						sign: key,
						onSeal: () =>
							Effect.gen(function* () {
								if (inserted > 0) return;

								inserted++;
								yield* writeCounters(1, 1, "b");
							}),
					});

					const seals = yield* sealer.catchUp;
					const report = yield* verifyPgLog({ verifier: key });

					return { seals, report };
				}),
			);

			expect(out.seals.map((seal) => seal.sealSeq)).toEqual([1]);
			expect(out.report).toMatchObject({
				status: "sound",
				verifiedEvents: 2,
				unsealed: 2,
			});
		});

		// catchUp and sealNow wait out a transaction open anywhere in the database,
		// so this allows time for another run's to clear.
		it("upgrades an existing integrity schema with signed event seals and pre-existing access rows", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* writeCounters(1, 2);

					const sealer = yield* makePgLogSealer({ every: 2, sign: key });

					yield* sealer.catchUp;

					// Simulate an existing deployment created before events_access_hashes
					// and subject_access.safe_xid existed.
					yield* exec(`DROP TABLE events_access_hashes`);
					yield* installPgSubjectAccess();
					yield* exec(`DROP TRIGGER subject_access_safe_xid ON subject_access`);
					yield* exec(`ALTER TABLE subject_access DROP COLUMN safe_xid`);
					yield* writeAccesses(1);

					// Re-running the installers adds safe_xid and events_access_hashes
					// without touching existing seals or rows.
					yield* installPgSubjectAccess();
					yield* installPgLogSealer();
					yield* writeAccesses(1);

					// catchUp seals whole batches only, so both accesses land in one
					// seal however the horizon moves; sealNow would seal a partial
					// batch while a transaction elsewhere is still open.
					yield* sealer.catchUp;

					return yield* verifyPgLog({ verifier: key });
				}),
			);

			expect(out).toMatchObject({
				status: "sound",
				sealCount: 2,
				verifiedEvents: 2,
				verifiedAccesses: 2,
				unsealed: 0,
				unsealedAccesses: 0,
			});
		}, 30_000);

		// catchUp and sealNow wait out a transaction open anywhere in the database,
		// so this allows time for another run's to clear.
		it("seals and verifies access records past seq 10 through step, catchUp, sealNow and anchored verify", async () => {
			const out = await pg.run(
				Effect.gen(function* () {
					yield* installPgSubjectAccess();
					yield* writeAccesses(14);

					const sealer = yield* makePgLogSealer({ every: 4, sign: key });

					// Another transaction anywhere in the database can hold the
					// horizon back for seconds, so retry until the first four
					// accesses are final. The usual run seals on the first step.
					const deadline = Date.now() + 20_000;

					let first: Seal | undefined;

					while (first === undefined && Date.now() < deadline) {
						first = yield* eventually(
							sealer.step,
							(seal) => seal !== undefined,
						);
					}

					const caughtUp = yield* sealer.catchUp;
					const flushed = yield* sealer.sealNow;
					const full = yield* verifyPgLog({ verifier: key });
					const anchoredBySeal = yield* verifyPgLog({
						verifier: key,
						afterSealSeq: 3,
					});

					yield* writeCounters(1, 2, "a");
					yield* writeAccesses(2);

					// catchUp waits until the new rows are final, so each
					// forced seal below covers its rows in one seal.
					yield* sealer.catchUp;

					const eventSeal = yield* sealer.sealNow;

					yield* writeCounters(1, 2, "b");
					yield* writeAccesses(2);

					yield* sealer.catchUp;
					yield* sealer.sealNow;

					const anchoredByPos = yield* verifyPgLog({
						verifier: key,
						from: eventSeal[0]?.position,
					});

					return {
						first,
						caughtUp,
						flushed,
						full,
						anchoredBySeal,
						eventSeal,
						anchoredByPos,
					};
				}),
			);

			expect(out.first?.sealSeq).toBe(1);
			expect(out.caughtUp.map((seal) => seal.sealSeq)).toEqual([2, 3]);
			expect(out.flushed.map((seal) => seal.sealSeq)).toEqual([4]);
			expect(out.full).toMatchObject({
				status: "sound",
				sealCount: 4,
				lastSealSeq: 4,
				verifiedAccesses: 14,
				unsealedAccesses: 0,
				accessSealedTo: 14,
			});
			expect(out.anchoredBySeal).toMatchObject({
				status: "sound",
				sealCount: 1,
				lastSealSeq: 4,
				verifiedAccesses: 2,
				unsealedAccesses: 0,
				accessSealedTo: 14,
			});
			expect(out.eventSeal.map((seal) => seal.sealSeq)).toEqual([5]);
			expect(out.anchoredByPos).toMatchObject({
				status: "sound",
				sealCount: 1,
				lastSealSeq: 6,
				verifiedEvents: 2,
				verifiedAccesses: 2,
				unsealed: 0,
				unsealedAccesses: 0,
				accessSealedTo: 18,
			});
		}, 30_000);

		// sealNow waits out a transaction open anywhere in the database, so this
		// allows time for another run's to clear while its own writer stays open.
		it("does not let an open writer that starts after a committed access block sealNow", async () => {
			await pg.run(
				Effect.gen(function* () {
					yield* installPgSubjectAccess();
					yield* writeAccesses(1);
				}),
			);

			const openReady = Promise.withResolvers<void>();
			const release = Promise.withResolvers<void>();

			const writer = pg.run(
				Effect.flatMap(Effect.service(SqlClient), (sql) =>
					sql.withTransaction(
						Effect.gen(function* () {
							yield* withAccess(
								{ actor: "open-writer", purpose: "treatment" },
								recordAccess("pat-open", { what: { readModel: "chart" } }),
							).pipe(Effect.provide(layerPgAccessLog()));
							openReady.resolve();
							yield* Effect.promise(() => release.promise);
						}),
					),
				),
			);

			try {
				await openReady.promise;

				const sealedWhileOpen = await pg.run(
					Effect.gen(function* () {
						const sealer = yield* makePgLogSealer({ every: 1000, sign: key });

						return yield* sealer.sealNow.pipe(Effect.timeout("20 seconds"));
					}),
				);

				expect(sealedWhileOpen.map((seal) => seal.sealSeq)).toEqual([1]);
			} finally {
				release.resolve();
				await writer;
			}

			const afterRelease = await pg.run(
				Effect.gen(function* () {
					const sealer = yield* makePgLogSealer({ every: 1000, sign: key });
					const seals = yield* sealer.sealNow;
					const report = yield* verifyPgLog({ verifier: key });

					return { seals, report };
				}),
			);

			expect(afterRelease.seals.map((seal) => seal.sealSeq)).toEqual([2]);
			expect(afterRelease.report).toMatchObject({
				status: "sound",
				sealCount: 2,
				verifiedAccesses: 2,
				unsealedAccesses: 0,
			});
		}, 30_000);

		// A transaction open anywhere in the database holds the horizon back for
		// seconds; the window outlasts it. The writers stop at 2000 either way,
		// so a long hold cannot pile up more backlog than the seals drain. It
		// still stops at five seals, so the usual run stays fast.
		it("seals access records steadily under sustained concurrent writers", async () => {
			await pg.run(installPgSubjectAccess());

			let stop = false;
			let written = 0;

			const isRunning = () => !stop;

			const writers = Array.from({ length: 4 }, (_, worker) =>
				pg.run(
					Effect.gen(function* () {
						const log = layerPgAccessLog();

						while (isRunning() && written < 2000) {
							yield* withAccess(
								{ actor: `worker-${worker}`, purpose: "treatment" },
								recordAccess(`pat-${worker}`, {
									what: { readModel: "chart" },
								}),
							).pipe(Effect.provide(log));
							written++;
						}
					}),
				),
			);

			let sealedDuringLoad = 0;

			try {
				const deadline = Date.now() + 10_000;

				while (Date.now() < deadline && sealedDuringLoad < 5) {
					const seal = await pg.run(
						Effect.gen(function* () {
							const sealer = yield* makePgLogSealer({ every: 4, sign: key });

							return yield* sealer.step;
						}),
					);

					if (seal !== undefined) sealedDuringLoad++;
				}
			} finally {
				stop = true;
				await Promise.all(writers);
			}

			expect(written).toBeGreaterThan(20);
			expect(sealedDuringLoad).toBeGreaterThanOrEqual(3);

			const final = await pg.run(
				Effect.gen(function* () {
					const sealer = yield* makePgLogSealer({ every: 4, sign: key });

					yield* sealer.sealNow;

					return yield* verifyPgLog({ verifier: key });
				}),
			);

			expect(final).toMatchObject({
				status: "sound",
				verifiedAccesses: written,
				unsealedAccesses: 0,
			});
		}, 30_000);
	});
});
