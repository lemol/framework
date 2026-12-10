import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	type SubjectCorrectedEvent,
	correctedStream,
	defineProjection,
	isSubjectForgotten,
	on,
	personal,
} from "@lemol/framework/core";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { encrypted, keptApart } from "@lemol/framework/privacy";
import {
	installPgErasure,
	installPgKeptValues,
	installPgSubjectKeys,
	layerPgKeptValues,
	layerPgSubjectKeys,
	makePgErasure,
} from "@lemol/framework/privacy-pg";
import {
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import { Effect, Layer, Result, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
	type CustomerEvent,
	CustomerState,
	customerSource,
	evolveCustomer,
	initialCustomer,
	metadata,
	registered,
} from "../support/customer";
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";

const keptSource = { ...customerSource, protect: keptApart() } as const;

const customerConfig = {
	...keptSource,
	snapshots: { codec: CustomerState, schemaVersion: 1, every: 2 },
} as const;

const makeCustomerRepository = makePgRepository({
	...customerConfig,
	evolve: evolveCustomer,
	initial: initialCustomer,
});

const makeNoSnapshotRepository = makePgRepository({
	...keptSource,
	evolve: evolveCustomer,
	initial: initialCustomer,
});

const emailChanged = (id: string, email: string): CustomerEvent => ({
	_tag: "EmailChanged",
	id,
	email,
});

const referred = (
	id: string,
	referrerId: string,
	referrerName: string,
): CustomerEvent => ({
	_tag: "CustomerReferred",
	id,
	referrerId,
	note: "met at conference",
	referrerName,
	comment: "plain",
});

const encryptedSecretEvent = Schema.TaggedStruct("SecretRecorded", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", erased: "" }),
});

const encryptedSource = {
	aggregateType: "Secret",
	events: Schema.toCodecJson(encryptedSecretEvent),
	schemaVersion: 1,
	subject: "id",
	protect: encrypted(),
} as const;

const makeEncryptedRepository = makePgRepository({
	...encryptedSource,
	evolve: (state: string, event) => event.name || state,
	initial: () => "",
});

const forgetOptions = { reason: "erasure request", actor: "dpo" };

const dumpAllTables = Effect.gen(function* () {
	const sql = yield* SqlClient;

	const events = yield* sql<{
		readonly event_id: string;
		readonly aggregate_type: string;
		readonly aggregate_id: string;
		readonly event_type: string;
		readonly payload: string;
	}>`SELECT event_id::text AS event_id, aggregate_type, aggregate_id, event_type, payload::text AS payload FROM events ORDER BY global_seq`;

	const snapshots = yield* sql<{
		readonly aggregate_type: string;
		readonly aggregate_id: string;
		readonly payload: string;
	}>`SELECT aggregate_type, aggregate_id, payload::text AS payload FROM snapshots ORDER BY aggregate_type, aggregate_id`;

	const values = yield* sql<{
		readonly owner: string;
		readonly subject: string;
		readonly fields: string;
	}>`SELECT owner, subject, fields::text AS fields FROM personal_values ORDER BY owner, subject`;

	return { events, snapshots, values };
});

describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"correct a kept-apart subject on Postgres through %s",
	(driver) => {
		let pg: PgFixture;

		beforeEach(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgEventStore());
			await pg.run(installPgKeptValues());
			await pg.run(installPgErasure({ sources: [customerConfig] }));
			await pg.run(installPgSubscriptions());
		});

		afterEach(() => pg.teardown());

		const valuesNode = () => pg.node(layerPgKeptValues());

		const seed = Effect.gen(function* () {
			const customers = yield* makeCustomerRepository;

			yield* customers.save(
				"cus-1",
				0,
				[registered("cus-1", "Alice", "alice@example.com")],
				metadata,
			);
			yield* customers.save(
				"cus-1",
				1,
				[emailChanged("cus-1", "alice+2@example.com")],
				metadata,
			);
			yield* customers.save(
				"cus-2",
				0,
				[
					registered("cus-2", "Bob", "bob@example.com"),
					referred("cus-2", "cus-1", "Alice"),
				],
				metadata,
			);

			// Load both so snapshots are written for cus-1 and cus-2.
			yield* customers.load("cus-1");
			yield* customers.load("cus-2");
		});

		it("corrects by category across events and snapshots, appends $corrected marker without the value, and leaves no trace of the old value", async () => {
			const node = await valuesNode();

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const erasure = yield* makePgErasure({
						sources: [customerConfig],
					});

					const corrected = yield* erasure.correct("cus-1", {
						category: "name",
						value: "Ada King",
						reason: "legal name change",
						actor: "dpo",
					});

					const tablesAfterCorrect = yield* dumpAllTables;

					const customers = yield* makeCustomerRepository;
					const noSnap = yield* makeNoSnapshotRepository;

					const aliceFromEvents = yield* noSnap.load("cus-1");
					const aliceFromLoad = yield* customers.load("cus-1");
					const aliceFromFreshSnapshot = yield* customers.load("cus-1");
					const bobFromLoad = yield* customers.load("cus-2");

					const tablesAfterReload = yield* dumpAllTables;

					return {
						corrected,
						tablesAfterCorrect,
						tablesAfterReload,
						aliceFromEvents: aliceFromEvents.state,
						aliceFromLoad: aliceFromLoad.state,
						aliceFromFreshSnapshot: aliceFromFreshSnapshot.state,
						bobFromLoad: bobFromLoad.state,
					};
				}),
			);

			expect(out.corrected.subject).toBe("cus-1");
			expect(out.corrected.target).toEqual({ category: "name" });
			expect(out.corrected.fieldsUpdated).toBe(2);
			expect(out.corrected.rowsUpdated).toBe(2);
			expect(out.corrected.snapshotsDeleted).toBe(2);

			expect(out.aliceFromEvents).toMatchObject({
				id: "cus-1",
				name: "Ada King",
				email: "alice+2@example.com",
			});
			expect(out.aliceFromLoad).toMatchObject({
				id: "cus-1",
				name: "Ada King",
				email: "alice+2@example.com",
			});
			expect(out.aliceFromFreshSnapshot).toMatchObject({
				id: "cus-1",
				name: "Ada King",
				email: "alice+2@example.com",
			});
			expect(out.bobFromLoad).toMatchObject({
				id: "cus-2",
				name: "Bob",
				email: "bob@example.com",
				referrerId: "cus-1",
				referrerName: "Ada King",
			});

			// Old value "Alice" must not appear in any table after correct or after reload.
			for (const tables of [out.tablesAfterCorrect, out.tablesAfterReload]) {
				const allRaw = JSON.stringify([
					...tables.events,
					...tables.snapshots,
					...tables.values,
				]);

				expect(allRaw).not.toContain("Alice");
				// New value must never be stored in the events table (including the marker).
				expect(JSON.stringify(tables.events)).not.toContain("Ada King");
			}

			const markers = out.tablesAfterCorrect.events.filter(
				(e) => e.aggregate_type === correctedStream,
			);

			expect(markers).toHaveLength(1);
			expect(markers[0]!.aggregate_id).toBe("cus-1");
			expect(markers[0]!.event_type).toBe("SubjectCorrected");
			expect(JSON.parse(markers[0]!.payload)).toEqual({
				_tag: "SubjectCorrected",
				subject: "cus-1",
				target: { category: "name" },
				reason: "legal name change",
				actor: "dpo",
			});
		});

		it("corrects by event and path, updating only that event and removing the old value from snapshots and personal_values", async () => {
			const node = await valuesNode();

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const sql = yield* SqlClient;

					const [emailEvent] = yield* sql<{ readonly event_id: string }>`
						SELECT event_id::text AS event_id FROM events
						WHERE aggregate_id = 'cus-1' AND event_type = 'EmailChanged'
					`;

					const erasure = yield* makePgErasure({
						sources: [customerConfig],
					});

					const corrected = yield* erasure.correct("cus-1", {
						eventId: emailEvent!.event_id,
						path: "email",
						value: "ada@example.com",
						reason: "typo",
						actor: "support",
					});

					const tablesAfterCorrect = yield* dumpAllTables;
					const customers = yield* makeCustomerRepository;
					const alice = yield* customers.load("cus-1");

					return {
						eventId: emailEvent!.event_id,
						corrected,
						tablesAfterCorrect,
						alice: alice.state,
					};
				}),
			);

			expect(out.corrected.target).toEqual({
				eventId: out.eventId,
				path: "email",
			});
			expect(out.corrected.fieldsUpdated).toBe(1);
			expect(out.corrected.rowsUpdated).toBe(1);
			expect(out.alice).toMatchObject({
				id: "cus-1",
				name: "Alice",
				email: "ada@example.com",
			});

			const allRaw = JSON.stringify([
				...out.tablesAfterCorrect.events,
				...out.tablesAfterCorrect.snapshots,
				...out.tablesAfterCorrect.values,
			]);

			// The replaced email is gone from every table; the earlier registration email was not addressed.
			expect(allRaw).not.toContain("alice+2@example.com");
			expect(JSON.stringify(out.tablesAfterCorrect.values)).toContain(
				"alice@example.com",
			);
			expect(JSON.stringify(out.tablesAfterCorrect.events)).not.toContain(
				"ada@example.com",
			);
		});

		it("updates a read model behind a checkpoint, an inline projection, and a rebuild, while projections without correct keep working", async () => {
			const node = await valuesNode();

			const out = await node.run(
				Effect.gen(function* () {
					const sql = yield* SqlClient;

					yield* sql`
						CREATE TABLE directory_checkpointed (
							id text PRIMARY KEY,
							name text NOT NULL,
							email text NOT NULL
						)
					`;
					yield* sql`
						CREATE TABLE directory_inline (
							id text PRIMARY KEY,
							name text NOT NULL,
							email text NOT NULL
						)
					`;
					yield* sql`
						CREATE TABLE directory_no_correct (
							id text PRIMARY KEY,
							name text NOT NULL,
							email text NOT NULL
						)
					`;

					yield* seed;

					const customers = yield* makeCustomerRepository;
					const seenCorrections: Array<SubjectCorrectedEvent> = [];

					const makeDirProjection = (
						name: string,
						tableName: string,
						withCorrect: boolean,
					) => {
						const table = sql(tableName);

						return defineProjection({
							name,
							on: [
								on(keptSource, {
									CustomerRegistered: (event) => sql`
										INSERT INTO ${table} (id, name, email)
										VALUES (${event.id}, ${event.name}, ${event.email})
										ON CONFLICT (id) DO UPDATE SET name = excluded.name, email = excluded.email
									`,
									EmailChanged: (event) => sql`
										UPDATE ${table} SET email = ${event.email} WHERE id = ${event.id}
									`,
								}),
							],
							reset: sql`DELETE FROM ${table}`,
							forget: (subject) =>
								sql`DELETE FROM ${table} WHERE id = ${subject}`,
							...(withCorrect
								? {
										correct: (
											subject: string,
											correction: SubjectCorrectedEvent,
										) =>
											Effect.gen(function* () {
												seenCorrections.push(correction);

												const loaded = yield* customers.load(subject);

												if (loaded.version > 0) {
													yield* sql`
														UPDATE ${table}
														SET name = ${loaded.state.name}, email = ${loaded.state.email}
														WHERE id = ${subject}
													`;
												}
											}),
									}
								: {}),
						});
					};

					const checkpointedProj = makeDirProjection(
						"dir-checkpointed",
						"directory_checkpointed",
						true,
					);

					const inlineProj = makeDirProjection(
						"dir-inline",
						"directory_inline",
						true,
					);

					const noCorrectProj = makeDirProjection(
						"dir-no-correct",
						"directory_no_correct",
						false,
					);

					const checkpointedProjector =
						yield* makePgProjector(checkpointedProj);

					const noCorrectProjector = yield* makePgProjector(noCorrectProj);

					// Seed inline table with initial state as the bus would have done.
					yield* sql`
						INSERT INTO directory_inline (id, name, email)
						VALUES ('cus-1', 'Alice', 'alice+2@example.com'),
							('cus-2', 'Bob', 'bob@example.com')
					`;

					// Catch up checkpointed projectors BEFORE correct.
					yield* checkpointedProjector.catchUp;
					yield* noCorrectProjector.catchUp;

					const beforeCheckpointed = yield* sql<{
						readonly id: string;
						readonly name: string;
						readonly email: string;
					}>`SELECT id, name, email FROM directory_checkpointed ORDER BY id`;

					const erasure = yield* makePgErasure({
						sources: [customerConfig],
						projections: [inlineProj, noCorrectProj],
					});

					// 1) Correct by category.
					yield* erasure.correct("cus-1", {
						category: "name",
						value: "Ada King",
						reason: "rectification",
						actor: "dpo",
					});

					const inlineAfterCategory = yield* sql<{
						readonly id: string;
						readonly name: string;
						readonly email: string;
					}>`SELECT id, name, email FROM directory_inline ORDER BY id`;

					yield* checkpointedProjector.catchUp;

					const checkpointedAfterCategory = yield* sql<{
						readonly id: string;
						readonly name: string;
						readonly email: string;
					}>`SELECT id, name, email FROM directory_checkpointed ORDER BY id`;

					// 2) Correct by eventId + path.
					const [emailEvent] = yield* sql<{ readonly event_id: string }>`
						SELECT event_id::text AS event_id FROM events
						WHERE aggregate_id = 'cus-1' AND event_type = 'EmailChanged'
					`;

					yield* erasure.correct("cus-1", {
						eventId: emailEvent!.event_id,
						path: "email",
						value: "ada@example.com",
					});

					yield* checkpointedProjector.catchUp;

					const checkpointedAfterEventPath = yield* sql<{
						readonly id: string;
						readonly name: string;
						readonly email: string;
					}>`SELECT id, name, email FROM directory_checkpointed ORDER BY id`;

					const inlineAfterEventPath = yield* sql<{
						readonly id: string;
						readonly name: string;
						readonly email: string;
					}>`SELECT id, name, email FROM directory_inline ORDER BY id`;

					// 3) Rebuild both projections (with and without correct hook).
					yield* checkpointedProjector.rebuild;
					yield* noCorrectProjector.rebuild;

					const rebuiltWithCorrect = yield* sql<{
						readonly id: string;
						readonly name: string;
						readonly email: string;
					}>`SELECT id, name, email FROM directory_checkpointed ORDER BY id`;

					const rebuiltWithoutCorrect = yield* sql<{
						readonly id: string;
						readonly name: string;
						readonly email: string;
					}>`SELECT id, name, email FROM directory_no_correct ORDER BY id`;

					// 4) Forget still works for projections without correct.
					yield* erasure.forget("cus-1", forgetOptions);

					const noCorrectAfterForget = yield* sql<{
						readonly id: string;
					}>`SELECT id FROM directory_no_correct ORDER BY id`;

					return {
						beforeCheckpointed,
						inlineAfterCategory,
						checkpointedAfterCategory,
						checkpointedAfterEventPath,
						inlineAfterEventPath,
						rebuiltWithCorrect,
						rebuiltWithoutCorrect,
						noCorrectAfterForget,
						seenCorrectionsCount: seenCorrections.length,
					};
				}),
			);

			expect(out.beforeCheckpointed).toEqual([
				{ id: "cus-1", name: "Alice", email: "alice+2@example.com" },
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);

			expect(out.inlineAfterCategory).toEqual([
				{ id: "cus-1", name: "Ada King", email: "alice+2@example.com" },
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);

			expect(out.checkpointedAfterCategory).toEqual([
				{ id: "cus-1", name: "Ada King", email: "alice+2@example.com" },
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);

			expect(out.checkpointedAfterEventPath).toEqual([
				{ id: "cus-1", name: "Ada King", email: "ada@example.com" },
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);

			expect(out.inlineAfterEventPath).toEqual([
				{ id: "cus-1", name: "Ada King", email: "ada@example.com" },
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);

			expect(out.rebuiltWithCorrect).toEqual([
				{ id: "cus-1", name: "Ada King", email: "ada@example.com" },
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);

			expect(out.rebuiltWithoutCorrect).toEqual([
				{ id: "cus-1", name: "Ada King", email: "ada@example.com" },
				{ id: "cus-2", name: "Bob", email: "bob@example.com" },
			]);

			expect(out.noCorrectAfterForget).toEqual([{ id: "cus-2" }]);
			expect(out.seenCorrectionsCount).toBeGreaterThanOrEqual(4);
		});

		it("refuses correct for a subject already forgotten and appends no marker", async () => {
			const node = await valuesNode();

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const erasure = yield* makePgErasure({
						sources: [customerConfig],
					});

					yield* erasure.forget("cus-1", forgetOptions);

					const byCategory = yield* Effect.result(
						erasure.correct("cus-1", { category: "name", value: "Ada King" }),
					);

					const sql = yield* SqlClient;

					const markers = yield* sql<{ readonly event_id: string }>`
						SELECT event_id::text AS event_id FROM events
						WHERE aggregate_type = ${correctedStream}
					`;

					return { byCategory, markers };
				}),
			);

			expect(Result.isFailure(out.byCategory)).toBe(true);

			if (Result.isFailure(out.byCategory)) {
				expect(isSubjectForgotten(out.byCategory.failure)).toBe(true);
			}

			expect(out.markers).toHaveLength(0);
		});

		it("refuses correct for an encrypted source (encrypted-only and mixed)", async () => {
			await pg.run(installPgSubjectKeys());
			await pg.run(
				installPgErasure({ sources: [customerConfig, encryptedSource] }),
			);

			const keysLayer = layerPgSubjectKeys({ notifications: false }).pipe(
				Layer.provideMerge(wrapLayer),
			);

			const node = await pg.node(
				Layer.mergeAll(layerPgKeptValues(), keysLayer),
			);

			const out = await node.run(
				Effect.gen(function* () {
					const secrets = yield* makeEncryptedRepository;

					yield* secrets.save(
						"sec-1",
						0,
						[{ _tag: "SecretRecorded", id: "sec-1", name: "Top Secret" }],
						metadata,
					);

					const customers = yield* makeCustomerRepository;

					yield* customers.save(
						"sec-1",
						0,
						[registered("sec-1", "Top Secret", "sec@example.com")],
						metadata,
					);

					const sql = yield* SqlClient;

					const [secretEvent] = yield* sql<{ readonly event_id: string }>`
						SELECT event_id::text AS event_id FROM events
						WHERE aggregate_type = 'Secret' AND aggregate_id = 'sec-1'
					`;

					// 1) Encrypted-only erasure refuses correct.
					const encryptedOnly = yield* makePgErasure({
						sources: [encryptedSource],
					});

					const onEncryptedOnly = yield* Effect.result(
						encryptedOnly.correct("sec-1", {
							category: "name",
							value: "Changed",
						}),
					);

					// 2) Mixed erasure refuses correct targeting an encrypted event or category held in encrypted source.
					const mixed = yield* makePgErasure({
						sources: [customerConfig, encryptedSource],
					});

					const onEncryptedEvent = yield* Effect.result(
						mixed.correct("sec-1", {
							eventId: secretEvent!.event_id,
							path: "name",
							value: "Changed",
						}),
					);

					const onEncryptedCategory = yield* Effect.result(
						mixed.correct("sec-1", {
							category: "name",
							value: "Changed",
						}),
					);

					// 3) Mixed erasure allows correcting a category not declared on the encrypted source (email).
					const onKeptOnlyCategory = yield* Effect.result(
						mixed.correct("sec-1", {
							category: "email",
							value: "new@example.com",
						}),
					);

					return {
						onEncryptedOnly,
						onEncryptedEvent,
						onEncryptedCategory,
						onKeptOnlyCategory,
					};
				}),
			);

			expect(Result.isFailure(out.onEncryptedOnly)).toBe(true);
			expect(Result.isFailure(out.onEncryptedEvent)).toBe(true);
			expect(Result.isFailure(out.onEncryptedCategory)).toBe(true);
			expect(Result.isSuccess(out.onKeptOnlyCategory)).toBe(true);
		});

		it("refuses a replacement value that starts with the kept-value reference prefix", async () => {
			const node = await valuesNode();

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const erasure = yield* makePgErasure({
						sources: [customerConfig],
					});

					return yield* Effect.result(
						erasure.correct("cus-1", {
							category: "name",
							value: "pv1.KEPT.spoofed.value",
						}),
					);
				}),
			);

			expect(Result.isFailure(out)).toBe(true);
		});
	},
);
