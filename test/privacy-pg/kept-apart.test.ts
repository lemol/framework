import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	type StoredEvent,
	defineProjection,
	isErasedFields,
	on,
} from "@lemol/framework/core";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	KeptValues,
	accesses,
	keptApart,
	withAccess,
} from "@lemol/framework/privacy";
import {
	installPgKeptValues,
	installPgSubjectAccess,
	layerPgAccessLog,
	layerPgKeptValues,
} from "@lemol/framework/privacy-pg";
import {
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import { Effect, Layer, Result } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { withoutIdAndAt } from "../support/access";
import {
	type Customer,
	type CustomerEvent,
	type CustomerEventV2,
	CustomerEventV2Codec,
	CustomerState,
	customerSource,
	customerUpcastersV2,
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

const keptSource = { ...customerSource, protect: keptApart() } as const;

const repository = (every = 100) =>
	makePgRepository({
		...keptSource,
		evolve: evolveCustomer,
		initial: initialCustomer,
		snapshots: { codec: CustomerState, schemaVersion: 1, every },
	});

const rawPayloads = (table: "events" | "snapshots") =>
	Effect.flatMap(
		Effect.service(SqlClient),
		(sql) =>
			sql<{
				readonly aggregate_id: string;
				readonly payload: string;
			}>`SELECT aggregate_id, payload::text AS payload FROM ${sql(table)} ORDER BY aggregate_id`,
	);

const valueRows = Effect.flatMap(
	Effect.service(SqlClient),
	(sql) =>
		sql<{
			readonly owner: string;
			readonly subject: string;
			readonly fields: string;
		}>`SELECT owner, subject, fields::text AS fields FROM personal_values ORDER BY owner, subject`,
);

/** The values service, counting what it is asked to read. */
const counting = () => {
	const reads: Array<number> = [];

	const layer = Layer.effect(
		KeptValues,
		Effect.map(Effect.service(KeptValues), (values) =>
			KeptValues.of({
				...values,
				read: (owners) => {
					reads.push(owners.length);

					return values.read(owners);
				},
			}),
		),
	).pipe(Layer.provide(layerPgKeptValues()));

	return { layer, reads };
};

interface Seen {
	readonly id: string;
	readonly name: string;
	readonly email: string;
	readonly erased: ReadonlyArray<string>;
}

const directory = () => {
	const seen: Array<Seen> = [];

	const record = (
		event: { readonly id: string; readonly email: string },
		name: string,
		stored: StoredEvent,
	) =>
		Effect.sync(() => {
			seen.push({
				id: event.id,
				name,
				email: event.email,
				erased: [...(stored.erased ?? [])].toSorted(),
			});
		});

	const projection = defineProjection({
		name: "directory",
		forget: "nothing to do",
		on: [
			on(keptSource, {
				CustomerRegistered: (event, stored) =>
					record(event, event.name, stored),
				EmailChanged: (event, stored) => record(event, "-", stored),
			}),
		],
		reset: Effect.sync(() => {
			seen.length = 0;
		}),
	});

	return { projection, seen };
};

describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"declared fields kept apart on Postgres through %s",
	(driver) => {
		let pg: PgFixture;

		beforeEach(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgEventStore());
			await pg.run(installPgKeptValues());
			await pg.run(installPgSubscriptions());
		});

		afterEach(() => pg.teardown());

		const valuesNode = () => pg.node(layerPgKeptValues());

		const seed = Effect.gen(function* () {
			const customers = yield* repository(2);

			yield* customers.save(
				"cus-1",
				0,
				[
					registered("cus-1", "Alice", "alice@example.com"),
					{ _tag: "EmailChanged", id: "cus-1", email: "alice+2@example.com" },
				],
				metadata,
			);
			yield* customers.save(
				"cus-2",
				0,
				[
					registered("cus-2", "Bob", "bob@example.com"),
					{
						_tag: "CustomerReferred",
						id: "cus-2",
						referrerId: "cus-1",
						note: "met at the fair",
						referrerName: "Alice",
						comment: "plain",
					},
				],
				metadata,
			);

			// Each load replays two events, and writes a snapshot.
			yield* customers.load("cus-1");
			yield* customers.load("cus-2");
		});

		it("keeps every declared value out of the events and snapshots tables", async () => {
			const node = await valuesNode();

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const customers = yield* repository(2);

					return {
						events: yield* rawPayloads("events"),
						snapshots: yield* rawPayloads("snapshots"),
						values: yield* valueRows,
						alice: (yield* customers.load("cus-1")).state,
						bob: (yield* customers.load("cus-2")).state,
					};
				}),
			);

			const raw = JSON.stringify([...out.events, ...out.snapshots]);

			expect(out.events).toHaveLength(4);
			expect(out.snapshots).toHaveLength(2);

			for (const secret of [
				"Alice",
				"Bob",
				"example.com",
				"met at the fair",
				"2026-01-02",
			]) {
				expect(raw).not.toContain(secret);
			}

			expect(raw).toContain("plain");
			expect(raw).toContain("pv1.KEPT.");

			// One row per event and subject, and one per snapshot and subject:
			// cus-2's referral names cus-1 as well.
			const owners = out.values.map((row) => [
				row.owner.startsWith("snapshot:") ? row.owner : "event",
				row.subject,
			]);

			expect(owners).toEqual(
				expect.arrayContaining([
					["snapshot:Customer:cus-1", "cus-1"],
					["snapshot:Customer:cus-2", "cus-1"],
					["snapshot:Customer:cus-2", "cus-2"],
				]),
			);
			// The referral names its referrer too: five rows for four events.
			expect(owners.filter(([owner]) => owner === "event")).toHaveLength(5);
			expect(JSON.stringify(out.values)).toContain("met at the fair");

			expect(out.alice).toEqual({
				id: "cus-1",
				name: "Alice",
				email: "alice+2@example.com",
				active: true,
			});
			expect(out.bob).toEqual({
				id: "cus-2",
				name: "Bob",
				email: "bob@example.com",
				referrerId: "cus-1",
				referrerName: "Alice",
				active: true,
			});
		});

		it("reads a value whose row is gone as erased, in a load, a snapshot and a rebuild, and leaves another subject's", async () => {
			const node = await valuesNode();
			const applied = directory();

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const sql = yield* SqlClient;

					yield* sql`DELETE FROM personal_values WHERE subject = 'cus-1'`;

					const customers = yield* repository(2);
					const fromSnapshot = yield* customers.load("cus-1");

					const fromEvents = yield* Effect.flatMap(
						makePgRepository({
							...keptSource,
							evolve: evolveCustomer,
							initial: initialCustomer,
						}),
						(each) => each.load("cus-1"),
					);

					const projector = yield* makePgProjector(applied.projection);

					yield* projector.rebuild;

					return {
						fromSnapshot: fromSnapshot.state,
						fromEvents: fromEvents.state,
						bob: (yield* customers.load("cus-2")).state,
					};
				}),
			);

			const erasedAlice = {
				id: "cus-1",
				name: "",
				email: "erased@invalid.example",
				active: true,
			};

			expect(out.fromSnapshot).toEqual(erasedAlice);
			expect(out.fromEvents).toEqual(erasedAlice);
			expect(out.bob).toEqual({
				id: "cus-2",
				name: "Bob",
				email: "bob@example.com",
				referrerId: "cus-1",
				referrerName: "",
				active: true,
			});
			expect(applied.seen.toSorted((a, b) => a.id.localeCompare(b.id))).toEqual(
				[
					{
						id: "cus-1",
						name: "",
						email: "erased@invalid.example",
						erased: ["email", "name", "registeredAt"],
					},
					{
						id: "cus-1",
						name: "-",
						email: "erased@invalid.example",
						erased: ["email"],
					},
					{ id: "cus-2", name: "Bob", email: "bob@example.com", erased: [] },
				],
			);
		});

		it("leaves no row behind a failed append, and none but the events' after a retry", async () => {
			const node = await valuesNode();

			const out = await node.run(
				Effect.gen(function* () {
					const customers = yield* repository();

					yield* customers.save(
						"cus-1",
						0,
						[registered("cus-1", "Alice", "alice@example.com")],
						metadata,
					);

					const stale = yield* Effect.result(
						customers.save(
							"cus-1",
							0,
							[registered("cus-1", "Mallory", "mallory@example.com")],
							metadata,
						),
					);

					const retried = yield* customers.append(
						"cus-1",
						1,
						[{ _tag: "EmailChanged", id: "cus-1", email: "a2@example.com" }],
						metadata,
					);

					const sql = yield* SqlClient;

					const orphans = yield* sql<{ readonly owner: string }>`
						SELECT v.owner FROM personal_values AS v
						WHERE NOT EXISTS (
							SELECT 1 FROM events AS e WHERE e.event_id::text = v.owner
						)
					`;

					return {
						stale: Result.isFailure(stale)
							? (stale.failure as { readonly _tag: string })._tag
							: "success",
						retried: retried.map((event) => event.eventId),
						values: yield* valueRows,
						orphans,
					};
				}),
			);

			expect(out.stale).toBe("ConcurrencyConflict");
			expect(JSON.stringify(out.values)).not.toContain("Mallory");
			expect(out.values).toHaveLength(2);
			expect(out.values.map((row) => row.owner)).toContain(out.retried[0]!);
			expect(out.orphans).toEqual([]);
		});

		it("reads a load of five hundred events with one lookup, and a projector's page with one", async () => {
			const values = counting();
			const node = await pg.node(values.layer);

			const out = await node.run(
				Effect.gen(function* () {
					const customers = yield* makePgRepository({
						...keptSource,
						evolve: evolveCustomer,
						initial: initialCustomer,
					});

					yield* customers.save(
						"cus-1",
						0,
						[registered("cus-1", "Alice", "alice@example.com")],
						metadata,
					);

					const changes: Array<CustomerEvent> = Array.from(
						{ length: 499 },
						(_, index) => ({
							_tag: "EmailChanged",
							id: "cus-1",
							email: `alice+${index}@example.com`,
						}),
					);

					yield* customers.save("cus-1", 1, changes, metadata);

					values.reads.length = 0;

					const loaded = yield* customers.load("cus-1");
					const loadReads = [...values.reads];

					values.reads.length = 0;

					const applied = directory();
					const projector = yield* makePgProjector(applied.projection);

					yield* projector.rebuild;

					return {
						loaded: loaded.state,
						version: loaded.version,
						loadReads,
						projected: applied.seen.length,
						pageReads: [...values.reads],
					};
				}),
			);

			expect(out.version).toBe(500);
			expect(out.loaded.email).toBe("alice+498@example.com");
			expect(out.loadReads).toEqual([500]);
			// A page of a hundred events is one lookup.
			expect(out.projected).toBe(500);
			expect(out.pageReads).toEqual([100, 100, 100, 100, 100]);
		});

		it("runs upcasters on the payload with its values put back", async () => {
			const node = await valuesNode();

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const v2 = yield* makePgRepository<
						string,
						Customer,
						CustomerEventV2,
						KeptValues
					>({
						...keptSource,
						events: CustomerEventV2Codec,
						schemaVersion: 2,
						upcasters: customerUpcastersV2,
						evolve: (state, event) =>
							event._tag === "EmailChanged"
								? { ...state, email: event.contactEmail }
								: evolveCustomer(state, event as CustomerEvent),
						initial: initialCustomer,
					});

					return (yield* v2.load("cus-1")).state.email;
				}),
			);

			expect(out).toBe("alice+2@example.com");
		});

		it("records the subjects whose values a load resolved, and not one read as erased", async () => {
			const node = await pg.node(
				layerPgKeptValues().pipe(
					Layer.provideMerge(layerPgAccessLog({ instance: "node-a" })),
				),
			);

			await pg.run(installPgSubjectAccess());

			const records = await node.run(
				Effect.gen(function* () {
					const customers = yield* makePgRepository({
						...keptSource,
						evolve: evolveCustomer,
						initial: initialCustomer,
					});

					yield* customers.save(
						"cus-1",
						0,
						[registered("cus-1", "Alice", "alice@example.com")],
						metadata,
					);
					yield* customers.save(
						"cus-2",
						0,
						[
							registered("cus-2", "Bob", "bob@example.com"),
							{
								_tag: "CustomerReferred",
								id: "cus-2",
								referrerId: "cus-1",
								note: "met at the fair",
								referrerName: "Alice",
								comment: "plain",
							},
						],
						metadata,
					);

					const sql = yield* SqlClient;

					yield* withAccess(
						{ actor: "clerk-2", purpose: "payment" },
						customers.load("cus-2"),
					);
					yield* sql`DELETE FROM personal_values WHERE subject = 'cus-1'`;
					yield* withAccess(
						{ actor: "clerk-3", purpose: "payment" },
						customers.load("cus-2"),
					);

					return yield* accesses({});
				}),
			);

			const seen = withoutIdAndAt(records).map((record) => [
				record.actor,
				record.subject,
			]);

			expect(seen.toSorted()).toEqual([
				["clerk-2", "cus-1"],
				["clerk-2", "cus-2"],
				["clerk-3", "cus-2"],
			]);
			expect(records[0]!.what).toEqual({ aggregate: ["Customer", "cus-2"] });
		});

		it("replaces a snapshot's rows, dropping a subject it no longer names", async () => {
			const node = await valuesNode();

			const row = (subject: string, value: string) => ({
				owner: "snapshot:Customer:cus-2",
				subject,
				aggregateType: "Customer",
				aggregateId: "cus-2",
				fields: {
					"[0]": { value, category: "name", path: "name", label: "name" },
				},
			});

			const out = await node.run(
				Effect.gen(function* () {
					const values = yield* KeptValues;

					yield* values.replace("snapshot:Customer:cus-2", [
						row("cus-1", "Alice"),
						row("cus-2", "Bob"),
					]);
					yield* values.replace("snapshot:Customer:cus-2", [
						row("cus-2", "Robert"),
					]);

					return yield* valueRows;
				}),
			);

			expect(out.map((each) => each.subject)).toEqual(["cus-2"]);
			expect(out[0]!.fields).toContain("Robert");
		});

		it("lets two loads write an aggregate's snapshot at once", async () => {
			// Each snapshot's rows are held a while before its row is written,
			// so the second load replaces them while the first has not committed.
			const slow = Layer.effect(
				KeptValues,
				Effect.map(Effect.service(KeptValues), (values) =>
					KeptValues.of({
						...values,
						replace: (owner, rows) =>
							Effect.andThen(
								values.replace(owner, rows),
								Effect.sleep("150 millis"),
							),
					}),
				),
			).pipe(Layer.provide(layerPgKeptValues()));

			const node = await pg.node(slow);

			const out = await node.run(
				Effect.gen(function* () {
					const customers = yield* repository(1);

					yield* customers.save(
						"cus-1",
						0,
						[registered("cus-1", "Alice", "alice@example.com")],
						metadata,
					);

					const loads = yield* Effect.all(
						[customers.load("cus-1"), customers.load("cus-1")],
						{ concurrency: "unbounded" },
					);

					return {
						names: loads.map((loaded) => loaded.state.name),
						values: yield* valueRows,
						again: (yield* customers.load("cus-1")).state.name,
					};
				}),
			);

			expect(out.names).toEqual(["Alice", "Alice"]);
			expect(
				out.values.filter((row) => row.owner.startsWith("snapshot:")),
			).toHaveLength(1);
			expect(out.again).toBe("Alice");
		});

		it("reads a reference moved to a place no value was written at as erased, and refuses one written in", async () => {
			const node = await valuesNode();

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const sql = yield* SqlClient;

					const [row] = yield* sql<{
						readonly event_id: string;
						readonly payload: string;
					}>`
						SELECT event_id::text AS event_id, payload::text AS payload FROM events
						WHERE event_type = 'CustomerReferred'
					`;

					const stored = JSON.parse(row!.payload) as Record<string, string>;
					const transform = yield* keptApart().bind(customerSource).transform;

					// The note's reference, copied over the undeclared comment.
					const moved = yield* transform.decode(
						{ ...stored, comment: stored.note! },
						{
							kind: "event",
							aggregateType: "Customer",
							aggregateId: "cus-2",
							eventType: "CustomerReferred",
							schemaVersion: 1,
							eventId: row!.event_id,
						},
					);

					const customers = yield* makePgRepository({
						...keptSource,
						evolve: evolveCustomer,
						initial: initialCustomer,
					});

					const typed = yield* Effect.result(
						customers.save(
							"cus-3",
							0,
							[registered("cus-3", stored.note!, "c@example.com")],
							metadata,
						),
					);

					return {
						moved,
						typed: Result.isFailure(typed)
							? (typed.failure as { readonly _tag: string })._tag
							: "success",
					};
				}),
			);

			expect(isErasedFields(out.moved)).toBe(true);
			expect(out.moved).toMatchObject({
				payload: { note: "met at the fair", comment: "" },
				erased: ["note"],
			});
			expect(out.typed).toBe("SerializationError");
		});
	},
);
