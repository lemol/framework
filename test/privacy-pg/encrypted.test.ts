import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { type StoredEvent, defineProjection, on } from "@lemol/framework/core";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { SubjectKeys, encrypted } from "@lemol/framework/privacy";
import {
	installPgSubjectKeys,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import {
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import { Effect, Layer, Result } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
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
import { wrapLayer } from "../support/subject-keys-suite";

const protectedSource = { ...customerSource, protect: encrypted() } as const;

const repository = (every = 100) =>
	makePgRepository({
		...protectedSource,
		evolve: evolveCustomer,
		initial: initialCustomer,
		snapshots: { codec: CustomerState, schemaVersion: 1, every },
	});

interface Seen {
	readonly id: string;
	readonly name: string;
	readonly email: string;
	readonly erased: ReadonlyArray<string>;
}

/** A read model in memory, and what each handler was told. */
const directory = (skip: boolean) => {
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
		name: skip ? "directory_skipping" : "directory",
		forget: "nothing to do",
		on: [
			on(
				protectedSource,
				{
					CustomerRegistered: (event, stored) =>
						record(event, event.name, stored),
					EmailChanged: (event, stored) => record(event, "-", stored),
				},
				skip ? { erased: "skip" } : {},
			),
		],
		reset: Effect.sync(() => {
			seen.length = 0;
		}),
	});

	return { projection, seen };
};

const rawPayloads = (table: "events" | "snapshots") =>
	Effect.flatMap(
		Effect.service(SqlClient),
		(sql) =>
			sql<{
				readonly aggregate_id: string;
				readonly payload: string;
			}>`SELECT aggregate_id, payload::text AS payload FROM ${sql(table)} ORDER BY aggregate_id`,
	);

describe("makePgRepository with protect", () => {
	it("refuses protect beside a hand-written payload, when it is made", () => {
		const payload = {
			encode: (json: unknown) => Effect.succeed(json),
			decode: (json: unknown) => Effect.succeed(json),
		} as never;

		const exit = Effect.runSyncExit(
			makePgRepository({
				...protectedSource,
				evolve: evolveCustomer,
				initial: initialCustomer,
				payload,
			}) as Effect.Effect<unknown>,
		);

		expect(String(exit)).toContain("states both protect and payload");
	});
});

describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"encrypted declared fields on Postgres through %s",
	(driver) => {
		let pg: PgFixture;

		beforeEach(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgEventStore());
			await pg.run(installPgSubjectKeys());
			await pg.run(installPgSubscriptions());
		});

		afterEach(() => pg.teardown());

		const keysNode = () =>
			pg.node(
				layerPgSubjectKeys({ cacheFor: "1 hour" }).pipe(
					Layer.provideMerge(wrapLayer),
				),
			);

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
			const node = await keysNode();

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const events = yield* rawPayloads("events");
					const snapshots = yield* rawPayloads("snapshots");
					const customers = yield* repository(2);

					return {
						events,
						snapshots,
						alice: (yield* customers.load("cus-1")).state,
					};
				}),
			);

			const raw = JSON.stringify([...out.events, ...out.snapshots]);
			// A sealed value's nonce and ciphertext are random base64url, which
			// spells a short name now and then ("…TCBobmBB8…"): look for the
			// secrets outside the sealed values.
			const unsealed = raw.replace(/pd1\.A256GCM\.[\w.-]+/g, "<sealed>");

			expect(out.events).toHaveLength(4);
			expect(out.snapshots).toHaveLength(2);

			for (const secret of [
				"Alice",
				"Bob",
				"example.com",
				"met at the fair",
				"2026-01-02",
			]) {
				expect(unsealed).not.toContain(secret);
			}

			expect(raw).toContain("plain");
			expect(raw).toContain("pd1.A256GCM.");
			expect(out.alice).toEqual({
				id: "cus-1",
				name: "Alice",
				email: "alice+2@example.com",
				active: true,
			});
		});

		it("reads a destroyed subject as erased: load, the snapshot after, a rebuild, and the handler", async () => {
			const node = await keysNode();
			const applied = directory(false);
			const skipped = directory(true);

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const keys = yield* SubjectKeys;
					const customers = yield* repository(2);

					yield* keys.destroy("cus-1");

					// From the snapshot written before the destroy.
					const fromSnapshot = yield* customers.load("cus-1");

					// An event with no declared field still appends; a load that
					// snapshots every event then reads the version-2 snapshot,
					// replays event 3 over it and writes a new snapshot.
					yield* customers.save(
						"cus-1",
						2,
						[{ _tag: "CustomerDeactivated", id: "cus-1" }],
						metadata,
					);

					const fromSnapshotAndEvent = yield* Effect.flatMap(
						repository(1),
						(each) => each.load("cus-1"),
					);

					// With no snapshots configured, every event is replayed.
					const fromEvents = yield* Effect.flatMap(
						makePgRepository({
							...protectedSource,
							evolve: evolveCustomer,
							initial: initialCustomer,
						}),
						(each) => each.load("cus-1"),
					);

					const snapshotRow = (yield* rawPayloads("snapshots")).find(
						(row) => row.aggregate_id === "cus-1",
					);

					const afterSnapshot = yield* customers.load("cus-1");
					const bob = yield* customers.load("cus-2");

					const refusal = yield* Effect.result(
						customers.save(
							"cus-1",
							3,
							[{ _tag: "EmailChanged", id: "cus-1", email: "new@example.com" }],
							metadata,
						),
					);

					const projector = yield* makePgProjector(applied.projection);
					const skipping = yield* makePgProjector(skipped.projection);

					yield* projector.rebuild;
					yield* skipping.rebuild;

					return {
						fromSnapshot: fromSnapshot.state,
						fromSnapshotAndEvent: fromSnapshotAndEvent.state,
						fromEvents: fromEvents.state,
						snapshot: JSON.parse(snapshotRow!.payload),
						afterSnapshot: afterSnapshot.state,
						bob: bob.state,
						refusal: Result.isFailure(refusal)
							? (refusal.failure as { readonly _tag: string })._tag
							: "success",
					};
				}),
			);

			const erasedAlice = {
				id: "cus-1",
				name: "",
				email: "erased@invalid.example",
			};

			expect(out.fromSnapshot).toEqual({ ...erasedAlice, active: true });
			expect(out.fromSnapshotAndEvent).toEqual({
				...erasedAlice,
				active: false,
			});
			expect(out.fromEvents).toEqual({ ...erasedAlice, active: false });
			expect(out.snapshot).toEqual({ ...erasedAlice, active: false });
			expect(out.afterSnapshot).toEqual({ ...erasedAlice, active: false });
			expect(out.refusal).toBe("SubjectForgotten");

			// The other customer reads, though their event names cus-1 too;
			// the referrer's name, sealed under cus-1's key, reads as erased.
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
			expect(skipped.seen).toEqual([
				{ id: "cus-2", name: "Bob", email: "bob@example.com", erased: [] },
			]);
		});

		it("tells the handler which fields of a second subject were erased", async () => {
			const node = await keysNode();
			const seen: Array<{
				readonly referrerName: string;
				readonly note: string;
				readonly erased: ReadonlyArray<string>;
			}> = [];

			const projection = defineProjection({
				name: "referrals",
				forget: "nothing to do",
				on: [
					on(protectedSource, {
						CustomerReferred: (event, stored) =>
							Effect.sync(() => {
								seen.push({
									referrerName: event.referrerName,
									note: event.note,
									erased: stored.erased ?? [],
								});
							}),
					}),
				],
			});

			await node.run(
				Effect.gen(function* () {
					yield* seed;
					yield* (yield* SubjectKeys).destroy("cus-1");
					yield* (yield* makePgProjector(projection)).catchUp;
				}),
			);

			expect(seen).toEqual([
				{ referrerName: "", note: "met at the fair", erased: ["referrerName"] },
			]);
		});

		it("fails to authenticate a value moved to another event or aggregate", async () => {
			const node = await keysNode();

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const sql = yield* SqlClient;

					// cus-2's registration, carrying cus-1's sealed name.
					yield* sql`
						UPDATE events SET payload = jsonb_set(payload, '{name}', (
							SELECT payload->'name' FROM events
							WHERE aggregate_id = 'cus-1' AND version = 1
						))
						WHERE aggregate_id = 'cus-2' AND version = 1
					`;

					// cus-1's second event, carrying its first event's email.
					yield* sql`
						UPDATE events SET payload = jsonb_set(payload, '{email}', (
							SELECT payload->'email' FROM events
							WHERE aggregate_id = 'cus-1' AND version = 1
						))
						WHERE aggregate_id = 'cus-1' AND version = 2
					`;

					const customers = yield* makePgRepository({
						...protectedSource,
						evolve: evolveCustomer,
						initial: initialCustomer,
					});

					const tagOf = (id: string) =>
						Effect.map(Effect.result(customers.load(id)), (result) =>
							Result.isFailure(result)
								? (result.failure as { readonly _tag: string })._tag
								: "success",
						);

					return { cus1: yield* tagOf("cus-1"), cus2: yield* tagOf("cus-2") };
				}),
			);

			expect(out).toEqual({
				cus1: "SerializationError",
				cus2: "SerializationError",
			});
		});

		it("still reads events written before an upcaster renamed a declared field", async () => {
			const node = await keysNode();

			const out = await node.run(
				Effect.gen(function* () {
					yield* seed;

					const v2 = yield* makePgRepository<
						string,
						Customer,
						CustomerEventV2,
						SubjectKeys
					>({
						...protectedSource,
						events: CustomerEventV2Codec,
						schemaVersion: 2,
						upcasters: customerUpcastersV2,
						evolve: (state, event) =>
							event._tag === "EmailChanged"
								? { ...state, email: event.contactEmail }
								: evolveCustomer(state, event as CustomerEvent),
						initial: initialCustomer,
					});

					const before = (yield* v2.load("cus-1")).state.email;

					yield* (yield* SubjectKeys).destroy("cus-1");

					return { before, after: (yield* v2.load("cus-1")).state.email };
				}),
			);

			expect(out).toEqual({
				before: "alice+2@example.com",
				after: "erased@invalid.example",
			});
		});
	},
);
