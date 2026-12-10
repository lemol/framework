import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { personal, PolicyViolation, unprotected } from "@lemol/framework/core";
import {
	installPgEventStore,
	makePgRepository,
	makePgTaggedEventStore,
} from "@lemol/framework/eventstore-pg";
import {
	describePrivacy,
	gdpr,
	keptApart,
	layerPrivacy,
	pciDss,
} from "@lemol/framework/privacy";
import {
	installPgKeptValues,
	installPgSubjectKeys,
	layerPgKeptValues,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import { Cause, Context, Effect, Exit, Layer, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import {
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

const PaymentTaken = Schema.TaggedStruct("PaymentTaken", {
	id: Schema.String,
	pan: personal(Schema.String, { category: "card-number", erased: "" }),
	amount: Schema.Number,
});

const CardVerified = Schema.TaggedStruct("CardVerified", {
	id: Schema.String,
	cvv: personal(Schema.String, {
		category: { name: "card-verification", special: false },
		erased: "",
	}),
});

const payments = {
	aggregateType: "Payment",
	events: Schema.toCodecJson(PaymentTaken),
	schemaVersion: 1,
	subject: "id",
	evolve: (state: number) => state + 1,
	initial: () => 0,
};

const customers = {
	...customerSource,
	evolve: evolveCustomer,
	initial: initialCustomer,
	snapshots: { codec: CustomerState, schemaVersion: 1, every: 1 },
};

const rawRows = Effect.flatMap(Effect.service(SqlClient), (sql) =>
	Effect.all([
		sql<{
			readonly payload: string;
		}>`SELECT payload::text AS payload FROM events`,
		sql<{
			readonly payload: string;
		}>`SELECT payload::text AS payload FROM snapshots`,
	]),
).pipe(Effect.map((tables) => JSON.stringify(tables.flat())));

const defectOf = (exit: Exit.Exit<unknown, unknown>): unknown =>
	Exit.isFailure(exit) ? Cause.squash(exit.cause) : undefined;

interface Row {
	readonly aggregate_type?: string;
	readonly payload: string;
}

const rows = Effect.flatMap(Effect.service(SqlClient), (sql) =>
	Effect.all({
		events: sql<Row>`SELECT aggregate_type, payload::text AS payload FROM events`,
		snapshots: sql<Row>`SELECT payload::text AS payload FROM snapshots`,
	}),
);

const sealed = (value: unknown) =>
	typeof value === "string" && value.startsWith("pd1.A256GCM.");

/** One role's rows — an aggregate type's events, or the snapshots — counted, and whether each seals every field named. */
const role = (
	list: ReadonlyArray<Row>,
	fields: ReadonlyArray<string>,
	aggregateType?: string,
) => {
	const own = list.filter(
		(row) =>
			aggregateType === undefined || row.aggregate_type === aggregateType,
	);

	return {
		count: own.length,
		sealed:
			own.length > 0 &&
			own.every((row) => {
				const payload = JSON.parse(row.payload) as Record<string, unknown>;

				return fields.every((field) => sealed(payload[field]));
			}),
	};
};

const Repo = Context.Service<{ readonly built: true }>(
	"test/layer-privacy-pg/Repo",
);

describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"layerPrivacy on Postgres through %s",
	(driver) => {
		let pg: PgFixture;

		beforeEach(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgEventStore());
			await pg.run(installPgSubjectKeys());
			await pg.run(installPgKeptValues());
		});

		afterEach(() => pg.teardown());

		const keys = layerPgSubjectKeys().pipe(Layer.provideMerge(wrapLayer));

		const under = (preset: Parameters<typeof layerPrivacy>[0]) =>
			pg.node(layerPrivacy(preset).pipe(Layer.provideMerge(keys)));

		it("under gdpr() and nothing else, stores a declared field encrypted, in events, snapshots and tagged events", async () => {
			const node = await under(gdpr());

			const out = await node.run(
				Effect.gen(function* () {
					const repository = yield* makePgRepository(customers);

					yield* repository.save(
						"cus-1",
						0,
						[registered("cus-1", "Secret Name", "secret@example.com")],
						metadata,
					);

					const tagged = yield* makePgTaggedEventStore({
						...customerSource,
						aggregateType: "CustomerTagged",
					});

					yield* tagged.appendIf([
						{
							event: registered("t-1", "Secret Name", "secret@example.com"),
							tags: ["customer"],
						},
					]);

					const loaded = yield* repository.load("cus-1");

					return {
						state: loaded.state,
						raw: yield* rawRows,
						rows: yield* rows,
					};
				}),
			);

			for (const secret of ["Secret Name", "secret@example.com"]) {
				expect(out.raw).not.toContain(secret);
			}

			expect(role(out.rows.events, ["name", "email"], "Customer")).toEqual({
				count: 1,
				sealed: true,
			});
			expect(
				role(out.rows.events, ["name", "email"], "CustomerTagged"),
			).toEqual({ count: 1, sealed: true });
			expect(role(out.rows.snapshots, ["name", "email"])).toEqual({
				count: 1,
				sealed: true,
			});
			expect(out.state).toMatchObject({
				name: "Secret Name",
				email: "secret@example.com",
			});
		});

		it("with no layerPrivacy, stores what it stores", async () => {
			const node = await pg.node(keys);

			const raw = await node.run(
				Effect.gen(function* () {
					const repository = yield* makePgRepository(customers);

					yield* repository.save(
						"cus-1",
						0,
						[registered("cus-1", "Secret Name", "secret@example.com")],
						metadata,
					);

					return yield* rawRows;
				}),
			);

			expect(raw).toContain("secret@example.com");
		});

		it("under pciDss(), refuses a security code at start and keeps the card number readable in no row", async () => {
			const node = await under(pciDss());

			const refused = await node.run(
				makePgRepository({
					...payments,
					events: Schema.toCodecJson(
						Schema.Union([PaymentTaken, CardVerified]),
					),
				}).pipe(Effect.exit),
			);

			expect(defectOf(refused)).toBeInstanceOf(PolicyViolation);
			expect((defectOf(refused) as PolicyViolation).findings).toMatchObject([
				{
					rule: "forbidden-category",
					source: "Payment",
					path: "cvv",
					clause: "PCI DSS 3.3.1.2",
				},
			]);

			const raw = await node.run(
				Effect.gen(function* () {
					const repository = yield* makePgRepository(payments);

					yield* repository.save(
						"pay-1",
						0,
						[
							{
								_tag: "PaymentTaken",
								id: "pay-1",
								pan: "4111111111111111",
								amount: 10,
							},
						],
						metadata,
					);

					return { raw: yield* rawRows, rows: yield* rows };
				}),
			);

			expect(raw.raw).not.toContain("4111111111111111");
			expect(role(raw.rows.events, ["pan"], "Payment")).toEqual({
				count: 1,
				sealed: true,
			});
		});

		it("refuses at start a place that turns protection off under gdpr(), naming the source and the clause", async () => {
			const node = await under(gdpr());

			const exit = await node.run(
				makePgRepository({ ...customers, protect: unprotected() }).pipe(
					Effect.exit,
				),
			);

			const error = defectOf(exit) as PolicyViolation;

			expect(error).toBeInstanceOf(PolicyViolation);
			expect(error.message).toContain('Customer.CustomerRegistered "email"');
			expect(error.message).toContain("GDPR Art. 32(1)(a)");
		});

		it("keeps a place's own kept-apart protection, and lists it by its place", async () => {
			const node = await pg.node(
				Layer.merge(
					layerPrivacy(gdpr()).pipe(Layer.provideMerge(keys)),
					layerPgKeptValues(),
				),
			);

			const out = await node.run(
				Effect.gen(function* () {
					const repository = yield* makePgRepository({
						...customers,
						protect: keptApart(),
					});

					yield* repository.save(
						"cus-1",
						0,
						[registered("cus-1", "Secret Name", "secret@example.com")],
						metadata,
					);

					return {
						raw: yield* rawRows,
						described: yield* describePrivacy(),
					};
				}),
			);

			expect(out.raw).not.toContain("secret@example.com");
			expect(out.raw).toContain("pv1.KEPT.");
			expect(
				out.described.filter((entry) => entry.from === "override"),
			).toEqual([
				{
					setting: "protection",
					value: "kept-apart",
					preset: "gdpr",
					from: "override",
					place: "Customer",
					clause: "GDPR Art. 32(1)(a)",
				},
			]);
		});

		it("refuses at start a repository built beside the preset on the same client, before its first write", async () => {
			const repository = Layer.effect(
				Repo,
				Effect.gen(function* () {
					const built = yield* makePgRepository(customers);

					yield* built.save(
						"cus-1",
						0,
						[registered("cus-1", "Secret Name", "secret@example.com")],
						metadata,
					);

					return { built: true as const };
				}),
			);

			const node = await pg.node(
				Layer.merge(
					layerPrivacy(gdpr()).pipe(Layer.provideMerge(keys)),
					repository,
				).pipe(Layer.orDie),
			);

			const found = await node.run(Effect.service(Repo)).then(
				() => undefined,
				(error: unknown) => error,
			);

			expect(found).toBeInstanceOf(PolicyViolation);
			expect(
				(found as PolicyViolation).findings.map((each) => [
					each.rule,
					each.source,
					each.path,
					each.clause,
				]),
			).toContainEqual([
				"outside-preset",
				"Customer",
				"email",
				"GDPR Art. 32(1)(a)",
			]);

			const stored = await pg.run(rows);

			expect(stored.events).toEqual([]);
		});
	},
);
