import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	defineProjection,
	on,
	personal,
	PolicyViolation,
	type Projection,
} from "@lemol/framework/core";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { makePgCommandBusLayer } from "@lemol/framework/monolith-pg";
import { describePrivacy, gdpr, layerPrivacy } from "@lemol/framework/privacy";
import {
	installPgSubjectKeys,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import {
	installPgSubscriptions,
	makePgProjector,
} from "@lemol/framework/utils-pg";
import { Cause, Effect, Exit, Layer, Schedule, Schema } from "effect";
import { metadata } from "../support/customer";
import { eventually } from "../support/eventually";
import {
	type PgFixture,
	makePgFixture,
	pgAvailable,
	pgDrivers,
} from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";
import { makeTelemetry } from "../support/telemetry";

const MemberJoined = Schema.TaggedStruct("MemberJoined", {
	id: Schema.String,
	email: personal(Schema.String, { category: "contact", erased: "" }),
});

/** A source whose one declared field reads as text sealed or not. */
const memberSource = {
	aggregateType: "Member",
	events: Schema.toCodecJson(MemberJoined),
	schemaVersion: 1,
	subject: "id",
} as const;

const members = {
	...memberSource,
	evolve: (count: number) => count + 1,
	initial: () => 0,
};

const email = "ada@example.org";

/** Fails on every customer, with the customer's id and email in its message. */
const failing = defineProjection({
	name: "failing_members",
	on: [
		on(memberSource, {
			MemberJoined: (event) =>
				Effect.sync(() => {
					throw new Error(`cannot project ${event.id} ${event.email}`);
				}),
		}),
	],
	forget: "nothing to do",
});

const defectOf = (exit: Exit.Exit<unknown, unknown>): unknown =>
	Exit.isFailure(exit) ? Cause.squash(exit.cause) : undefined;

const runOptions = {
	deadLetterAfter: 1,
	park: "aggregate",
	retrySchedule: Schedule.spaced("5 millis"),
	pollInterval: "10 millis",
} as const;

describe.skipIf(!pgAvailable).each([...pgDrivers])(
	"consumers under layerPrivacy on Postgres through %s",
	(driver) => {
		let pg: PgFixture;

		beforeEach(async () => {
			pg = await makePgFixture({ driver });
			await pg.run(installPgEventStore());
			await pg.run(installPgSubscriptions());
			await pg.run(installPgSubjectKeys());
		});

		afterEach(() => pg.teardown());

		const keys = layerPgSubjectKeys().pipe(Layer.provideMerge(wrapLayer));

		const under = (preset: Parameters<typeof layerPrivacy>[0]) =>
			pg.node(layerPrivacy(preset).pipe(Layer.provideMerge(keys)));

		const save = (id: string) =>
			Effect.flatMap(makePgRepository(members), (repository) =>
				repository.save(id, 0, [{ _tag: "MemberJoined", id, email }], metadata),
			);

		/** Parks the one customer saved, and answers its parked row and the logs. */
		const park = (options: {
			readonly failureText?: "full" | "safe" | undefined;
			readonly failureTextReason?: string | undefined;
		}) => {
			const telemetry = makeTelemetry();
			const name = `failing-${crypto.randomUUID()}`;

			return {
				telemetry,
				name,
				program: Effect.scoped(
					Effect.gen(function* () {
						const projector = yield* makePgProjector(failing, { name });

						yield* Effect.forkScoped(
							projector.run({ ...runOptions, ...options }),
						);

						yield* eventually(projector.parked, (rows) => rows.length === 1);

						return (yield* projector.parked)[0]!;
					}),
				).pipe(Effect.provide(telemetry.layer)),
			};
		};

		it("under gdpr() and nothing else, a parked aggregate's error holds no value and its log line no id", async () => {
			const node = await under(gdpr());
			const id = `cus-${crypto.randomUUID()}`;

			await node.run(save(id));

			const { program, telemetry } = park({});
			const parked = await node.run(program);

			expect(parked.aggregateId).toBe(id);
			expect(parked.error).toBe("Error");

			const parking = telemetry.logs.filter((log) =>
				log.message.includes("parked aggregate"),
			);

			expect(parking.length).toBeGreaterThan(0);

			for (const log of telemetry.logs) {
				expect(log.message).not.toContain(id);
				expect(log.message).not.toContain(email);
				expect(log.cause).not.toContain(email);
			}
		});

		it("with no layerPrivacy, a parked aggregate's error is the full text, as before", async () => {
			const node = await pg.node(keys);
			const id = `cus-${crypto.randomUUID()}`;

			await node.run(save(id));

			const parked = await node.run(park({}).program);

			expect(parked.error).toContain(`cannot project ${id}`);
		});

		it("under gdpr(), a projector of a projection with no forget hook over a declared source is refused when it is built", async () => {
			const node = await under(gdpr());

			// defineProjection refuses it; one put together by hand is refused by the preset.
			expect(() =>
				defineProjection({
					name: "no_forget",
					on: [on(memberSource, { MemberJoined: () => Effect.void })],
				}),
			).toThrow("forget");

			const bare = {
				...failing,
				name: "no_forget",
				forget: undefined,
			} as unknown as Projection<never, never>;

			const refused = await node.run(
				Effect.scoped(makePgProjector(bare)).pipe(Effect.exit),
			);

			expect(defectOf(refused)).toBeInstanceOf(PolicyViolation);
			expect((defectOf(refused) as PolicyViolation).findings).toMatchObject([
				{
					rule: "forget.hook",
					source: "Member",
					schema: "projection",
					path: "no_forget",
					clause: "GDPR Art. 17(1)",
				},
			]);

			// A command bus that runs it inline is refused alike.
			const inline = await node.run(
				Effect.scoped(
					Layer.build(
						makePgCommandBusLayer({ workflows: {}, projections: [bare] }),
					),
				).pipe(Effect.exit),
			);

			expect(defectOf(inline)).toBeInstanceOf(PolicyViolation);
			expect((defectOf(inline) as PolicyViolation).findings).toMatchObject([
				{ rule: "forget.hook", source: "Member", path: "no_forget" },
			]);

			// With no preset, the same projector is built.
			const plain = await pg.node(keys);
			const built = await plain.run(
				Effect.scoped(makePgProjector(bare)).pipe(Effect.exit),
			);

			expect(Exit.isSuccess(built)).toBe(true);
		});

		it("under gdpr(), full failure text without a reason fails when the consumer starts; with one it is kept and listed as an override", async () => {
			const node = await under(gdpr());
			const id = `cus-${crypto.randomUUID()}`;

			await node.run(save(id));

			const refused = await node.run(
				Effect.scoped(
					Effect.flatMap(makePgProjector(failing, { name: "loud" }), (p) =>
						p.run({ ...runOptions, failureText: "full" }),
					),
				).pipe(Effect.exit),
			);

			expect(defectOf(refused)).toBeInstanceOf(PolicyViolation);
			expect((defectOf(refused) as PolicyViolation).findings).toMatchObject([
				{
					rule: "failure-text",
					source: "loud",
					schema: "projection",
					path: "failureText",
					clause: "GDPR Art. 5(1)(f)",
				},
			]);

			const reason = "the error tracker is inside the processing agreement";
			const { program, name } = park({
				failureText: "full",
				failureTextReason: reason,
			});

			const parked = await node.run(program);

			expect(parked.error).toContain(`cannot project ${id}`);

			const described = await node.run(describePrivacy());

			expect(
				described.filter((entry) => entry.from === "override"),
			).toMatchObject([
				{
					setting: "failure-text",
					value: "full",
					from: "override",
					place: name,
					reason,
					clause: "GDPR Art. 5(1)(f)",
				},
			]);
		});

		it("under gdpr(), safe failure text given at the consumer is recorded as an override", async () => {
			const node = await under(gdpr());
			const id = `cus-${crypto.randomUUID()}`;

			await node.run(save(id));

			const { program, name } = park({ failureText: "safe" });

			expect((await node.run(program)).error).toBe("Error");

			const described = await node.run(describePrivacy());

			expect(
				described.filter((entry) => entry.from === "override"),
			).toMatchObject([
				{ setting: "failure-text", value: "safe", place: name },
			]);
		});
	},
);
