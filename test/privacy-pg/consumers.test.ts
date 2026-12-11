import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	type AggregateModel,
	checkConsumerPrivacy,
	decideWorkflow,
	defineProjection,
	on,
	personal,
	PolicyViolation,
	PrivacySettings,
	type Projection,
	SpanAttributes,
	Spans,
} from "@lemol/framework/core";
import {
	installPgEventStore,
	makePgRepository,
	type PgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	installPgCommandBus,
	makePgCommandBusLayer,
	PgCommandBus,
} from "@lemol/framework/monolith-pg";
import {
	describePrivacy,
	gdpr,
	keptApart,
	layerPrivacy,
} from "@lemol/framework/privacy";
import {
	installPgKeptValues,
	installPgSubjectKeys,
	layerPgKeptValues,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import {
	installPgSubscriptions,
	makePgProjector,
	makePgSubscription,
} from "@lemol/framework/utils-pg";
import {
	Cause,
	Context,
	Effect,
	Exit,
	Layer,
	Option,
	Result,
	Schedule,
	Schema,
} from "effect";
import { SqlClient } from "effect/sql/SqlClient";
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

/** Version 2 of the member's event: the email moved to `contactEmail`. */
const MemberJoinedV2 = Schema.TaggedStruct("MemberJoined", {
	id: Schema.String,
	contactEmail: personal(Schema.String, { category: "contact", erased: "" }),
});

const memberSourceV2 = {
	aggregateType: "Member",
	events: Schema.toCodecJson(MemberJoinedV2),
	schemaVersion: 2,
	subject: "id",
	upcasters: {
		MemberJoined: {
			1: (payload: Schema.Json) => {
				const { email: moved, ...rest } = payload as Record<
					string,
					Schema.Json
				>;

				return { ...rest, contactEmail: moved ?? "" };
			},
		},
	},
} as const;

/** A visit: version 1 declares nothing, version 2 an email. */
const Visited = Schema.TaggedStruct("Visited", { id: Schema.String });

const VisitedV2 = Schema.TaggedStruct("Visited", {
	id: Schema.String,
	email: personal(Schema.String, { category: "contact", erased: "" }),
});

const visitsV1 = {
	aggregateType: "Visit",
	events: Schema.toCodecJson(Visited),
	schemaVersion: 1,
	subject: "id",
	evolve: (count: number) => count + 1,
	initial: () => 0,
} as const;

const visitsV2 = {
	...visitsV1,
	events: Schema.toCodecJson(VisitedV2),
	schemaVersion: 2,
	upcasters: {
		Visited: {
			1: (payload: Schema.Json) => ({
				...(payload as Record<string, Schema.Json>),
				email: "",
			}),
		},
	},
} as const;

const JoinMember = Schema.TaggedStruct("JoinMember", {
	id: Schema.String,
	email: Schema.String,
});

type MemberRepository = PgRepository<string, number, typeof MemberJoined.Type>;

const MemberRepository = Context.Service<MemberRepository>(
	"test/privacy-pg/consumers/MemberRepository",
);

const memberModel: AggregateModel<
	string,
	number,
	typeof MemberJoined.Type,
	never,
	typeof JoinMember.Type,
	MemberRepository
> = {
	commands: JoinMember,
	events: memberSource.events,
	evolve: (count) => count + 1,
	decide: (_state, command) =>
		Result.succeed([
			{ _tag: "MemberJoined", id: command.id, email: command.email },
		]),
	repositoryService: MemberRepository,
};

const memberWorkflows = {
	JoinMember: decideWorkflow(memberModel, JoinMember, (command) => command.id),
};

/** A projection that keeps the emails it is given, as it is given them. */
const recording = (name: string) => {
	const seen: Array<string> = [];

	return {
		seen,
		projection: defineProjection({
			name,
			on: [
				on(memberSource, {
					MemberJoined: (event) =>
						Effect.sync(() => {
							seen.push(event.email);
						}),
				}),
			],
			forget: "nothing to do",
		}),
	};
};

/** Every value of `aggregate.id` the spans of `name` carry. */
const spanIds = (
	telemetry: ReturnType<typeof makeTelemetry>,
	name: string,
): ReadonlyArray<unknown> =>
	telemetry
		.named(name)
		.map((span) => span.attributes.get(SpanAttributes.aggregateId));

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

/** The settings in force now, under a preset; none without one. */
const inForce = Effect.map(Effect.serviceOption(PrivacySettings), (settings) =>
	Option.isSome(settings) ? settings.value.describe() : [],
);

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
			await pg.run(installPgKeptValues());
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

						return {
							parked: (yield* projector.parked)[0]!,
							described: yield* inForce,
						};
					}),
				).pipe(Effect.provide(telemetry.layer)),
			};
		};

		it("under gdpr() and nothing else, a parked aggregate's error holds no value and its log line no id", async () => {
			const node = await under(gdpr());
			const id = `cus-${crypto.randomUUID()}`;

			await node.run(save(id));

			const { program, telemetry } = park({});
			const { parked } = await node.run(program);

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

			const { parked } = await node.run(park({}).program);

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

			const { parked, described } = await node.run(program);

			// The handler read the value as written, not its ciphertext.
			expect(parked.error).toContain(`cannot project ${id} ${email}`);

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

			const { parked, described } = await node.run(program);

			expect(parked.error).toBe("Error");

			expect(
				described.filter((entry) => entry.from === "override"),
			).toMatchObject([
				{ setting: "failure-text", value: "safe", place: name },
			]);
		});
		it("under gdpr(), a projector's handler is given a declared value as written, and the events table holds none of it", async () => {
			const node = await under(gdpr());
			const id = `cus-${crypto.randomUUID()}`;
			const { seen, projection } = recording(`seen-${crypto.randomUUID()}`);

			await node.run(save(id));
			await node.run(
				Effect.scoped(
					Effect.flatMap(makePgProjector(projection), (p) => p.catchUp),
				),
			);

			expect(seen).toEqual([email]);

			const rows = await node.run(
				Effect.flatMap(
					SqlClient,
					(sql) =>
						sql<{ readonly payload: string }>`
							SELECT payload::text AS payload FROM events WHERE aggregate_type = 'Member'
						`,
				),
			);

			expect(rows.length).toBe(1);
			expect(rows[0]!.payload).not.toContain(email);
		});

		/** A node under gdpr() that keeps values apart where a repository asks. */
		const keeping = () =>
			pg.node(
				Layer.merge(
					layerPrivacy(gdpr()).pipe(Layer.provideMerge(keys)),
					layerPgKeptValues(),
				),
			);

		const saveKept = (id: string) =>
			Effect.flatMap(
				makePgRepository({ ...members, protect: keptApart() }),
				(repository) =>
					repository.save(
						id,
						0,
						[{ _tag: "MemberJoined", id, email }],
						metadata,
					),
			);

		const storedPayloads = Effect.flatMap(
			SqlClient,
			(sql) =>
				sql<{ readonly payload: string }>`
					SELECT payload::text AS payload FROM events WHERE aggregate_type = 'Member'
				`,
		);

		it("under gdpr(), a projector built before a repository that keeps its values apart is given the value as written, not the reference", async () => {
			const node = await keeping();
			const id = `cus-${crypto.randomUUID()}`;
			const { seen, projection } = recording(`first-${crypto.randomUUID()}`);

			const rows = await node.run(
				Effect.scoped(
					Effect.gen(function* () {
						// Built first: no repository has told the preset its form.
						const projector = yield* makePgProjector(projection);

						yield* saveKept(id);
						yield* projector.catchUp;

						return yield* storedPayloads;
					}),
				),
			);

			expect(rows[0]!.payload).toContain("pv1.KEPT.");
			expect(rows[0]!.payload).not.toContain(email);
			expect(seen).toEqual([email]);
		});

		it("a projector on a node of its own reads a repository that keeps its values apart as written", async () => {
			const producer = await keeping();
			const consumer = await keeping();
			const id = `cus-${crypto.randomUUID()}`;
			const { seen, projection } = recording(`apart-${crypto.randomUUID()}`);

			await producer.run(saveKept(id));
			await consumer.run(
				Effect.scoped(
					Effect.flatMap(makePgProjector(projection), (p) => p.catchUp),
				),
			);

			expect(seen).toEqual([email]);
		});

		it("a projector with no values table to read a kept reference from fails the read, and never hands the reference on", async () => {
			const producer = await keeping();
			const consumer = await under(gdpr());
			const id = `cus-${crypto.randomUUID()}`;
			const { seen, projection } = recording(`novalues-${crypto.randomUUID()}`);

			await producer.run(saveKept(id));

			const exit = await consumer.run(
				Effect.scoped(
					Effect.flatMap(makePgProjector(projection), (p) => p.catchUp),
				).pipe(Effect.exit),
			);

			expect(Exit.isFailure(exit)).toBe(true);
			expect(
				(defectOf(exit) as { readonly message?: string }).message,
			).toContain("KeptValues");
			expect(seen).toEqual([]);
		});

		it("under gdpr(), a string that only looks like a kept reference, in a field nothing declares, is read as the encrypted source wrote it", async () => {
			const node = await under(gdpr());
			const id = `pv1.KEPT.${crypto.randomUUID()}`;
			const { seen, projection } = recording(`typed-${crypto.randomUUID()}`);

			await node.run(save(id));
			await node.run(
				Effect.scoped(
					Effect.flatMap(makePgProjector(projection), (p) => p.catchUp),
				),
			);

			expect(seen).toEqual([email]);
		});

		it("under gdpr(), a projector of a later version reads a value kept apart before its field moved, and an undeclared string that only looks like a reference as written", async () => {
			const producer = await keeping();
			const typist = await under(gdpr());
			const consumer = await keeping();
			const kept = `cus-${crypto.randomUUID()}`;
			const typed = `pv1.KEPT.${crypto.randomUUID()}`;
			const seen: Array<string> = [];

			// Both written at version 1, where the email was `email`.
			await producer.run(saveKept(kept));
			await typist.run(save(typed));

			const projection = defineProjection({
				name: `moved_${crypto.randomUUID().replaceAll("-", "")}`,
				on: [
					on(memberSourceV2, {
						MemberJoined: (event) =>
							Effect.sync(() => {
								seen.push(`${event.id} ${event.contactEmail}`);
							}),
					}),
				],
				forget: "nothing to do",
			});

			await consumer.run(
				Effect.scoped(
					Effect.flatMap(makePgProjector(projection), (p) => p.catchUp),
				),
			);

			expect(seen.toSorted()).toEqual(
				[`${kept} ${email}`, `${typed} ${email}`].toSorted(),
			);
		});

		/** A subscription to Visit by name alone, which fails on every event with its id and an email. */
		const visitSubscription = Effect.flatMap(makePgRepository(visitsV1), () =>
			makePgSubscription({
				name: `visits-${crypto.randomUUID()}`,
				filter: { aggregateTypes: ["Visit"] },
				handle: (event) =>
					Effect.sync(() => {
						throw new Error(`cannot handle ${event.aggregateId} ${email}`);
					}),
			}),
		);

		/** Version 2 of Visit, built, and one visit written with an email. */
		const visitWithEmail = (id: string) =>
			Effect.flatMap(makePgRepository(visitsV2), (repository) =>
				repository.save(id, 0, [{ _tag: "Visited", id, email }], metadata),
			);

		const holdsNothing = (
			telemetry: ReturnType<typeof makeTelemetry>,
			id: string,
		) => {
			for (const log of telemetry.logs) {
				expect(log.message).not.toContain(id);
				expect(log.message).not.toContain(email);
				expect(log.cause ?? "").not.toContain(email);
			}
		};

		it("under gdpr(), a subscription started again with the same options, after a source it reads by name declares a field, keeps values out of its failure text", async () => {
			const node = await under(gdpr());
			const id = `vis-${crypto.randomUUID()}`;

			const telemetry = makeTelemetry();

			const parked = await node.run(
				Effect.scoped(
					Effect.gen(function* () {
						const subscription = yield* visitSubscription;

						// A first run, while Visit declares nothing, then stopped.
						yield* checkConsumerPrivacy(subscription);
						yield* Effect.scoped(
							Effect.andThen(
								Effect.forkScoped(subscription.run(runOptions)),
								Effect.sleep("30 millis"),
							),
						);

						yield* visitWithEmail(id);

						// Started again, with the same options.
						yield* Effect.forkScoped(subscription.run(runOptions));
						yield* eventually(subscription.parked, (rows) => rows.length === 1);

						return (yield* subscription.parked)[0]!;
					}),
				).pipe(Effect.provide(telemetry.layer)),
			);

			expect(parked.aggregateId).toBe(id);
			expect(parked.error).toBe("Error");
			holdsNothing(telemetry, id);
		});

		it("under gdpr(), a subscription running when a source it reads by name comes to declare a field keeps values out of its failure text", async () => {
			const node = await under(gdpr());
			const id = `vis-${crypto.randomUUID()}`;
			const telemetry = makeTelemetry();

			const parked = await node.run(
				Effect.scoped(
					Effect.gen(function* () {
						const subscription = yield* visitSubscription;

						// Running, and held to Visit as it declares nothing.
						yield* checkConsumerPrivacy(subscription);
						yield* Effect.forkScoped(subscription.run(runOptions));
						yield* Effect.sleep("30 millis");
						yield* visitWithEmail(id);

						yield* eventually(subscription.parked, (rows) => rows.length === 1);

						return (yield* subscription.parked)[0]!;
					}),
				).pipe(Effect.provide(telemetry.layer)),
			);

			expect(parked.aggregateId).toBe(id);
			expect(parked.error).toBe("Error");
			holdsNothing(telemetry, id);
		});

		it("under gdpr(), a command bus gives its inline projection the value as written, and its dispatch spans no raw id", async () => {
			const node = await under(gdpr());
			const id = `cus-${crypto.randomUUID()}`;
			const { seen, projection } = recording(`inline-${crypto.randomUUID()}`);
			const telemetry = makeTelemetry();
			const Bus = PgCommandBus<typeof JoinMember.Type, never>();

			await node.run(installPgCommandBus());
			const bus = makePgCommandBusLayer<
				typeof JoinMember.Type,
				never,
				MemberRepository
			>({
				workflows: memberWorkflows,
				projections: [projection],
			}).pipe(
				Layer.provideMerge(
					Layer.effect(MemberRepository, makePgRepository(members)),
				),
			);

			await node.run(
				Effect.flatMap(Effect.service(Bus), (dispatcher) =>
					dispatcher.dispatch({ _tag: "JoinMember", id, email }),
				).pipe(Effect.provide(bus), Effect.provide(telemetry.layer)),
			);

			expect(seen).toEqual([email]);

			const ids = [
				...spanIds(telemetry, Spans.load),
				...spanIds(telemetry, Spans.append),
			];

			expect(ids.length).toBeGreaterThan(0);

			for (const each of ids) {
				expect(each).toBeDefined();
				expect(each).not.toBe(id);
			}
		});

		it("a projector built under gdpr() holds to it when it is run with no preset in its context", async () => {
			const node = await under(gdpr());
			const id = `cus-${crypto.randomUUID()}`;

			await node.run(save(id));

			const parked = await node.run(
				Effect.scoped(
					Effect.gen(function* () {
						const projector = yield* makePgProjector(failing, {
							name: `outside-${crypto.randomUUID()}`,
						});

						// The run is called where no preset is in context.
						yield* Effect.forkScoped(
							projector
								.run(runOptions)
								.pipe(
									Effect.updateContext(Context.omit(PrivacySettings)),
								) as Effect.Effect<never>,
						);

						yield* eventually(projector.parked, (rows) => rows.length === 1);

						return (yield* projector.parked)[0]!;
					}),
				),
			);

			expect(parked.error).toBe("Error");
		});

		it("a subscription on a node of its own, whose preset has built no repository, keeps values out of its failure text, filtered or not", async () => {
			const producer = await under(gdpr());
			const consumer = await under(gdpr());
			const id = `cus-${crypto.randomUUID()}`;

			await producer.run(save(id));

			const parkedBy = (
				filter: { readonly aggregateTypes: ReadonlyArray<string> } | undefined,
			) =>
				Effect.scoped(
					Effect.gen(function* () {
						const subscription = yield* makePgSubscription({
							name: `apart-${crypto.randomUUID()}`,
							handle: (event) =>
								Effect.sync(() => {
									throw new Error(`cannot handle ${event.aggregateId}`);
								}),
							...(filter === undefined ? {} : { filter }),
						});

						yield* Effect.forkScoped(subscription.run(runOptions));
						yield* eventually(subscription.parked, (rows) => rows.length === 1);

						return (yield* subscription.parked)[0]!;
					}),
				);

			const filtered = await consumer.run(
				parkedBy({ aggregateTypes: ["Member"] }),
			);

			const unfiltered = await consumer.run(parkedBy(undefined));

			expect(filtered.error).toBe("Error");
			expect(unfiltered.error).toBe("Error");

			// With no preset on the consumer's node, the full text, as before.
			const plain = await pg.node(keys);

			expect(
				(await plain.run(parkedBy({ aggregateTypes: ["Member"] }))).error,
			).toContain(`cannot handle ${id}`);
		});

		it("under gdpr(), a repository's spans carry its ids hashed; a store that states plain ids is refused without a reason, and listed as an override with one", async () => {
			const id = `cus-${crypto.randomUUID()}`;
			const telemetry = makeTelemetry();

			const on = (observability: Parameters<typeof pg.store>[0]) =>
				layerPrivacy(gdpr()).pipe(
					Layer.provideMerge(
						layerPgSubjectKeys().pipe(Layer.provideMerge(wrapLayer)),
					),
					Layer.provideMerge(pg.store(observability)),
				);

			const loadAndSave = Effect.gen(function* () {
				const repository = yield* makePgRepository(members);

				yield* repository.save(
					id,
					0,
					[{ _tag: "MemberJoined", id, email }],
					metadata,
				);
				yield* repository.load(id);

				return yield* describePrivacy();
			});

			await Effect.runPromise(
				Effect.scoped(loadAndSave).pipe(
					Effect.provide(on({})),
					Effect.provide(telemetry.layer),
				),
			);

			const ids = [
				...spanIds(telemetry, Spans.load),
				...spanIds(telemetry, Spans.append),
			];

			expect(ids.length).toBe(2);

			for (const each of ids) {
				expect(typeof each).toBe("string");
				expect(each).not.toBe(id);
			}

			const refused = await Effect.runPromise(
				Effect.scoped(loadAndSave).pipe(
					Effect.provide(on({ aggregateId: "plain" })),
					Effect.exit,
				),
			);

			expect(defectOf(refused)).toBeInstanceOf(PolicyViolation);
			expect((defectOf(refused) as PolicyViolation).findings).toMatchObject([
				{
					rule: "spans.aggregate-id",
					source: "Member",
					path: "aggregateId",
					clause: expect.any(String),
				},
			]);

			const reason = "ids are opaque and the traces stay in the region";
			const kept = makeTelemetry();

			const described = await Effect.runPromise(
				Effect.scoped(
					Effect.andThen(
						Effect.flatMap(SqlClient, (sql) => sql`DELETE FROM events`),
						loadAndSave,
					),
				).pipe(
					Effect.provide(
						on({ aggregateId: "plain", aggregateIdReason: reason }),
					),
					Effect.provide(kept.layer),
				),
			);

			expect(spanIds(kept, Spans.load)).toEqual([id]);
			expect(
				described.filter((entry) => entry.from === "override"),
			).toMatchObject([
				{
					setting: "spans.aggregate-id",
					value: "plain",
					place: "Member",
					reason,
				},
			]);
		});
	},
);
