import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	checkConsumerPrivacy,
	defineProjection,
	on,
	personal,
	PolicyViolation,
	PrivacySettings,
} from "@lemol/framework/core";
import {
	layerCommandWorkers,
	layerPartitionedProjector,
	layerPgQueues,
	layerProcessManager,
	makeCommandQueue,
	makeOutbox,
	makePartitionedProjector,
	makeProcessManager,
	type Reaction,
	react,
} from "@lemol/framework/distributed-pg";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	installPgCommandBus,
	PgCommandBus,
} from "@lemol/framework/monolith-pg";
import { gdpr, hipaa, layerPrivacy } from "@lemol/framework/privacy";
import {
	installPgSubjectKeys,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import { installPgSubscriptions } from "@lemol/framework/utils-pg";
import { Cause, Effect, Exit, Layer, Option, Schedule, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { metadata } from "../support/customer";
import { eventually } from "../support/eventually";
import { type PgFixture, makePgFixture, pgAvailable } from "../support/pg";
import { wrapLayer } from "../support/subject-keys-suite";

/** A message whose email is declared. */
const Welcome = Schema.Struct({
	id: Schema.String,
	email: personal(Schema.String, {
		category: "contact",
		erased: "",
		subject: "id",
	}),
});

const email = "ada@example.org";

/** The settings in force now, under a preset; none without one. */
const inForce = Effect.map(Effect.serviceOption(PrivacySettings), (settings) =>
	Option.isSome(settings) ? settings.value.describe() : [],
);

const defectOf = (exit: Exit.Exit<unknown, unknown>): unknown =>
	Exit.isFailure(exit) ? Cause.squash(exit.cause) : undefined;

describe.skipIf(!pgAvailable)("queues under layerPrivacy on Postgres", () => {
	let pg: PgFixture;

	beforeEach(async () => {
		pg = await makePgFixture();
		await pg.run(installPgEventStore());
		await pg.run(installPgCommandBus());
		await pg.run(installPgSubjectKeys());
	});

	afterEach(() => pg.teardown());

	const keys = layerPgSubjectKeys().pipe(Layer.provideMerge(wrapLayer));
	const queues = layerPgQueues({ pollInterval: "10 millis" });

	/** Publishes one message, relays it to a failing delivery, and answers its last failure. */
	const fails = (options: {
		readonly failureText?: "full" | undefined;
		readonly failureTextReason?: string | undefined;
	}) =>
		Effect.scoped(
			Effect.gen(function* () {
				const sql = yield* SqlClient;
				const name = `welcome-${crypto.randomUUID()}`;

				const outbox = yield* makeOutbox({
					name,
					schema: Welcome,
					maxAttempts: 1,
					retrySchedule: Schedule.spaced("5 millis"),
				});

				const id = yield* outbox.publish({ id: "mem-1", email });

				yield* Effect.forkScoped(
					outbox.relay(
						(message) =>
							Effect.sync(() => {
								throw new Error(`cannot welcome ${message.email}`);
							}),
						options,
					),
				);

				const row = yield* eventually(
					sql<{
						readonly state: string;
						readonly last_failure: string | null;
					}>`
						SELECT state, last_failure FROM effect_queue
						WHERE queue_name = ${name} AND id = ${id}
					`.pipe(Effect.map((rows) => rows[0])),
					(found) => found?.state === "failed",
				);

				return {
					name,
					lastFailure: row?.last_failure ?? "",
					described: yield* inForce,
				};
			}),
		);

	it("under gdpr() and nothing else, a relay of declared messages keeps no value in its failure", async () => {
		const node = await pg.node(
			Layer.mergeAll(
				queues,
				layerPrivacy(gdpr()).pipe(Layer.provideMerge(keys)),
			),
		);

		const { lastFailure } = await node.run(fails({}));

		expect(lastFailure).not.toBe("");
		expect(lastFailure).not.toContain(email);
	});

	it("with no layerPrivacy, the relay keeps the full text, as before", async () => {
		const node = await pg.node(Layer.mergeAll(queues, keys));

		const { lastFailure } = await node.run(fails({}));

		expect(lastFailure).toContain(email);
	});

	it("under gdpr(), full failure text on a relay fails when it starts without a reason, and is listed as an override with one", async () => {
		const node = await pg.node(
			Layer.mergeAll(
				queues,
				layerPrivacy(gdpr()).pipe(Layer.provideMerge(keys)),
			),
		);

		const refused = await node.run(
			Effect.scoped(
				Effect.flatMap(
					makeOutbox({ name: "loud", schema: Welcome }),
					(outbox) => outbox.relay(() => Effect.void, { failureText: "full" }),
				),
			).pipe(Effect.exit),
		);

		expect(defectOf(refused)).toBeInstanceOf(PolicyViolation);
		expect((defectOf(refused) as PolicyViolation).findings).toMatchObject([
			{
				rule: "failure-text",
				source: "loud",
				schema: "queue",
				path: "failureText",
				clause: "GDPR Art. 5(1)(f)",
			},
		]);

		const reason = "the mail provider is inside the processing agreement";
		const { name, lastFailure, described } = await node.run(
			fails({ failureText: "full", failureTextReason: reason }),
		);

		expect(lastFailure).toContain(email);

		expect(described.filter((entry) => entry.from === "override")).toEqual([
			expect.objectContaining({
				setting: "failure-text",
				value: "full",
				place: name,
				reason,
			}),
		]);
	});
});

const MemberJoined = Schema.TaggedStruct("MemberJoined", {
	id: Schema.String,
	email: personal(Schema.String, { category: "contact", erased: "" }),
});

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

/** A command whose email is declared: its queue is a consumer of a declared source. */
const Greet = Schema.TaggedStruct("Greet", {
	id: Schema.String,
	email: personal(Schema.String, {
		category: "contact",
		erased: "",
		subject: "id",
	}),
});

const greetings = { name: "greetings", commands: Greet };

const Bus = PgCommandBus<typeof Greet.Type, never>();

/** A bus that is never reached: the layers below fail before any work. */
const unreached = Layer.succeed(Bus, {
	dispatch: () => Effect.die("unreached"),
} as never);

const runOptions = {
	deadLetterAfter: 1,
	park: "aggregate",
	retrySchedule: Schedule.spaced("5 millis"),
	pollInterval: "10 millis",
} as const;

describe.skipIf(!pgAvailable)(
	"process managers, command workers and partitioned projectors under layerPrivacy on Postgres",
	() => {
		let pg: PgFixture;

		beforeEach(async () => {
			pg = await makePgFixture();
			await pg.run(installPgEventStore());
			await pg.run(installPgCommandBus());
			await pg.run(installPgSubscriptions());
			await pg.run(installPgSubjectKeys());
		});

		afterEach(() => pg.teardown());

		const keys = layerPgSubjectKeys().pipe(Layer.provideMerge(wrapLayer));
		const queues = Layer.orDie(layerPgQueues({ pollInterval: "10 millis" }));

		const under = () =>
			pg.node(
				Layer.mergeAll(
					queues,
					layerPrivacy(gdpr()).pipe(Layer.provideMerge(keys)),
				),
			);

		const save = (id: string) =>
			Effect.flatMap(makePgRepository(members), (repository) =>
				repository.save(id, 0, [{ _tag: "MemberJoined", id, email }], metadata),
			);

		it("under gdpr(), a process manager's reaction is given a declared value as written, and a failed one keeps no value", async () => {
			const node = await under();
			const id = `mem-${crypto.randomUUID()}`;
			const seen: Array<string> = [];

			await node.run(save(id));

			await node.run(
				Effect.scoped(
					Effect.gen(function* () {
						const queue = yield* makeCommandQueue(greetings);

						const manager = yield* makeProcessManager({
							name: `greeter-${crypto.randomUUID()}`,
							queue,
							on: [
								react(memberSource, {
									MemberJoined: (event): ReadonlyArray<typeof Greet.Type> => {
										seen.push(event.email);

										return [];
									},
								}),
							],
						});

						yield* manager.catchUp;
					}),
				),
			);

			expect(seen).toEqual([email]);

			const parked = await node.run(
				Effect.scoped(
					Effect.gen(function* () {
						const queue = yield* makeCommandQueue(greetings);

						const manager = yield* makeProcessManager({
							name: `failing-${crypto.randomUUID()}`,
							queue,
							on: [
								react(memberSource, {
									MemberJoined: (event): ReadonlyArray<typeof Greet.Type> => {
										throw new Error(`cannot greet ${event.id} ${event.email}`);
									},
								}),
							],
						});

						yield* Effect.forkScoped(manager.run(runOptions));
						yield* eventually(manager.parked, (rows) => rows.length === 1);

						return (yield* manager.parked)[0]!;
					}),
				),
			);

			expect(parked.error).toBe("Error");
		});

		it("layerProcessManager builds each reaction once, and refuses full failure text without a reason at start", async () => {
			let built = 0;

			const counted: Reaction<typeof Greet.Type> = (emit) => {
				built += 1;

				return react(memberSource, {
					MemberJoined: (): ReadonlyArray<typeof Greet.Type> => [],
				})(emit);
			};

			const manager = (failureText?: "full") =>
				layerProcessManager(
					{
						name: `counted-${crypto.randomUUID()}`,
						queue: makeCommandQueue(greetings),
						on: [counted],
					},
					{ pollInterval: "10 millis", failureText },
				);

			// With no preset, as without one.
			const plain = await pg.node(queues);

			await plain.run(Effect.scoped(Layer.build(manager())));

			expect(built).toBe(1);

			const node = await under();
			const refused = await node.run(
				Effect.scoped(Layer.build(manager("full"))).pipe(Effect.exit),
			);

			expect(built).toBe(2);
			expect(defectOf(refused)).toBeInstanceOf(PolicyViolation);
			expect((defectOf(refused) as PolicyViolation).findings).toMatchObject([
				{ rule: "failure-text", schema: "queue", path: "failureText" },
			]);
		});

		it("under gdpr(), command workers refuse full failure text without a reason at start, and list it with one", async () => {
			const node = await under();

			const refused = await node.run(
				Effect.scoped(
					Layer.build(
						layerCommandWorkers(greetings, Bus, { failureText: "full" }).pipe(
							Layer.provide(unreached),
						),
					),
				).pipe(Effect.exit),
			);

			expect(defectOf(refused)).toBeInstanceOf(PolicyViolation);
			expect((defectOf(refused) as PolicyViolation).findings).toMatchObject([
				{
					rule: "failure-text",
					source: "greetings",
					schema: "queue",
					path: "failureText",
					clause: "GDPR Art. 5(1)(f)",
				},
			]);

			const reason = "the tracker is inside the processing agreement";

			const described = await node.run(
				Effect.scoped(
					Effect.andThen(
						Layer.build(
							layerCommandWorkers(greetings, Bus, {
								failureText: "full",
								failureTextReason: reason,
							}).pipe(Layer.provide(unreached)),
						),
						inForce,
					),
				),
			);

			expect(described.filter((entry) => entry.from === "override")).toEqual([
				expect.objectContaining({
					setting: "failure-text",
					value: "full",
					place: "greetings",
					reason,
				}),
			]);
		});

		it("under gdpr(), a partitioned projector reads declared values as written, and refuses full failure text without a reason at start", async () => {
			const node = await under();
			const id = `mem-${crypto.randomUUID()}`;
			const seen: Array<string> = [];

			const projection = defineProjection({
				name: `seen_${crypto.randomUUID().replaceAll("-", "")}`,
				on: [
					on(memberSource, {
						MemberJoined: (event) =>
							Effect.sync(() => {
								seen.push(event.email);
							}),
					}),
				],
				forget: "nothing to do",
			});

			await node.run(save(id));
			await node.run(
				Effect.scoped(
					Effect.flatMap(
						makePartitionedProjector(projection, { partitions: 2 }),
						(projector) => projector.catchUp,
					),
				),
			);

			expect(seen).toEqual([email]);

			const refused = await node.run(
				Effect.scoped(
					Layer.build(
						layerPartitionedProjector(projection, {
							partitions: 2,
							failureText: "full",
							pollInterval: "10 millis",
						}),
					),
				).pipe(Effect.exit),
			);

			expect(defectOf(refused)).toBeInstanceOf(PolicyViolation);
			expect((defectOf(refused) as PolicyViolation).findings).toMatchObject([
				{
					rule: "failure-text",
					source: projection.name,
					schema: "projection",
					path: "failureText",
				},
			]);
		});

		it("under gdpr(), every lane of a partitioned projector is one consumer: registered once, its override listed once", async () => {
			const node = await under();
			const reason = "the error tracker is inside the processing agreement";

			const projection = defineProjection({
				name: `lanes_${crypto.randomUUID().replaceAll("-", "")}`,
				on: [on(memberSource, { MemberJoined: () => Effect.void })],
				forget: "nothing to do",
			});

			const { registered, listed } = await node.run(
				Effect.scoped(
					Effect.gen(function* () {
						const projector = yield* makePartitionedProjector(projection, {
							partitions: 3,
						});

						// Each lane's run holds its options to the preset.
						for (const lane of projector.partitions) {
							yield* checkConsumerPrivacy(lane, {
								failureText: "full",
								failureTextReason: reason,
							});
						}

						const settings = yield* PrivacySettings;

						return {
							registered: settings
								.consumers()
								.filter((each) => each.place === projection.name).length,
							listed: (yield* inForce).filter(
								(entry) =>
									entry.from === "override" && entry.place === projection.name,
							),
						};
					}),
				),
			);

			expect(registered).toBe(1);
			expect(listed).toMatchObject([
				{ setting: "failure-text", value: "full", reason },
			]);
		});
		it("under hipaa, an enqueue without an actor is refused, and one with it is accepted", async () => {
			const node = await pg.node(
				Layer.mergeAll(
					queues,
					layerPrivacy(hipaa({ keepAtLeast: "6 years" })).pipe(
						Layer.provideMerge(keys),
					),
					keys,
				),
			);

			const refused = await node.run(
				Effect.scoped(
					Effect.gen(function* () {
						const queue = yield* makeCommandQueue(greetings);

						return yield* queue.enqueue({
							_tag: "Greet",
							id: "mem-1",
							email,
						} as typeof Greet.Type);
					}),
				).pipe(Effect.exit),
			);

			expect(refused._tag).toBe("Failure");
			expect(String((refused as any).cause ?? refused)).toContain("actor");
			expect(String((refused as any).cause ?? refused)).toContain(
				"HIPAA 45 CFR 164.312(b)",
			);

			const id = await node.run(
				Effect.scoped(
					Effect.gen(function* () {
						const queue = yield* makeCommandQueue(greetings);

						return yield* queue.enqueue(
							{ _tag: "Greet", id: "mem-1", email } as typeof Greet.Type,
							{ actor: "clerk-1" },
						);
					}),
				),
			);

			expect(typeof id).toBe("string");
			expect(id.length).toBeGreaterThan(0);
		});
	},
);
