import { describe, expect, test } from "bun:test";
import { personal } from "@lemol/framework/core";
import {
	type DeferredRequest,
	type ErasureRequest,
	type RetentionAction,
	type RetentionCandidate,
	type RetentionStore,
	deferredForgetOptions,
	dueRetentionActions,
	forgetOrDefer,
	layerRetentionSweeper,
	makeRetentionKeptUntil,
	makeRetentionPlans,
	makeRetentionSweeper,
	retentionCutoff,
	toRetentionBatchSize,
} from "@lemol/framework/privacy";
import { Duration, Effect, Schema } from "effect";
import { TestClock } from "effect/testing";

const Registered = Schema.TaggedStruct("Registered", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", erased: "" }),
	health: personal(Schema.String, { category: "health", erased: "" }),
});

/** Names a second subject, whose name is theirs. */
const Referred = Schema.TaggedStruct("Referred", {
	id: Schema.String,
	referrerId: Schema.String,
	referrerName: personal(Schema.String, {
		category: "name",
		erased: "",
		subject: "referrerId",
	}),
});

const Closed = Schema.TaggedStruct("Closed", { id: Schema.String });

const events = Schema.toCodecJson(Schema.Union([Registered, Referred, Closed]));

const patient = {
	aggregateType: "Patient",
	events,
	schemaVersion: 1,
	subject: "id",
	retention: {
		byCategory: {
			health: { after: "30 days", from: "event", then: "forget-subject" },
		},
		default: {
			after: "1 year",
			from: { event: "Closed" },
			then: "forget-subject",
		},
	},
} as const;

const day = 86_400_000;
const start = new Date("2026-01-31T00:00:00.000Z");

const candidate = (
	overrides: Partial<RetentionCandidate> = {},
): RetentionCandidate => ({
	aggregateId: "p-1",
	firstAt: start,
	lastAt: start,
	closing: new Map(),
	live: true,
	subjects: [
		{ subject: "p-1", eventType: "Registered", paths: ["name", "health"] },
		{ subject: "ref-1", eventType: "Referred", paths: ["referrerName"] },
	],
	...overrides,
});

describe("retention plans", () => {
	test("group a source's categories by the rule each resolves to", () => {
		const [plan] = makeRetentionPlans([patient]);

		expect(plan?.aggregateType).toBe("Patient");
		expect(plan?.closingEvents).toEqual(["Closed"]);
		expect(plan?.forgets).toBe(true);
		expect(plan?.archives).toBe(false);
		expect(
			plan?.groups.map((group) => [
				group.rule.after,
				group.categories === "all" ? "all" : [...group.categories].toSorted(),
			]),
		).toEqual([
			["1 year", ["name"]],
			["30 days", ["health"]],
		]);
	});

	test("leave out a source no rule reaches, and let a category rule reach one", () => {
		const bare = {
			aggregateType: "Bare",
			events,
			schemaVersion: 1,
			subject: "id",
		};

		expect(makeRetentionPlans([bare])).toEqual([]);

		const [plan] = makeRetentionPlans([bare], {
			name: { after: "2 years", from: "last-event", then: "forget-subject" },
		});

		expect(plan?.groups.map((group) => group.categories)).toEqual([
			new Set(["name"]),
		]);
	});

	test("forget only the subjects whose fields a due rule governs", () => {
		const [plan] = makeRetentionPlans([patient]);

		// The health rule is due; the default, on names, is not.
		const health = dueRetentionActions(
			plan!,
			candidate(),
			new Date(start.getTime() + 30 * day),
			new Set(),
		);

		expect(health).toEqual([
			{
				then: "forget-subject",
				subject: "p-1",
				aggregate: ["Patient", "p-1"],
				dueAt: "2026-03-02T00:00:00.000Z",
			},
		]);

		// A day short of it, nothing.
		expect(
			dueRetentionActions(
				plan!,
				candidate(),
				new Date(start.getTime() + 29 * day),
				new Set(),
			),
		).toEqual([]);

		// Once a year has passed since the close, the referrer's name too.
		const closedAt = new Date(start.getTime() + 10 * day);

		const both = dueRetentionActions(
			plan!,
			candidate({ closing: new Map([["Closed", closedAt]]), lastAt: closedAt }),
			new Date("2027-02-10T00:00:00.000Z"),
			new Set(),
		);

		expect(
			both.map((action) => action.then === "forget-subject" && action.subject),
		).toEqual(["p-1", "ref-1"]);
	});

	test("name a subject once in a run, however many aggregates make it due", () => {
		const [plan] = makeRetentionPlans([patient]);
		const seen = new Set<string>();
		const at = new Date("2028-01-01T00:00:00.000Z");

		const first = dueRetentionActions(plan!, candidate(), at, seen);

		const second = dueRetentionActions(
			plan!,
			candidate({ aggregateId: "p-2" }),
			at,
			seen,
		);

		expect(first.length).toBe(2);
		expect(second).toEqual([]);
	});

	test("archive a live aggregate once, and a wholly archived one not at all", () => {
		const [plan] = makeRetentionPlans([
			{
				aggregateType: "Order",
				events: Schema.toCodecJson(Closed),
				schemaVersion: 1,
				retention: { after: "1 year", from: "last-event", then: "archive" },
			},
		]);

		const at = new Date("2028-01-01T00:00:00.000Z");

		expect(
			dueRetentionActions(plan!, candidate({ subjects: [] }), at, new Set()),
		).toEqual([
			{
				then: "archive",
				aggregate: ["Order", "p-1"],
				dueAt: "2027-01-31T00:00:00.000Z",
			},
		]);
		expect(
			dueRetentionActions(
				plan!,
				candidate({ subjects: [], live: false }),
				at,
				new Set(),
			),
		).toEqual([]);
	});

	test("read candidates far enough back that a month's end is not missed", () => {
		const [plan] = makeRetentionPlans([
			{
				...patient,
				retention: { after: "1 month", from: "event", then: "forget-subject" },
			},
		]);

		// January 31st plus a month is February 28th: due on that day,
		// though February 28th less a month is January 28th.
		const at = new Date("2026-02-28T00:00:00.000Z");

		expect(retentionCutoff(plan!, at).getTime()).toBeGreaterThanOrEqual(
			start.getTime(),
		);
		expect(
			dueRetentionActions(plan!, candidate(), at, new Set()).length,
		).toBeGreaterThan(0);
	});
});

/** A store with nothing in it: each test overrides what it reads. */
const emptyStore = (
	overrides: Partial<RetentionStore<never>> = {},
): RetentionStore<never> => ({
	candidates: () => Effect.succeed([]),
	subjectCandidates: () => Effect.succeed([]),
	deferredRequests: () => Effect.succeed([]),
	redefer: () => Effect.void,
	forget: () => Effect.succeed(true),
	archive: () => Effect.succeed(true),
	...overrides,
});

/** Invoices kept a year from the close, then the customer forgotten after two. */
const invoiced = {
	...patient,
	aggregateType: "Invoiced",
	retention: {
		keepAtLeast: "1 year",
		after: "2 years",
		from: { event: "Closed" },
		then: "forget-subject",
	},
} as const;

describe("retention minimum", () => {
	test("keep a subject until the latest minimum over its aggregates ends", async () => {
		const asked: Array<string> = [];
		const closedAt = new Date("2026-03-01T00:00:00.000Z");

		const keptUntil = makeRetentionKeptUntil(makeRetentionPlans([invoiced]), {
			subjectCandidates: (_plan, subject) =>
				Effect.sync(() => {
					asked.push(subject);

					return subject === "p-1"
						? [
								candidate({
									closing: new Map([["Closed", closedAt]]),
									lastAt: closedAt,
								}),
								// Still open: counted from its last event, later.
								candidate({
									aggregateId: "p-2",
									lastAt: new Date("2026-05-01T00:00:00.000Z"),
									subjects: [
										{
											subject: "p-1",
											eventType: "Registered",
											paths: ["name"],
										},
									],
								}),
							]
						: [];
				}),
		});

		const within = await Effect.runPromise(
			keptUntil("p-1", new Date("2026-06-01T00:00:00.000Z")),
		);

		const past = await Effect.runPromise(
			keptUntil("p-1", new Date("2027-05-01T00:00:00.000Z")),
		);

		const stranger = await Effect.runPromise(
			keptUntil("p-9", new Date("2026-06-01T00:00:00.000Z")),
		);

		expect(within?.toISOString()).toBe("2027-05-01T00:00:00.000Z");
		expect(past).toBeUndefined();
		expect(stranger).toBeUndefined();
		expect(asked).toEqual(["p-1", "p-1", "p-9"]);

		// No rule with a minimum: the store is not asked.
		const none = makeRetentionKeptUntil(makeRetentionPlans([patient]), {
			subjectCandidates: () => Effect.die("asked"),
		});

		expect(
			await Effect.runPromise(none("p-1", new Date("2026-06-01"))),
		).toBeUndefined();
	});

	test("restrict and defer a forget inside a minimum, and forget past it", async () => {
		const deferred: Array<[string, string, string]> = [];
		const forgotten: Array<string> = [];
		const until = new Date("2027-03-01T00:00:00.000Z");

		const request = (subject: string): ErasureRequest => ({
			subject,
			status: "deferred",
			requestedAt: "2026-06-01T00:00:00.000Z",
			deferredUntil: until.toISOString(),
			forgottenAt: undefined,
			age: Duration.zero,
		});

		const forget = forgetOrDefer({
			keptUntil: (subject) =>
				Effect.succeed(subject === "p-3" ? undefined : until),
			subjectStatus: (subject) =>
				Effect.succeed(subject === "p-2" ? "forgotten" : "active"),
			defer: (subject, when, options) =>
				Effect.sync(() => {
					deferred.push([subject, when.toISOString(), options.reason]);

					return request(subject);
				}),
			forget: (subject) =>
				Effect.sync(() => {
					forgotten.push(subject);

					return {
						status: "forgotten" as const,
						subject,
						forgottenAt: "2026-06-01T00:00:00.000Z",
						appended: true,
						snapshotsDeleted: 0,
						tagsDeleted: 0,
					};
				}),
		});

		const options = { reason: "erasure request", actor: "dpo" };

		const outcomes = await Effect.runPromise(
			Effect.all([
				forget("p-1", options),
				forget("p-2", options),
				forget("p-3", options),
			]),
		);

		expect(outcomes[0]).toEqual({
			status: "deferred",
			subject: "p-1",
			until: "2027-03-01T00:00:00.000Z",
			restricted: true,
			requestedAt: "2026-06-01T00:00:00.000Z",
			forgottenAt: undefined,
			appended: false,
			snapshotsDeleted: 0,
			tagsDeleted: 0,
		});
		expect(outcomes.map((outcome) => outcome.status)).toEqual([
			"deferred",
			"forgotten",
			"forgotten",
		]);
		expect(deferred).toEqual([
			["p-1", "2027-03-01T00:00:00.000Z", "erasure request"],
		]);
		// Already forgotten, it is forgotten again, which changes nothing.
		expect(forgotten).toEqual(["p-2", "p-3"]);
	});

	test("complete deferred requests first, move one whose minimum moved, and list the same", async () => {
		const at = new Date("2027-03-01T00:00:00.000Z");
		const pages: Array<DeferredRequest | undefined> = [];
		const moved: Array<[string, string]> = [];
		const forgotten: Array<[string, string]> = [];

		const requests: ReadonlyArray<DeferredRequest> = [
			{ subject: "p-1", until: new Date("2027-02-01T00:00:00.000Z") },
			{ subject: "p-2", until: new Date("2027-02-15T00:00:00.000Z") },
			{ subject: "p-3", until: at },
		];

		const store = emptyStore({
			deferredRequests: (when, after, limit) =>
				Effect.sync(() => {
					pages.push(after);

					const from =
						after === undefined
							? 0
							: requests.findIndex((entry) => entry.subject === after.subject) +
								1;

					return requests
						.slice(from)
						.filter((entry) => entry.until <= when)
						.slice(0, limit);
				}),
			// p-2 wrote again since: its minimum now ends later.
			subjectCandidates: (_plan, subject) =>
				Effect.succeed(
					subject === "p-2"
						? [
								candidate({
									aggregateId: "p-2",
									lastAt: new Date("2026-06-01T00:00:00.000Z"),
									subjects: [
										{
											subject: "p-2",
											eventType: "Registered",
											paths: ["name"],
										},
									],
								}),
							]
						: [],
				),
			redefer: (subject, until) =>
				Effect.sync(() => {
					moved.push([subject, until.toISOString()]);
				}),
			forget: (subject, options) =>
				Effect.sync(() => {
					forgotten.push([subject, options.actor]);

					return true;
				}),
		});

		const sweeper = makeRetentionSweeper([invoiced], undefined, store);

		const { due, done } = await Effect.runPromise(
			Effect.gen(function* () {
				yield* TestClock.setTime(at.getTime());

				const due = yield* sweeper.retentionDue({ batchSize: 2 });
				const before = moved.length;
				const done = yield* sweeper.sweepRetention({ batchSize: 2 });

				expect(before).toBe(0);

				return { due, done };
			}).pipe(Effect.provide(TestClock.layer())),
		);

		const expected: ReadonlyArray<RetentionAction> = [
			{
				then: "forget-deferred",
				subject: "p-1",
				dueAt: "2027-02-01T00:00:00.000Z",
			},
			{
				then: "forget-deferred",
				subject: "p-3",
				dueAt: "2027-03-01T00:00:00.000Z",
			},
		];

		expect(due).toEqual(expected);
		expect(done).toEqual(expected);
		expect(moved).toEqual([["p-2", "2027-06-01T00:00:00.000Z"]]);
		expect(forgotten).toEqual([
			["p-1", deferredForgetOptions.actor],
			["p-3", deferredForgetOptions.actor],
		]);
		expect(pages).toEqual([undefined, requests[1], undefined, requests[1]]);
	});

	test("hold a due rule back while another aggregate's minimum keeps the subject", async () => {
		const at = new Date("2029-01-01T00:00:00.000Z");
		const closedAt = new Date("2026-03-01T00:00:00.000Z");

		const sweeper = makeRetentionSweeper(
			[invoiced],
			undefined,
			emptyStore({
				candidates: () =>
					Effect.succeed([
						candidate({
							closing: new Map([["Closed", closedAt]]),
							lastAt: closedAt,
						}),
					]),
				subjectCandidates: (_plan, subject) =>
					Effect.succeed(
						subject === "ref-1"
							? [
									candidate({
										aggregateId: "p-7",
										lastAt: new Date("2028-06-01T00:00:00.000Z"),
										subjects: [
											{
												subject: "ref-1",
												eventType: "Registered",
												paths: ["name"],
											},
										],
									}),
								]
							: [],
					),
			}),
		);

		const due = await Effect.runPromise(sweeper.retentionDue({ at }));

		expect(
			due.map((action) => action.then === "forget-subject" && action.subject),
		).toEqual(["p-1"]);
	});
});

describe("retention sweeper", () => {
	test("refuse a batch that is not a positive whole number", async () => {
		expect(() => toRetentionBatchSize(0)).toThrow(RangeError);
		expect(() => toRetentionBatchSize(1.5)).toThrow(RangeError);
		expect(toRetentionBatchSize(undefined)).toBe(100);

		const sweeper = makeRetentionSweeper([patient], undefined, emptyStore());

		const refused = await Effect.runPromise(
			Effect.flip(sweeper.retentionDue({ batchSize: -1 })),
		);

		expect(refused._tag).toBe("StorageError");
	});

	test("refuse a layer that would never run, or run without pause", () => {
		const sweeper = makeRetentionSweeper([], undefined, emptyStore());

		expect(() => layerRetentionSweeper(sweeper, { every: "0 millis" })).toThrow(
			RangeError,
		);
		expect(() => layerRetentionSweeper(sweeper, { batchSize: 0 })).toThrow(
			RangeError,
		);
	});

	test("read pages until one comes back short, and tell only what changed", async () => {
		const pages: Array<string | undefined> = [];
		const forgotten: Array<string> = [];

		const sweeper = makeRetentionSweeper([patient], undefined, {
			...emptyStore(),
			candidates: (_plan, _cutoff, afterId, limit) =>
				Effect.sync(() => {
					pages.push(afterId);

					const ids = ["p-1", "p-2", "p-3"].filter(
						(id) => afterId === undefined || id > afterId,
					);

					return ids.slice(0, limit).map((id) =>
						candidate({
							aggregateId: id,
							subjects: [
								{ subject: id, eventType: "Registered", paths: ["health"] },
							],
						}),
					);
				}),
			forget: (subject) =>
				Effect.sync(() => {
					forgotten.push(subject);

					// Another node forgot p-2 first.
					return subject !== "p-2";
				}),
			archive: () => Effect.succeed(true),
		});

		const done = await Effect.runPromise(
			Effect.gen(function* () {
				yield* TestClock.setTime(Date.parse("2027-01-01T00:00:00.000Z"));

				return yield* sweeper.sweepRetention({ batchSize: 2 });
			}).pipe(Effect.provide(TestClock.layer())),
		);

		expect(pages).toEqual([undefined, "p-2"]);
		expect(forgotten).toEqual(["p-1", "p-2", "p-3"]);
		expect(
			done.map((action) => action.then === "forget-subject" && action.subject),
		).toEqual(["p-1", "p-3"]);
	});
});
