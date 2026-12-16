import { describe, expect, it } from "bun:test";
import { CommandBus, personal } from "@lemol/framework/core";
import {
	type SQLiteRepository,
	SqliteDatabase,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { layerSqlite } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import {
	type RecordableEvent,
	type RecordedEvent,
	type RecordingScope,
	buildRecording,
	checkedScope,
	decodeRecording,
	makeSpanRecorder,
	maskPayload,
	recordVerification,
	recordedEvents,
	recordingDecisions,
} from "@lemol/framework/inspect";
import { exportRecording } from "@lemol/framework/inspect-sqlite";
import { makeCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import { accesses } from "@lemol/framework/privacy";
import {
	installSqliteSubjectAccess,
	layerSqliteAccessLog,
} from "@lemol/framework/privacy-sqlite";
import { makeSqliteEventStoreSchemaSql } from "@lemol/framework/utils-sqlite";
import { Context, Effect, Layer, Schema } from "effect";
import {
	type Account,
	type AccountCommand,
	type AccountError,
	type AccountEvent,
	AccountSnapshot,
	accountRepositoryConfig,
	accountSource,
	accountWorkflows,
} from "../../examples/bank/domain";
import { type SqliteDriver, sqliteDrivers } from "../support/sqlite";

const name = personal(Schema.String, { category: "name", erased: "" });

const Visit = Schema.TaggedStruct("Visit", {
	id: Schema.String,
	patient: Schema.Struct({ name, ward: Schema.String }),
	contacts: Schema.Array(
		Schema.Struct({
			phone: personal(Schema.String, { category: "contact", erased: "" }),
			kind: Schema.String,
		}),
	),
});

const visits = {
	aggregateType: "Visit",
	events: Schema.toCodecJson(Schema.Union([Visit])),
	schemaVersion: 1,
	subject: "id",
} as const;

const at = (second: number) => new Date(Date.UTC(2026, 0, 1, 9, 0, second));

const stored = (
	position: number,
	overrides: Partial<RecordableEvent>,
): RecordableEvent => ({
	globalSeq: position,
	eventId: `e${position}`,
	aggregateType: "Visit",
	aggregateId: "v1",
	version: position,
	eventType: "Visit",
	schemaVersion: 1,
	payload: {},
	metadata: { correlationId: "c1", causationId: "Admit" },
	occurredAt: at(position),
	...overrides,
});

const visit = {
	_tag: "Visit",
	id: "v1",
	patient: { name: "Ana Paula", ward: "north" },
	contacts: [
		{ phone: "+244 900 111 222", kind: "mobile" },
		{ phone: "+244 900 333 444", kind: "home" },
	],
};

describe("maskPayload", () => {
	it("replaces every declared value by its category, nested and in arrays", () => {
		expect(maskPayload(visits, "Visit", visit, "sealed")).toEqual({
			_tag: "Visit",
			id: "v1",
			patient: { name: { masked: "name", state: "sealed" }, ward: "north" },
			contacts: [
				{ phone: { masked: "contact", state: "sealed" }, kind: "mobile" },
				{ phone: { masked: "contact", state: "sealed" }, kind: "home" },
			],
		});
	});

	it("leaves an event of another type, and an absent field, alone", () => {
		expect(maskPayload(visits, "Other", visit)).toEqual(visit);
		expect(maskPayload(visits, "Visit", { _tag: "Visit", id: "v1" })).toEqual({
			_tag: "Visit",
			id: "v1",
		});
	});
});

describe("buildRecording", () => {
	const events = [
		stored(1, { payload: visit }),
		stored(2, {
			aggregateType: "$subject",
			aggregateId: "v1",
			eventType: "SubjectForgotten",
			version: 1,
			payload: { subject: "v1", actor: "dpo", reason: "request" },
		}),
	];

	it("never lets a declared value into a masked recording", () => {
		const recording = buildRecording({
			system: "ward",
			sources: [visits],
			events: [events[0]!],
			recordedAt: at(30),
		});

		const text = JSON.stringify(recording);

		expect(recording.values).toBe("masked");
		expect(text).not.toContain("Ana Paula");
		expect(text).not.toContain("+244");
		expect(text).toContain("north");
		expect(recordedEvents(recording)[0]?.subjects).toEqual(["v1"]);
		expect(decodeRecording(JSON.parse(text))).toEqual(recording);
	});

	it("gives a dispatch as many of its correlation's events as it stored, and a repeat none", () => {
		const dispatch = (id: string, stored: number) => ({
			kind: "dispatch" as const,
			id,
			at: at(1).toISOString(),
			command: "Admit",
			correlationId: "c1",
			outcome: { status: "accepted" as const, events: [] },
			stored,
		});

		const recording = buildRecording({
			system: "ward",
			sources: [visits],
			events: [stored(1, { payload: visit }), stored(2, { payload: visit })],
			dispatches: [
				dispatch("first", 1),
				dispatch("repeat", 0),
				dispatch("next", 1),
			],
			recordedAt: at(30),
		});

		const linked = recording.entries.flatMap((entry) =>
			entry.kind === "dispatch" ? [entry] : [],
		);

		expect(linked.map((entry) => entry.outcome)).toEqual([
			{ status: "accepted", events: [1] },
			{ status: "accepted", events: [] },
			{ status: "accepted", events: [2] },
		]);
		expect(linked.some((entry) => "stored" in entry)).toBe(false);
	});

	it("reads a forgotten subject's values as erased, and its marker as an operation", () => {
		const recording = buildRecording({
			system: "ward",
			sources: [visits],
			events,
			recordedAt: at(30),
		});

		const [first] = recordedEvents(recording);

		expect(first?.erased).toEqual(["patient.name", "contacts[].phone"]);
		expect(first?.payload).toMatchObject({
			patient: { name: { masked: "name", state: "erased" } },
		});

		expect(
			recording.entries.filter((entry) => entry.kind === "privacy"),
		).toEqual([
			{
				kind: "privacy",
				at: at(2).toISOString(),
				op: "forget",
				subject: "v1",
				position: 2,
				actor: "dpo",
				reason: "request",
			},
		]);
	});

	it("keeps the values only when asked to, and says so", () => {
		const recording = buildRecording({
			system: "ward",
			sources: [visits],
			events: [events[0]!],
			values: "clear",
		});

		expect(recording.values).toBe("clear");
		expect(recordedEvents(recording)[0]?.payload).toEqual(visit);
	});

	it("folds no state of a source that declares personal data, unless clear", () => {
		const model = {
			initial: () => ({ visits: 0 }),
			evolve: (state: { visits: number }) => ({ visits: state.visits + 1 }),
			phase: (state: { visits: number }) => (state.visits > 0 ? "seen" : "new"),
		};

		const masked = buildRecording({
			system: "ward",
			sources: [visits],
			models: { Visit: model },
			events: [events[0]!],
		});

		const clear = buildRecording({
			system: "ward",
			sources: [visits],
			models: { Visit: model },
			events: [events[0]!],
			values: "clear",
		});

		expect(recordedEvents(masked)[0]?.state).toBeUndefined();
		expect(recordedEvents(masked)[0]?.phase).toBe("seen");
		expect(recordedEvents(clear)[0]?.state).toEqual({ visits: 1 });
	});

	it("tells a verification as sound, or as what broke and where", () => {
		expect(
			recordVerification(
				{ status: "sound", sealedTo: { globalSeq: 9 } },
				at(1),
			),
		).toMatchObject({ op: "verify", through: 9, result: "sound" });

		expect(
			recordVerification(
				{
					status: "broken",
					kind: "altered",
					at: { globalSeq: 4 },
					detail: "payload hash differs",
					verifiedTo: { globalSeq: 3 },
				},
				at(1),
			),
		).toMatchObject({
			through: 3,
			result: "altered",
			breaks: [{ position: 4, what: "payload hash differs" }],
		});
	});
});

type AccountRepository = SQLiteRepository<string, Account, AccountEvent>;

const AccountRepository = Context.Service<AccountRepository>(
	"test/inspect/recording/AccountRepository",
);

const Bus = CommandBus<AccountCommand, AccountError>();

const bank = (connect: SqliteDriver[2] = layerSqlite) => {
	const Database = connect({
		dbPath: ":memory:",
		schemaStatements: makeSqliteEventStoreSchemaSql(),
	});

	return makeCommandBusLayer<AccountCommand, AccountError, AccountRepository>({
		workflows: accountWorkflows(AccountRepository),
	}).pipe(
		Layer.provideMerge(
			Layer.effect(
				AccountRepository,
				makeSQLiteRepository({
					...accountRepositoryConfig,
					tableName: "events",
				}),
			),
		),
		Layer.provideMerge(layerSqliteAccessLog()),
		Layer.provideMerge(Database),
	);
};

const model = {
	...accountRepositoryConfig,
	phase: (state: Account) =>
		state.closed ? "closed" : state.open ? "open" : "new",
};

describe("a recording asked for no states", () => {
	const ticks = {
		aggregateType: "Tally",
		events: Schema.toCodecJson(
			Schema.Union([Schema.TaggedStruct("Ticked", { id: Schema.String })]),
		),
		schemaVersion: 1,
	} as const;

	const tally = {
		...ticks,
		initial: () => 0,
		evolve: (seen: number) => seen + 1,
		phase: (seen: number) => (seen > 1 ? "many" : "one"),
	};

	const told = (states?: boolean) =>
		recordedEvents(
			buildRecording({
				system: "tally",
				sources: [ticks],
				models: { Tally: tally },
				events: [1, 2].map((position) =>
					stored(position, {
						aggregateType: "Tally",
						aggregateId: "t1",
						eventType: "Ticked",
						payload: { _tag: "Ticked", id: "t1" },
					}),
				),
				states,
			}),
		);

	it("tells each event's phase, and its state unless asked not to", () => {
		expect(told().map((event) => [event.phase, event.state])).toEqual([
			["one", 1],
			["many", 2],
		]);

		expect(told(false).map((event) => [event.phase, event.state])).toEqual([
			["one", undefined],
			["many", undefined],
		]);
	});
});

describe("a recording of part of a log", () => {
	const counted = {
		...visits,
		initial: () => 0,
		evolve: (seen: number) => seen + 1,
		phase: (seen: number) => `seen ${seen}`,
	};

	const scope = {
		streams: [{ aggregateType: "Visit", aggregateId: "v1" }],
		tip: 9,
	};

	it("folds what came before it, and tells none of it", () => {
		const recording = buildRecording({
			system: "ward",
			sources: [visits],
			models: { Visit: counted },
			before: [stored(1, { payload: visit }), stored(2, { payload: visit })],
			events: [stored(3, { payload: visit })],
			scope,
		});

		expect(recordedEvents(recording).map((event) => event.position)).toEqual([
			3,
		]);
		expect(recordedEvents(recording)[0]?.phase).toBe("seen 3");
		expect(recording.scope).toEqual(scope);
		expect(decodeRecording(JSON.parse(JSON.stringify(recording)))).toEqual(
			recording,
		);
	});

	it("reads a value as erased by a marker it does not tell", () => {
		const recording = buildRecording({
			system: "ward",
			sources: [visits],
			before: [
				stored(2, {
					aggregateType: "$subject",
					aggregateId: "v1",
					eventType: "SubjectForgotten",
					version: 1,
					payload: { subject: "v1" },
				}),
			],
			events: [stored(1, { payload: visit })],
			scope,
		});

		expect(recording.entries.map((entry) => entry.kind)).toEqual(["event"]);
		expect(recordedEvents(recording)[0]?.payload).toMatchObject({
			patient: { name: { masked: "name", state: "erased" } },
		});
	});

	it("tells beside it what concerns it: its subjects and its streams", () => {
		const when = at(30).toISOString();

		const recording = buildRecording({
			system: "ward",
			sources: [visits],
			events: [stored(1, { payload: visit })],
			scope,
			requests: [
				{ subject: "v1", requestedAt: when },
				{ subject: "v2", requestedAt: when },
			],
			accesses: ["v1", "v2"].map((subject) => ({
				subject,
				at: when,
				actor: "nurse",
				purpose: "care",
				what: "{}",
				kind: "read",
			})),
			privacy: [
				{ kind: "privacy", at: when, op: "key-destroyed", subject: "v2" },
			],
			lifecycle: ["v1", "v2"].map((aggregateId) => ({
				kind: "lifecycle" as const,
				at: when,
				op: "tombstone" as const,
				aggregateType: "Visit",
				aggregateId,
			})),
			consumers: [{ name: "wards", role: "projection", position: 9 }],
		});

		const beside = recording.entries.filter((entry) => entry.kind !== "event");

		expect(
			beside.map((entry) =>
				entry.kind === "privacy"
					? `${entry.op} ${entry.subject}`
					: entry.kind === "lifecycle"
						? `${entry.op} ${entry.aggregateId}`
						: entry.kind,
			),
		).toEqual([
			"erasure-requested v1",
			"access v1",
			"tombstone v1",
			"consumer",
		]);
	});

	it("tells all of it beside the whole log", () => {
		const when = at(30).toISOString();

		const recording = buildRecording({
			system: "ward",
			sources: [visits],
			events: [stored(1, { payload: visit })],
			requests: [{ subject: "v2", requestedAt: when }],
		});

		expect(recording.scope).toBeUndefined();
		expect(recording.entries.map((entry) => entry.kind)).toEqual([
			"event",
			"privacy",
		]);
	});

	it("takes a scope that narrows nothing as none", () => {
		expect(checkedScope(undefined)).toBeUndefined();
		expect(checkedScope({})).toBeUndefined();
		expect(checkedScope({ last: 3 })).toEqual({ last: 3 });
	});

	it("refuses a scope that names no stream, or a count that is none", () => {
		expect(() => checkedScope({ streams: [] })).toThrow(RangeError);
		expect(() => checkedScope({ last: 0 })).toThrow(RangeError);
		expect(() => checkedScope({ last: 1.5 })).toThrow(RangeError);
	});
});

describe("an event of a source nobody described", () => {
	const input = {
		system: "clinic",
		sources: [visits],
		events: [
			stored(1, { payload: visit }),
			stored(2, {
				aggregateType: "Letter",
				aggregateId: "l1",
				eventType: "Sent",
				payload: { to: "Ana Paula", body: "Your results are in." },
			}),
		],
	};

	it("is told, with all of its payload withheld", () => {
		const recording = buildRecording(input);
		const letter = recordedEvents(recording)[1];

		expect(letter).toMatchObject({
			aggregateType: "Letter",
			type: "Sent",
			payload: { masked: "undescribed", state: "clear" },
		});
		expect(JSON.stringify(recording)).not.toContain("Ana Paula");
		expect(() =>
			decodeRecording(JSON.parse(JSON.stringify(recording))),
		).not.toThrow();
	});

	it("is told whole when the recording is clear", () => {
		const letter = recordedEvents(
			buildRecording({ ...input, values: "clear" }),
		)[1];

		expect(letter?.payload).toMatchObject({ to: "Ana Paula" });
	});
});

describe("exportRecording on SQLite", () => {
	/** `skewMs` moves the spans' clock against the one that stamps the events. */
	const run = (clear: boolean, skewMs = 0) => {
		const recorder = makeSpanRecorder();

		const skewed = (at: string) =>
			new Date(Date.parse(at) + skewMs).toISOString();

		return Effect.runPromise(
			Effect.gen(function* () {
				yield* installSqliteSubjectAccess();

				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch({ _tag: "OpenAccount", id: "ana", owner: "Ana" });
				yield* bus.dispatch({ _tag: "OpenAccount", id: "rui", owner: "Rui" });
				yield* bus.dispatch({ _tag: "Deposit", id: "ana", amount: 50n });
				yield* bus.dispatch({
					_tag: "Transfer",
					from: "ana",
					to: "rui",
					amount: 20n,
				});

				yield* Effect.flip(
					bus.dispatch({ _tag: "Withdraw", id: "rui", amount: 900n }),
				);

				const recording = yield* exportRecording({
					system: "bank",
					sources: [accountSource],
					models: { Account: model },
					dispatches: recorder
						.dispatches()
						.map((dispatch) => ({ ...dispatch, at: skewed(dispatch.at) })),
					spans: recorder.spans(),
					...(clear
						? { clear: { actor: "auditor", purpose: "inspection" } }
						: {}),
				});

				return { recording, read: yield* accesses({}) };
			}).pipe(Effect.provide(bank()), Effect.provide(recorder.layer)),
		);
	};

	it("holds the log, masked, with each dispatch and what it stored", async () => {
		const { recording, read } = await run(false);
		const events = recordedEvents(recording);

		expect(events.map((event) => event.type)).toEqual([
			"AccountOpened",
			"AccountOpened",
			"Deposited",
			"Withdrawn",
			"Deposited",
		]);

		expect(events[0]?.payload).toMatchObject({
			owner: { masked: "name", state: "clear" },
		});
		expect(JSON.stringify(recording)).not.toContain('"Ana"');
		expect(events.at(-1)?.phase).toBe("open");

		const dispatches = recording.entries.filter(
			(entry) => entry.kind === "dispatch",
		);

		expect(dispatches.map((entry) => entry.command)).toEqual([
			"OpenAccount",
			"OpenAccount",
			"Deposit",
			"Transfer",
			"Withdraw",
		]);

		// The transfer stored two events on two aggregates, in one dispatch.
		expect(dispatches[3]?.outcome).toEqual({
			status: "accepted",
			events: [4, 5],
		});
		expect(dispatches[4]?.outcome).toMatchObject({
			status: "refused",
			error: "InsufficientFunds",
		});

		expect(recording.entries.some((entry) => entry.kind === "span")).toBe(true);
		expect(read).toEqual([]);
		expect(decodeRecording(JSON.parse(JSON.stringify(recording)))).toEqual(
			recording,
		);
	});

	it("links each dispatch to what it stored whatever the span's clock says", async () => {
		for (const skewMs of [-5, 5]) {
			const { recording } = await run(false, skewMs);

			const outcomes = recording.entries.flatMap((entry) =>
				entry.kind === "dispatch" && entry.outcome.status === "accepted"
					? [entry.outcome.events]
					: [],
			);

			expect(outcomes).toEqual([[1], [2], [3], [4, 5]]);
		}
	});

	it("links each dispatch of one chain to what it stored, not the chain's", async () => {
		const recorder = makeSpanRecorder();

		const recording = await Effect.runPromise(
			Effect.gen(function* () {
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch(
					{ _tag: "OpenAccount", id: "ana", owner: "Ana" },
					{ correlationId: "chain" },
				);
				yield* bus.dispatch(
					{ _tag: "Deposit", id: "ana", amount: 50n },
					{ correlationId: "chain", causationId: "evt-1" },
				);
				yield* bus.dispatch(
					{ _tag: "Deposit", id: "ana", amount: 20n },
					{ correlationId: "chain", causationId: "evt-2" },
				);

				return yield* exportRecording({
					system: "bank",
					sources: [accountSource],
					models: { Account: model },
					dispatches: recorder.dispatches(),
				});
			}).pipe(Effect.provide(bank()), Effect.provide(recorder.layer)),
		);

		const outcomes = recording.entries.flatMap((entry) =>
			entry.kind === "dispatch" ? [entry.outcome] : [],
		);

		expect(outcomes).toEqual([
			{ status: "accepted", events: [1] },
			{ status: "accepted", events: [2] },
			{ status: "accepted", events: [3] },
		]);
	});

	it("derives the decisions the run made, by phase", async () => {
		const { recording } = await run(false);
		const decisions = recordingDecisions(recording);

		expect(decisions).toContainEqual({
			aggregate: "Account",
			command: "OpenAccount",
			outcome: { kind: "events", events: ["AccountOpened"], phase: "open" },
			evidence: "recording",
			count: 2,
		});

		expect(decisions).toContainEqual(
			expect.objectContaining({
				command: "Withdraw",
				outcome: { kind: "refused", error: "InsufficientFunds" },
			}),
		);
	});

	it("folds each aggregate's state in log order, past the tenth event", async () => {
		const recorder = makeSpanRecorder();

		const recording = await Effect.runPromise(
			Effect.gen(function* () {
				const bus = yield* Effect.service(Bus);

				yield* bus.dispatch({ _tag: "OpenAccount", id: "ana", owner: "Ana" });

				for (let n = 0; n < 12; n++) {
					yield* bus.dispatch({ _tag: "Deposit", id: "ana", amount: 1n });
				}

				return yield* exportRecording({
					system: "bank",
					sources: [accountSource],
					models: { Account: { ...model, state: AccountSnapshot } },
				});
			}).pipe(Effect.provide(bank()), Effect.provide(recorder.layer)),
		);

		expect(
			recordedEvents(recording).map((event) =>
				Schema.is(Schema.Struct({ balance: Schema.String }))(event.state)
					? event.state.balance
					: "",
			),
		).toEqual(Array.from({ length: 13 }, (_, n) => String(n)));
	});

	it("leaves a row in the access log for each subject a clear recording holds", async () => {
		const { recording, read } = await run(true);

		expect(recording.values).toBe("clear");
		expect(recordedEvents(recording)[0]?.payload).toMatchObject({
			owner: "Ana",
		});

		expect(
			read.map((row) => [row.subject, row.actor, row.purpose]).toSorted(),
		).toEqual([
			["ana", "auditor", "inspection"],
			["rui", "auditor", "inspection"],
		]);
	});
});

describe.each(sqliteDrivers)(
	"exportRecording of part of a log, on SQLite through %s",
	(_name, _open, connect) => {
		const snapshotted = { ...model, state: AccountSnapshot };

		const balance = (event: RecordedEvent | undefined): string =>
			Schema.is(Schema.Struct({ balance: Schema.String }))(event?.state)
				? event.state.balance
				: "";

		// Six events: ana's at 1, 3 and 4, rui's at 2, 5 and 6.
		const run = (scope: RecordingScope, forget?: string) =>
			Effect.runPromise(
				Effect.gen(function* () {
					const bus = yield* Effect.service(Bus);

					yield* bus.dispatch({ _tag: "OpenAccount", id: "ana", owner: "Ana" });
					yield* bus.dispatch({ _tag: "OpenAccount", id: "rui", owner: "Rui" });
					yield* bus.dispatch({ _tag: "Deposit", id: "ana", amount: 50n });
					yield* bus.dispatch({
						_tag: "Transfer",
						from: "ana",
						to: "rui",
						amount: 20n,
					});
					yield* bus.dispatch({ _tag: "Deposit", id: "rui", amount: 5n });

					if (forget !== undefined) {
						const db = yield* SqliteDatabase;

						db.run(
							`INSERT INTO events (event_id, aggregate_type, aggregate_id, version, event_type,
							 schema_version, payload, metadata, occurred_at)
							 VALUES (?, ?, ?, 1, 'SubjectForgotten', 1, ?, '{}', ?)`,
							"marker",
							"$subject",
							forget,
							JSON.stringify({ subject: forget }),
							new Date().toISOString(),
						);
					}

					return yield* exportRecording({
						system: "bank",
						sources: [accountSource],
						models: { Account: snapshotted },
						scope,
					});
				}).pipe(Effect.provide(bank(connect))),
			);

		const positions = (events: ReadonlyArray<RecordedEvent>) =>
			events.map((event) => event.position);

		it("holds the streams named, and says where the whole log stood", async () => {
			const streams = [{ aggregateType: "Account", aggregateId: "ana" }];
			const recording = await run({ streams });
			const events = recordedEvents(recording);

			expect(positions(events)).toEqual([1, 3, 4]);
			expect(events.map(balance)).toEqual(["0", "50", "30"]);
			expect(recording.scope).toEqual({ streams, tip: 6 });
			expect(JSON.stringify(recording)).not.toContain('"Ana"');
			expect(decodeRecording(JSON.parse(JSON.stringify(recording)))).toEqual(
				recording,
			);
		});

		it("holds every stream of a type that is named without an id", async () => {
			const recording = await run({ streams: [{ aggregateType: "Account" }] });

			expect(positions(recordedEvents(recording))).toEqual([1, 2, 3, 4, 5, 6]);
		});

		it("holds the latest events, each state folded from its stream's start", async () => {
			const recording = await run({ last: 2 });
			const events = recordedEvents(recording);

			expect(positions(events)).toEqual([5, 6]);
			expect(events.map((event) => event.type)).toEqual([
				"Deposited",
				"Deposited",
			]);
			expect(events.map(balance)).toEqual(["20", "25"]);
			expect(events.map((event) => event.phase)).toEqual(["open", "open"]);
			expect(recording.scope).toEqual({ last: 2, tip: 6 });
		});

		it("holds the latest events of the streams named", async () => {
			const recording = await run({
				streams: [{ aggregateType: "Account", aggregateId: "ana" }],
				last: 1,
			});

			const events = recordedEvents(recording);

			expect(positions(events)).toEqual([4]);
			expect(events.map(balance)).toEqual(["30"]);
		});

		it("holds the whole log when asked for more than there is", async () => {
			const recording = await run({ last: 100 });

			expect(positions(recordedEvents(recording))).toEqual([1, 2, 3, 4, 5, 6]);
			expect(recording.scope).toEqual({ last: 100, tip: 6 });
		});

		it("reads a value as erased by a marker out of scope", async () => {
			const recording = await run(
				{ streams: [{ aggregateType: "Account", aggregateId: "ana" }] },
				"ana",
			);

			const events = recordedEvents(recording);

			expect(positions(events)).toEqual([1, 3, 4]);
			expect(events[0]?.payload).toMatchObject({
				owner: { masked: "name", state: "erased" },
			});
			expect(recording.scope?.tip).toBe(7);
		});

		it("fails on a scope that names no stream", async () => {
			const failure = await run({ streams: [] }).then(
				() => undefined,
				(error: unknown) => error,
			);

			expect(failure).toMatchObject({
				_tag: "StorageError",
				message: "Failed to read the store for a recording",
			});
		});
	},
);
