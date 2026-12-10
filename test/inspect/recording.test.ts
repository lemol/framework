import { describe, expect, it } from "bun:test";
import { CommandBus, personal } from "@lemol/framework/core";
import {
	type SQLiteRepository,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { layerSqlite } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import {
	type RecordableEvent,
	buildRecording,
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

const bank = () => {
	const Database = layerSqlite({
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
	const run = (clear: boolean) => {
		const recorder = makeSpanRecorder();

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
					dispatches: recorder.dispatches(),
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
