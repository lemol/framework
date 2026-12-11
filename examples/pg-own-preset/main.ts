/**
 * A regime the framework has never heard of, written as a preset in the
 * application and combined with `gdpr()`, on Postgres.
 *
 *   bun examples/pg-own-preset/main.ts
 *   PG_DRIVER=bun bun examples/pg-own-preset/main.ts
 *
 * Shows: `provincialHealth`, written here with `definePreset`, the function
 * `gdpr`, `hipaa` and `pciDss` are written with: its own name, its own
 * categories (`health`, and `health-card-number`, which it keeps apart), its
 * own clauses, and a rule of its own that the framework has no setting for —
 * health data stays in the chart. `combine` with `gdpr()` refuses to choose
 * where the two disagree on erasure, until the application decides for
 * `health`. The privacy wiring is `layerPrivacy` of what it combined (the
 * erasure does not yet take a source's protection from the preset, so it is
 * still told it, and the retention, where it is made: a second place, until
 * it does): the chart's diagnosis is stored encrypted, the health card number is kept
 * out of the log, a billing source that holds a diagnosis is refused at
 * start by the preset's own rule, a request to erase is deferred as decided,
 * and `describePrivacy` lists each setting under the preset it came from.
 *
 * What a preset written outside the package cannot do: it combines settings
 * the framework's parts already read, and checks what it likes at start. A
 * behaviour no part has is a change to the framework, not a preset.
 */
import { randomBytes } from "node:crypto";
import {
	type PolicyCheck,
	type PolicyViolation,
	PresetConflict,
	type RetentionDuration,
	combine,
	definePreset,
	personal,
} from "@lemol/framework/core";
import {
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	accesses,
	describePrivacy,
	encrypted,
	gdpr,
	keptApart,
	layerLocalKeyWrap,
	layerPrivacy,
	withAccess,
} from "@lemol/framework/privacy";
import {
	installPgErasure,
	installPgKeptValues,
	installPgSubjectAccess,
	installPgSubjectKeys,
	layerPgAccessLog,
	layerPgKeptValues,
	layerPgSubjectKeys,
	makePgErasure,
} from "@lemol/framework/privacy-pg";
import { Cause, Config, Effect, Exit, Layer, Redacted, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { say } from "../bank/domain";
import { layerExampleDatabase } from "../bank/pg";

// The regime's own rule, which no setting of the framework's expresses:
// health data is held in the chart, and nowhere else. A rule is given every
// declared field of the wiring and answers with what it finds.
const healthStaysInTheChart: PolicyCheck = ({ fields }) =>
	fields
		.filter((field) => field.category === "health" && field.source !== "Chart")
		.map((field) => ({
			rule: "health-in-the-chart",
			source: field.source,
			schema: field.schema,
			event: field.event,
			path: field.path,
			category: field.category,
			clause: "s. 9(2)",
			message: `${field.source}.${field.event} "${field.path}" holds health data outside the chart: s. 9(2)`,
		}));

/** Written in the application; the framework knows nothing of it. */
const provincialHealth = (options: {
	readonly keepAtLeast: RetentionDuration;
}) =>
	definePreset({
		name: "provincial-health",
		categories: {
			health: {
				protection: "encrypted",
				reads: "recorded",
				retention: { minimum: { value: options.keepAtLeast, from: "option" } },
				erasure: { value: "deferred", clause: "s. 40" },
				clause: "s. 12(1)",
			},
			"health-card-number": { protection: "kept-apart", clause: "s. 34" },
		},
		failureText: { value: "safe", clause: "s. 7" },
		rules: [healthStaysInTheChart],
	});

// A category of the regime's own, which the framework does not list.
const healthCard = personal(Schema.String, {
	category: { name: "health-card-number", special: false },
	erased: "",
});

const diagnosis = personal(Schema.String, { category: "health", erased: "" });

const Registered = Schema.TaggedStruct("Registered", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", erased: "" }),
});

// A source takes one protection: the card number, which the regime keeps
// apart, is in a source of its own, beside the chart it encrypts.
const CardIssued = Schema.TaggedStruct("CardIssued", {
	id: Schema.String,
	card: healthCard,
});

type CardIssued = Schema.Schema.Type<typeof CardIssued>;

const Diagnosed = Schema.TaggedStruct("Diagnosed", {
	id: Schema.String,
	diagnosis,
});

const ChartEvent = Schema.Union([Registered, Diagnosed]);
type ChartEvent = Schema.Schema.Type<typeof ChartEvent>;

// A billing line that copied the diagnosis: what the regime's rule forbids.
const Billed = Schema.TaggedStruct("Billed", {
	id: Schema.String,
	amount: Schema.Number,
	diagnosis,
});

const retention = {
	keepAtLeast: "10 years",
	after: "12 years",
	from: "last-event",
	then: "forget-subject",
} as const;

// No `protect`: the chart takes encrypted(), the one the presets apply.
const chartSource = {
	aggregateType: "Chart",
	events: Schema.toCodecJson(ChartEvent),
	schemaVersion: 1,
	subject: "id",
} as const;

// The card source says it keeps its values apart: the one form the regime
// allows it, which a preset accepts but never applies by itself. It is the
// source's own setting, listed by its place.
const cardSource = {
	aggregateType: "HealthCard",
	events: Schema.toCodecJson(CardIssued),
	schemaVersion: 1,
	subject: "id",
	protect: keptApart(),
} as const;

interface Chart {
	readonly name: string;
	readonly diagnosis: string;
}

const charts = makePgRepository({
	...chartSource,
	initial: (): Chart => ({ name: "", diagnosis: "" }),
	evolve: (chart: Chart, event: ChartEvent): Chart =>
		event._tag === "Registered"
			? { ...chart, name: event.name }
			: { ...chart, diagnosis: event.diagnosis },
});

const cards = makePgRepository({
	...cardSource,
	initial: () => "",
	evolve: (_card: string, event: CardIssued) => event.card,
});

const Keys = layerPgSubjectKeys().pipe(
	Layer.provideMerge(
		layerLocalKeyWrap(
			Config.succeed(Redacted.make(randomBytes(32).toString("base64"))),
			"master-1",
		).pipe(Layer.orDie),
	),
);

const metadata = { correlationId: "visit", causationId: "", actor: null };

// Not wired yet: the two disagree, and combine does not pick.
const conflict = (() => {
	try {
		combine(gdpr({ retention }), provincialHealth({ keepAtLeast: "10 years" }));

		return undefined;
	} catch (error) {
		if (error instanceof PresetConflict) return error;

		throw error;
	}
})();

// The application decides: health is deferred while it must be kept.
const preset = combine(
	gdpr({ retention }),
	provincialHealth({ keepAtLeast: "10 years" }),
	{ decide: { erasure: { health: "deferred" } } },
);

// The one line: everything built under it takes its settings from both,
// but the erasure, which is still told the protection.
const Privacy = layerPrivacy(preset).pipe(Layer.provideMerge(Keys));

const App = layerPgAccessLog({ instance: "clinic-1" }).pipe(
	Layer.provideMerge(Privacy),
	Layer.provideMerge(layerPgKeptValues()),
	Layer.provideMerge(layerExampleDatabase("example_pg_own_preset")),
);

const program = Effect.gen(function* () {
	yield* installPgEventStore();
	yield* installPgSubjectKeys();
	yield* installPgKeptValues();
	yield* installPgSubjectAccess();
	// The erasure is not yet given a source's protection by the preset, so
	// it is told the one the chart took.
	yield* installPgErasure({
		sources: [{ ...chartSource, protect: encrypted(), retention }],
	});

	const sql = yield* SqlClient;

	yield* say("1. gdpr() and provincial-health disagree on erasure");
	yield* say(
		`    combine refuses: ${conflict?.setting} for ${conflict?.category}`,
	);
	yield* say("    decided: health is deferred; combined, and wired");

	yield* say("2. A billing source that copies a diagnosis is refused at start");

	const refused = yield* Effect.exit(
		makePgRepository({
			aggregateType: "Billing",
			events: Schema.toCodecJson(Billed),
			schemaVersion: 1,
			subject: "id",
			initial: () => 0,
			evolve: (total: number) => total,
		}),
	);

	const finding = Exit.isFailure(refused)
		? (Cause.squash(refused.cause) as PolicyViolation).findings?.[0]
		: undefined;

	yield* say(
		`    refused: ${finding?.rule} at ${finding?.source}.${finding?.path} (${finding?.clause})`,
	);

	yield* say("3. A chart and a health card; each as its preset says");

	const repository = yield* charts;
	const cardRepository = yield* cards;

	yield* repository.save(
		"pat-1",
		0,
		[
			{ _tag: "Registered", id: "pat-1", name: "Ada Lovelace" },
			{ _tag: "Diagnosed", id: "pat-1", diagnosis: "asthma" },
		],
		metadata,
	);
	yield* cardRepository.save(
		"pat-1",
		0,
		[{ _tag: "CardIssued", id: "pat-1", card: "HC-1234-567" }],
		metadata,
	);

	const payloads = (aggregateType: string) =>
		Effect.map(
			sql<{ readonly payload: string }>`
				SELECT payload::text AS payload FROM events
				WHERE aggregate_type = ${aggregateType}
			`,
			(rows) => rows.map((row) => row.payload).join("\n"),
		);

	const chartLog = yield* payloads("Chart");
	const cardLog = yield* payloads("HealthCard");
	const log = `${chartLog}\n${cardLog}`;

	const kept = yield* sql<{ readonly count: string }>`
		SELECT count(*)::text AS count FROM personal_values
	`;

	// Health reads are recorded: the load says who reads, and why.
	const loaded = yield* withAccess(
		{ actor: "dr-7", purpose: "treatment" },
		repository.load("pat-1"),
	);

	const reads = yield* accesses({ subject: "pat-1" });
	const card = yield* cardRepository.load("pat-1");
	const inClear = /asthma|HC-1234-567|Lovelace/.test(log);

	yield* say(`    anything in the clear in the events table: ${inClear}`);
	yield* say(
		`    chart sealed: ${chartLog.includes("pd1.")}; card kept apart: ${cardLog.includes("pv1.KEPT.")}`,
	);
	yield* say(
		`    loads whole: ${loaded.state.name}, ${loaded.state.diagnosis}, ${card.state}`,
	);
	yield* say(
		`    reads recorded: ${reads.map((record) => `${record.actor} for ${record.purpose}`).join(", ")}`,
	);

	yield* say("4. pat-1 asks to be erased: deferred, as decided");

	// Told the protection, as at install: the preset does not reach it yet.
	const erasure = yield* makePgErasure({
		sources: [{ ...chartSource, protect: encrypted(), retention }],
	});

	const asked = yield* erasure.forget("pat-1", {
		reason: "patient request",
		actor: "privacy-officer",
	});

	yield* say(`    ${asked.status}`);

	yield* say("5. What is in force, each setting under its preset's name");

	const settings = yield* describePrivacy();

	for (const entry of settings) {
		const of = entry.category === undefined ? "" : ` (${entry.category})`;
		const at = entry.place === undefined ? "" : ` at ${entry.place}`;
		const serves = entry.clause === undefined ? "" : `, ${entry.clause}`;

		yield* say(
			`    ${entry.setting}${of}: ${JSON.stringify(entry.value)} from ${entry.preset}, ${entry.from}${at}${serves}`,
		);
	}

	return {
		conflict: `${conflict?.setting} ${conflict?.category}`,
		refused: `${finding?.rule} ${finding?.source} ${finding?.clause}`,
		inClear,
		sealed: chartLog.includes("pd1."),
		keptApart: cardLog.includes("pv1.KEPT.") && Number(kept[0]?.count) > 0,
		loaded: `${card.state} ${loaded.state.diagnosis}`,
		reads: reads.map((record) => record.actor).join(","),
		asked: asked.status,
		ownName: settings.some(
			(entry) =>
				entry.preset === "provincial-health" &&
				entry.category === "health-card-number",
		),
		decided: settings.some(
			(entry) =>
				entry.setting === "erasure" &&
				entry.category === "health" &&
				entry.from === "decision",
		),
	};
});

const result = await Effect.runPromise(
	Effect.scoped(program).pipe(Effect.provide(App)),
);

if (
	result.conflict !== "erasure health" ||
	result.refused !== "health-in-the-chart Billing s. 9(2)" ||
	result.inClear ||
	!result.sealed ||
	!result.keptApart ||
	result.loaded !== "HC-1234-567 asthma" ||
	result.reads !== "dr-7" ||
	result.asked !== "deferred" ||
	!result.ownName ||
	!result.decided
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(result)}`);
}

await Effect.runPromise(
	say(
		"provincial-health: written here, combined with gdpr(), its own rule refusing at start",
	),
);
