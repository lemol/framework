/**
 * What `hipaa({ keepAtLeast })` turns on, in one line of wiring, on Postgres.
 *
 *   bun examples/pg-hipaa/main.ts
 *   PG_DRIVER=bun bun examples/pg-hipaa/main.ts
 *
 * Shows: a clinic's patients, whose diagnosis is health data. The privacy
 * wiring is `layerPrivacy(hipaa({ keepAtLeast: "6 years" }))`, given the
 * subject keys; beside it the application provides what the preset asks to
 * be there: an access log and a sealer. The erasure does not yet take a
 * source's protection from the preset, so it is still told it where it is
 * installed and made: a second place, until it does. A source that keeps
 * health data apart instead of encrypting it is refused at start, naming
 * the clause. The diagnosis is stored encrypted; a dispatch that names no
 * actor is refused; a load outside `withAccess` is refused, one inside it
 * is recorded, and an emergency read is recorded as one; a request to erase
 * within the six years is deferred, not carried out. Then `describePrivacy`
 * lists what is in force.
 *
 * `hipaa()` with no `keepAtLeast` does not compile: the preset supplies no
 * period, since a medical record's is set by state law. It serves the
 * clauses it names and certifies nothing; the guide's page for `hipaa()`
 * lists what the rules ask that no setting can provide.
 */
import { randomBytes } from "node:crypto";
import {
	type AggregateModel,
	type PolicyViolation,
	decideWorkflow,
	personal,
} from "@lemol/framework/core";
import {
	type PgRepository,
	installPgEventStore,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import {
	installPgLogSealer,
	makePgLogSealer,
} from "@lemol/framework/integrity-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	makePgCommandBusLayer,
} from "@lemol/framework/monolith-pg";
import {
	accesses,
	describePrivacy,
	encrypted,
	hipaa,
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
import {
	Cause,
	Config,
	Context,
	Effect,
	Exit,
	Layer,
	Redacted,
	Result,
	Schema,
} from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { say } from "../bank/domain";
import { layerExampleDatabase } from "../bank/pg";

const Admit = Schema.TaggedStruct("Admit", {
	id: Schema.String,
	diagnosis: Schema.String,
});

const Admitted = Schema.TaggedStruct("Admitted", {
	id: Schema.String,
	diagnosis: personal(Schema.String, { category: "health", erased: "" }),
});

const PatientCommand = Schema.Union([Admit]);
type PatientCommand = Schema.Schema.Type<typeof PatientCommand>;

const PatientEvent = Schema.Union([Admitted]);
type PatientEvent = Schema.Schema.Type<typeof PatientEvent>;

interface Chart {
	readonly admitted: boolean;
	readonly diagnosis: string;
}

// The clinic's own rule: kept ten years after the last visit, never less
// than the six the preset was given. hipaa() supplies no rule of its own.
const retention = {
	keepAtLeast: "6 years",
	after: "10 years",
	from: "last-event",
	then: "forget-subject",
} as const;

// No `protect`: health data is encrypted because the preset says so.
const patientSource = {
	aggregateType: "Patient",
	events: Schema.toCodecJson(PatientEvent),
	schemaVersion: 1,
	subject: "id",
	retention,
} as const;

const initial = (): Chart => ({ admitted: false, diagnosis: "" });

const evolve = (_chart: Chart, event: PatientEvent): Chart => ({
	admitted: true,
	diagnosis: event.diagnosis,
});

type Patients = PgRepository<string, Chart, PatientEvent>;

const Patients = Context.Service<Patients>("examples/hipaa/Patients");

const model: AggregateModel<
	string,
	Chart,
	PatientEvent,
	never,
	PatientCommand,
	Patients
> = {
	commands: PatientCommand,
	events: Schema.toCodecJson(PatientEvent),
	evolve,
	decide: (_chart, command) =>
		Result.succeed([
			{ _tag: "Admitted", id: command.id, diagnosis: command.diagnosis },
		]),
	repositoryService: Patients,
};

const Bus = PgCommandBus<PatientCommand, never>();

const Keys = layerPgSubjectKeys().pipe(
	Layer.provideMerge(
		layerLocalKeyWrap(
			Config.succeed(Redacted.make(randomBytes(32).toString("base64"))),
			"master-1",
		).pipe(Layer.orDie),
	),
);

// The one line: everything built under it takes its settings from hipaa(),
// but the erasure, which is still told the protection.
const Privacy = layerPrivacy(hipaa({ keepAtLeast: "6 years" })).pipe(
	Layer.provideMerge(Keys),
);

const App = makePgCommandBusLayer<PatientCommand, never, Patients>({
	workflows: { Admit: decideWorkflow(model, Admit, (command) => command.id) },
}).pipe(
	Layer.provideMerge(
		Layer.effect(
			Patients,
			makePgRepository({ ...patientSource, initial, evolve }),
		),
	),
	// What the preset asks to be there: a log of who read what.
	Layer.provideMerge(layerPgAccessLog({ instance: "ward-3" })),
	Layer.provideMerge(Privacy),
	Layer.provideMerge(layerPgKeptValues()),
	Layer.provideMerge(layerExampleDatabase("example_pg_hipaa")),
);

const install = Effect.gen(function* () {
	yield* installPgEventStore();
	yield* installPgCommandBus();
	yield* installPgSubjectKeys();
	yield* installPgKeptValues();
	yield* installPgSubjectAccess();
	yield* installPgLogSealer();
	// The erasure is not yet given a source's protection by the preset, so
	// it is told the one the repository took: the first hipaa() allows.
	yield* installPgErasure({
		sources: [{ ...patientSource, protect: encrypted() }],
	});
});

const program = Effect.gen(function* () {
	yield* install;

	const sql = yield* SqlClient;
	const bus = yield* Effect.service(Bus);
	const patients = yield* Effect.service(Patients);

	yield* say("1. A source that keeps health data apart is refused at start");

	const refused = yield* Effect.exit(
		makePgRepository({
			...patientSource,
			aggregateType: "Referral",
			protect: keptApart(),
			initial,
			evolve,
		}),
	);

	const finding = Exit.isFailure(refused)
		? (Cause.squash(refused.cause) as PolicyViolation).findings?.[0]
		: undefined;

	yield* say(
		`    refused: ${finding?.rule} at ${finding?.source}.${finding?.path} (${finding?.clause})`,
	);

	yield* say("2. The log is sealed; a dispatch must name its actor");

	// In a server, `layerPgLogSealer()` runs it in the background.
	yield* makePgLogSealer();

	const anonymous = yield* Effect.exit(
		bus.dispatch({ _tag: "Admit", id: "pat-1", diagnosis: "asthma" }),
	);

	const anonymousRefused =
		Exit.isFailure(anonymous) &&
		(Cause.squash(anonymous.cause) as Error).message.includes(
			"HIPAA 45 CFR 164.312(b)",
		);

	yield* say(
		`    with no actor: refused, naming 164.312(b): ${anonymousRefused}`,
	);

	yield* bus.dispatch(
		{ _tag: "Admit", id: "pat-1", diagnosis: "asthma" },
		{ actor: "nurse-4" },
	);
	yield* say("    nurse-4 admits pat-1");

	const stored = yield* sql<{ readonly payload: string }>`
		SELECT payload::text AS payload FROM events WHERE aggregate_type = 'Patient'
	`;

	const inClear = stored.some((row) => row.payload.includes("asthma"));

	yield* say(`    diagnosis in the events table: ${inClear}`);

	yield* say("3. A read must say who reads, and why; each is recorded");

	const outside = yield* Effect.flip(patients.load("pat-1"));

	yield* say(`    a load outside withAccess: ${outside._tag}`);

	const chart = yield* withAccess(
		{ actor: "dr-7", purpose: "treatment" },
		patients.load("pat-1"),
	);

	yield* withAccess(
		{ actor: "dr-9", purpose: "emergency" },
		patients.load("pat-1"),
	);

	const reads = yield* accesses({ subject: "pat-1" });

	const described = reads.map(
		(record) =>
			`${record.actor} for ${record.purpose}${record.emergency ? " (emergency)" : ""}`,
	);

	yield* say(`    dr-7 reads: ${chart.state.diagnosis}`);
	yield* say(`    recorded: ${described.join(", ")}`);

	yield* say("4. pat-1 asks to be erased within the six years");

	// Told the protection, as at install: the preset does not reach it yet.
	const erasure = yield* makePgErasure({
		sources: [{ ...patientSource, protect: encrypted() }],
	});

	const asked = yield* erasure.forget("pat-1", {
		reason: "patient request",
		actor: "privacy-officer",
	});

	yield* say(`    ${asked.status}`);

	yield* say("5. What is in force, and where each setting came from");

	const settings = yield* describePrivacy();

	for (const entry of settings) {
		const of = entry.category === undefined ? "" : ` (${entry.category})`;
		const at = entry.place === undefined ? "" : ` at ${entry.place}`;
		const serves = entry.clause === undefined ? "" : `, ${entry.clause}`;

		yield* say(
			`    ${entry.setting}${of}: ${JSON.stringify(entry.value)} from ${entry.from}${at}${serves}`,
		);
	}

	return {
		refused: `${finding?.source} ${finding?.clause}`,
		anonymousRefused,
		inClear,
		outside: outside._tag,
		diagnosis: chart.state.diagnosis,
		reads: described.join(", "),
		asked: asked.status,
		sealed: settings.some(
			(entry) => entry.setting === "log" && entry.value === "sealed",
		),
	};
});

const result = await Effect.runPromise(
	Effect.scoped(program).pipe(Effect.provide(App)),
);

if (
	result.refused !== "Referral HIPAA 45 CFR 164.312(a)(2)(iv)" ||
	!result.anonymousRefused ||
	result.inClear ||
	result.outside !== "AccessNotDeclared" ||
	result.diagnosis !== "asthma" ||
	result.reads !== "dr-7 for treatment, dr-9 for emergency (emergency)" ||
	result.asked !== "deferred" ||
	!result.sealed
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(result)}`);
}

await Effect.runPromise(
	say(
		"hipaa(): encrypted, kept apart refused at start, reads and actors required, erasure deferred",
	),
);
