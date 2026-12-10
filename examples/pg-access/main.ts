/**
 * Who read a patient's record, when and why, on Postgres.
 *
 *   bun examples/pg-access/main.ts
 *   PG_DRIVER=bun bun examples/pg-access/main.ts
 *
 * Shows: a patient's chart, its declared fields sealed with
 * `protect: encrypted()`, read by a clinician for treatment, by a billing
 * clerk for payment, and once in an emergency. Each read runs inside
 * `withAccess`, and opening the chart's declared fields writes one record to
 * `subject_access`: two loads in one call write one. The clerk also queries
 * an invoices read model, a read the framework cannot see, and states it with
 * `recordAccess`. The access log requires a reader, so a load outside
 * `withAccess` is refused with `AccessNotDeclared` and hands back nothing.
 * Then the accounting for the patient: every read, and the disclosures an
 * accounting lists once treatment, payment and operations are left out; and
 * the emergency reads, for review.
 */
import { randomBytes } from "node:crypto";
import { checkPolicy, definePolicy, personal } from "@lemol/framework/core";
import {
	installPgEventStore,
	installSchema,
	makePgRepository,
} from "@lemol/framework/eventstore-pg";
import { describeSystem } from "@lemol/framework/inspect";
import {
	type AccessRecord,
	accesses,
	encrypted,
	layerLocalKeyWrap,
	recordAccess,
	withAccess,
} from "@lemol/framework/privacy";
import {
	installPgSubjectAccess,
	installPgSubjectKeys,
	layerPgAccessLog,
	layerPgSubjectKeys,
} from "@lemol/framework/privacy-pg";
import { Config, Effect, Layer, Redacted, Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { say } from "../bank/domain";
import { layerExampleDatabase } from "../bank/pg";
import { expectDescribed } from "../inspect";

const health = (erased: string) =>
	personal(Schema.String, { category: "health", erased });

const Admitted = Schema.TaggedStruct("Admitted", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", erased: "" }),
	diagnosis: health(""),
});

const NoteAdded = Schema.TaggedStruct("NoteAdded", {
	id: Schema.String,
	note: health(""),
});

const PatientEvent = Schema.Union([Admitted, NoteAdded]);
type PatientEvent = Schema.Schema.Type<typeof PatientEvent>;

interface Chart {
	readonly name: string;
	readonly diagnosis: string;
	readonly notes: ReadonlyArray<string>;
}

const patientSource = {
	aggregateType: "Patient",
	events: Schema.toCodecJson(PatientEvent),
	schemaVersion: 1,
	subject: "id",
	protect: encrypted(),
} as const;

const patients = makePgRepository({
	...patientSource,
	initial: (): Chart => ({ name: "", diagnosis: "", notes: [] }),
	evolve: (chart, event: PatientEvent): Chart =>
		event._tag === "Admitted"
			? { ...chart, name: event.name, diagnosis: event.diagnosis }
			: { ...chart, notes: [...chart.notes, event.note] },
});

const metadata = { correlationId: "admission", causationId: "", actor: null };

// The application's own purpose codes. "emergency" is break-glass access:
// always recorded, and listed for review.
const clinician = { actor: "dr-7", purpose: "treatment" };
const clerk = { actor: "clerk-2", purpose: "payment" };
const onCall = { actor: "dr-9", purpose: "emergency" };
const routine = new Set(["treatment", "payment", "operations"]);

const accessOptions = {
	record: { queries: true },
	instance: "ward-3",
	requireAccess: true,
	emergencyPurposes: ["emergency"],
};

const appLayer = layerPgAccessLog(accessOptions).pipe(
	Layer.provideMerge(layerPgSubjectKeys()),
	Layer.provideMerge(
		layerLocalKeyWrap(
			Config.succeed(Redacted.make(randomBytes(32).toString("base64"))),
			"master-1",
		).pipe(Layer.orDie),
	),
);

const describeRead = (record: AccessRecord): string => {
	const what =
		"aggregate" in record.what
			? `the chart (${record.what.aggregate.join(" ")})`
			: "readModel" in record.what
				? `the ${record.what.readModel} read model`
				: `the export of ${record.what.export}`;

	const why = record.emergency
		? `${record.purpose}, break-glass`
		: record.purpose;

	return `${record.actor} read ${what} for ${why}, on ${record.instance}`;
};

const checkExamplePolicy = (() => {
	const policy = definePolicy({
		categories: {
			name: { protection: "encrypted" },
			health: { protection: "encrypted", reads: "recorded" },
		},
	});

	return checkPolicy(policy, {
		sources: [patientSource],
		access: accessOptions,
	});
})();

const program = Effect.gen(function* () {
	yield* installPgEventStore();
	yield* installPgSubjectKeys();
	yield* installPgSubjectAccess();
	yield* installSchema([
		"CREATE TABLE invoices (patient_id TEXT NOT NULL, amount INTEGER NOT NULL)",
		"INSERT INTO invoices VALUES ('pat-1', 120), ('pat-1', 80)",
	]);

	const sql = yield* SqlClient;
	const repository = yield* patients;
	const lastYear = new Date(Date.now() - 365 * 24 * 60 * 60 * 1000);

	yield* repository.save(
		"pat-1",
		0,
		[
			{
				_tag: "Admitted",
				id: "pat-1",
				name: "Ada Lovelace",
				diagnosis: "asthma",
			},
			{ _tag: "NoteAdded", id: "pat-1", note: "inhaler prescribed" },
		],
		metadata,
	);

	// Nobody said who is reading: refused, and nothing handed back.
	const refused = yield* Effect.flip(repository.load("pat-1"));

	yield* say(`a load outside withAccess is refused: ${refused._tag}`);

	// Two loads in one call: one record.
	const chart = yield* withAccess(
		clinician,
		Effect.andThen(repository.load("pat-1"), repository.load("pat-1")),
	);

	yield* say(
		`dr-7 reads the chart: ${chart.state.diagnosis}, ${chart.state.notes.join("; ")}`,
	);

	// The clerk reads the chart, and the invoices read model, which the
	// framework cannot see: the application states that read itself.
	const billed = yield* withAccess(
		clerk,
		Effect.gen(function* () {
			yield* repository.load("pat-1");

			const rows = yield* sql<{ readonly amount: number }>`
				SELECT amount FROM invoices WHERE patient_id = ${"pat-1"}
			`;

			yield* recordAccess("pat-1", { what: { readModel: "invoices" } });

			return rows.reduce((sum, row) => sum + Number(row.amount), 0);
		}),
	);

	yield* say(`clerk-2 bills ${billed}`);

	yield* withAccess(onCall, repository.load("pat-1"));
	yield* say("dr-9 opens the chart in an emergency");

	const accounting = yield* accesses({ subject: "pat-1", from: lastYear });

	yield* say(`accounting for pat-1: ${accounting.length} reads`);

	for (const record of accounting) yield* say(`  ${describeRead(record)}`);

	const disclosures = accounting.filter(
		(record) => record.purpose === null || !routine.has(record.purpose),
	);

	yield* say(
		`outside treatment, payment and operations: ${disclosures.map(describeRead).join("; ")}`,
	);

	const emergencies = yield* accesses({ emergency: true });

	yield* say(
		`emergency reads to review: ${emergencies.map((record) => record.actor).join(", ")}`,
	);

	return {
		refused: refused._tag,
		diagnosis: chart.state.diagnosis,
		billed,
		reads: accounting.map(
			(record) =>
				`${record.actor}:${record.purpose}:${"readModel" in record.what ? record.what.readModel : "chart"}`,
		),
		disclosures: disclosures.map((record) => record.actor),
		emergencies: emergencies.map((record) => record.actor),
	};
});

Effect.runSync(checkExamplePolicy);

const result = await Effect.runPromise(
	program.pipe(
		Effect.provide(appLayer),
		Effect.provide(layerExampleDatabase("example_pg_access")),
	),
);

if (
	result.refused !== "AccessNotDeclared" ||
	result.diagnosis !== "asthma" ||
	result.billed !== 200 ||
	result.reads.join(",") !==
		"dr-7:treatment:chart,clerk-2:payment:chart,clerk-2:payment:invoices,dr-9:emergency:chart" ||
	result.disclosures.join(",") !== "dr-9" ||
	result.emergencies.join(",") !== "dr-9"
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(result)}`);
}

// What it declares, described, and checked like the rest of its outcome.
expectDescribed(
	describeSystem({ name: "patients", sources: [patientSource] }),
	{
		aggregates: ["Patient"],
		personal: 3,
	},
);
