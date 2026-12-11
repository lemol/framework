import { Schema } from "effect";

/**
 * The version of both halves of the contract: what a system declares
 * (`SystemDescription`) and what a run of it left behind (`Recording`). A
 * viewer refuses a value of another version instead of guessing at it.
 */
export const CONTRACT_VERSION = 1 as const;

const Scalar = Schema.Union([
	Schema.String,
	Schema.Number,
	Schema.Boolean,
	Schema.Null,
]);

/** Where an edge of the model came from: the definitions, or what ran. */
export const Provenance = Schema.Literals(["declared", "observed"]);
export type Provenance = typeof Provenance.Type;

// DESCRIPTION

/** A declared personal field, as `personalFields` answers it. */
export const FieldPersonal = Schema.Struct({
	category: Schema.String,
	/** A GDPR Art. 9 special category. */
	special: Schema.Boolean,
	/** The field that names whose it is, or `"aggregate"`. */
	subject: Schema.String,
});
export type FieldPersonal = typeof FieldPersonal.Type;

/** One leaf of a command's, an event's or a snapshot's schema. */
export const FieldDescription = Schema.Struct({
	/** Dotted, with `[]` for the elements of an array: `lines[].sku`. */
	path: Schema.String,
	/** The type as TypeScript would write it: `string`, `bigint`, `"a" | "b"`. */
	type: Schema.String,
	optional: Schema.Boolean,
	/** Present when the field is declared `personal(...)`. */
	personal: Schema.optionalKey(FieldPersonal),
	/** True when the field is declared `notPersonal(...)`. */
	notPersonal: Schema.optionalKey(Schema.Boolean),
});
export type FieldDescription = typeof FieldDescription.Type;

/** A retention rule as it is declared: `"6 years"` from an anchor, then an end. */
export const RetentionDescription = Schema.Struct({
	/** The categories the rule governs; `"*"` for the whole source. */
	category: Schema.String,
	keep: Schema.String,
	/** `"event"`, `"last-event"`, or the closing event's tag. */
	from: Schema.String,
	then: Schema.String,
	keepAtLeast: Schema.optionalKey(Schema.String),
});
export type RetentionDescription = typeof RetentionDescription.Type;

export const EventDescription = Schema.Struct({
	type: Schema.String,
	fields: Schema.Array(FieldDescription),
	/** The schema versions an upcaster upgrades this event from. */
	upcastsFrom: Schema.Array(Schema.Number),
});
export type EventDescription = typeof EventDescription.Type;

export const AggregateDescription = Schema.Struct({
	type: Schema.String,
	schemaVersion: Schema.Number,
	/** `none`, `encrypted`, `kept-apart`, a name of the application's, or `unnamed`. */
	protection: Schema.String,
	/** The field that names the subject, `"aggregate"`, or absent. */
	subject: Schema.optionalKey(Schema.String),
	snapshots: Schema.Boolean,
	events: Schema.Array(EventDescription),
	retention: Schema.Array(RetentionDescription),
	/** The phases a model's `phase` function is known to answer, in order seen. */
	phases: Schema.Array(Schema.String),
	/** Whether the description was given the model's `decide` and `evolve`. */
	hasModel: Schema.Boolean,
});
export type AggregateDescription = typeof AggregateDescription.Type;

export const CommandDescription = Schema.Struct({
	type: Schema.String,
	fields: Schema.Array(FieldDescription),
	/** How the bus runs it: over one aggregate, or over a query of tagged events. */
	workflow: Schema.Literals(["aggregate", "decision"]),
	/** The aggregate type it decides over, when the description can tell. */
	aggregate: Schema.optionalKey(Schema.String),
	/** Whether it may append a restricted subject's declared data. */
	allowedWhenRestricted: Schema.Boolean,
});
export type CommandDescription = typeof CommandDescription.Type;

export const Reads = Schema.Struct({
	aggregate: Schema.String,
	events: Schema.Array(Schema.String),
});
export type Reads = typeof Reads.Type;

/** What a read model does at a privacy marker, as far as its definition says. */
export const HookState = Schema.Literals([
	"function",
	"nothing to do",
	"missing",
]);
export type HookState = typeof HookState.Type;

export const ProjectionDescription = Schema.Struct({
	name: Schema.String,
	version: Schema.Number,
	/** In the command's transaction, behind a checkpoint, or in partitions. */
	runs: Schema.Literals(["inline", "checkpoint", "partitioned", "unknown"]),
	reads: Schema.Array(Reads),
	hooks: Schema.Struct({
		forget: HookState,
		restrict: Schema.Boolean,
		liftRestriction: Schema.Boolean,
		correct: Schema.Boolean,
		export: Schema.Boolean,
		reset: Schema.Boolean,
	}),
});
export type ProjectionDescription = typeof ProjectionDescription.Type;

export const ProcessDescription = Schema.Struct({
	name: Schema.String,
	reads: Schema.Array(Reads),
	/** The commands it says it issues; observed ones come with a recording. */
	issues: Schema.Array(Schema.String),
});
export type ProcessDescription = typeof ProcessDescription.Type;

/** One row of the record of processing: `describePersonalData`'s answer. */
export const PersonalDataDescription = Schema.Struct({
	/** Whether the field is an event's or the snapshot's. */
	schema: Schema.Literals(["events", "snapshot"]),
	source: Schema.String,
	event: Schema.String,
	path: Schema.String,
	category: Schema.String,
	special: Schema.Boolean,
	subject: Schema.String,
	protection: Schema.String,
	retention: Schema.optionalKey(RetentionDescription),
});
export type PersonalDataDescription = typeof PersonalDataDescription.Type;

/** Something the description can tell is missing. */
export const Finding = Schema.Struct({
	rule: Schema.String,
	/** `policy` when a policy's check found it, `description` when this module did. */
	origin: Schema.Literals(["policy", "description"]),
	source: Schema.String,
	event: Schema.String,
	path: Schema.String,
	category: Schema.optionalKey(Schema.String),
	message: Schema.String,
});
export type Finding = typeof Finding.Type;

/** One state of a lifecycle the framework owns. */
export const LifecycleState = Schema.Struct({
	id: Schema.String,
	label: Schema.String,
	note: Schema.String,
	initial: Schema.optionalKey(Schema.Boolean),
	terminal: Schema.optionalKey(Schema.Boolean),
});
export type LifecycleState = typeof LifecycleState.Type;

/** One operation of the framework, as a transition of a lifecycle. */
export const LifecycleTransition = Schema.Struct({
	from: Schema.String,
	to: Schema.String,
	/** The function an application calls: `forget`, `placeHold`, `tombstone`. */
	operation: Schema.String,
	note: Schema.String,
	/** The marker the operation appends to the log, when it appends one. */
	marker: Schema.optionalKey(Schema.String),
});
export type LifecycleTransition = typeof LifecycleTransition.Type;

export const Lifecycle = Schema.Struct({
	id: Schema.String,
	title: Schema.String,
	summary: Schema.String,
	states: Schema.Array(LifecycleState),
	transitions: Schema.Array(LifecycleTransition),
});
export type Lifecycle = typeof Lifecycle.Type;

/**
 * One observed decision: a history, a command, and what `decide` answered.
 * A spec states one; a recording holds one per dispatch that stored events.
 */
export const Decision = Schema.Struct({
	aggregate: Schema.String,
	command: Schema.String,
	/** The phase the command met, when the model states phases. */
	phase: Schema.optionalKey(Schema.String),
	/** The last event before the command, or absent on an empty history. */
	after: Schema.optionalKey(Schema.String),
	outcome: Schema.Union([
		Schema.Struct({
			kind: Schema.Literal("events"),
			events: Schema.Array(Schema.String),
			/** The phase the events left the aggregate in. */
			phase: Schema.optionalKey(Schema.String),
		}),
		Schema.Struct({
			kind: Schema.Literal("refused"),
			error: Schema.String,
		}),
	]),
	evidence: Schema.Literals(["spec", "recording", "explored"]),
	/** How many times it was seen. */
	count: Schema.Number,
});
export type Decision = typeof Decision.Type;

/**
 * What a system declares: read from its definitions, with no store and no
 * run. Plain JSON, so it can be written to a file and read by another tool.
 */
export const SystemDescription = Schema.Struct({
	version: Schema.Literal(CONTRACT_VERSION),
	name: Schema.String,
	aggregates: Schema.Array(AggregateDescription),
	commands: Schema.Array(CommandDescription),
	projections: Schema.Array(ProjectionDescription),
	processes: Schema.Array(ProcessDescription),
	personalData: Schema.Array(PersonalDataDescription),
	findings: Schema.Array(Finding),
	lifecycles: Schema.Array(Lifecycle),
	/** Decisions known without a run: the ones specs stated. */
	decisions: Schema.Array(Decision),
});
export type SystemDescription = typeof SystemDescription.Type;

// RECORDING

/** A value that stood at a declared personal path, replaced on its way out. */
export const Masked = Schema.Struct({
	/** The category the field is declared with. */
	masked: Schema.String,
	/** How the value stands in the store. */
	state: Schema.Literals(["clear", "sealed", "kept-apart", "erased"]),
});
export type Masked = typeof Masked.Type;

/** How a recording treats values at declared personal paths. */
export const RecordedValues = Schema.Literals(["masked", "clear"]);
export type RecordedValues = typeof RecordedValues.Type;

export const RecordedEvent = Schema.Struct({
	kind: Schema.Literal("event"),
	position: Schema.Number,
	id: Schema.String,
	aggregateType: Schema.String,
	aggregateId: Schema.String,
	version: Schema.Number,
	type: Schema.String,
	schemaVersion: Schema.Number,
	at: Schema.String,
	payload: Schema.Json,
	correlationId: Schema.String,
	causationId: Schema.NullOr(Schema.String),
	actor: Schema.NullOr(Schema.String),
	context: Schema.Record(Schema.String, Scalar),
	/** The labels of the fields that read as erased. */
	erased: Schema.optionalKey(Schema.Array(Schema.String)),
	/** The whole payload reads as forgotten: its subject's key is gone. */
	forgotten: Schema.optionalKey(Schema.Boolean),
	archived: Schema.optionalKey(Schema.Boolean),
	/** The subjects whose declared data the event holds. */
	subjects: Schema.optionalKey(Schema.Array(Schema.String)),
	/** The aggregate's state after this event, when a model folded it. */
	state: Schema.optionalKey(Schema.Json),
	phase: Schema.optionalKey(Schema.String),
});
export type RecordedEvent = typeof RecordedEvent.Type;

export const RecordedDispatch = Schema.Struct({
	kind: Schema.Literal("dispatch"),
	id: Schema.String,
	at: Schema.String,
	command: Schema.String,
	payload: Schema.optionalKey(Schema.Json),
	correlationId: Schema.optionalKey(Schema.String),
	actor: Schema.optionalKey(Schema.NullOr(Schema.String)),
	durationMs: Schema.optionalKey(Schema.Number),
	outcome: Schema.Union([
		Schema.Struct({
			status: Schema.Literal("accepted"),
			/** The positions of the events it stored, cascades included. */
			events: Schema.Array(Schema.Number),
		}),
		Schema.Struct({
			status: Schema.Literal("refused"),
			error: Schema.String,
			message: Schema.optionalKey(Schema.String),
		}),
	]),
});
export type RecordedDispatch = typeof RecordedDispatch.Type;

export const RecordedConsumer = Schema.Struct({
	kind: Schema.Literal("consumer"),
	at: Schema.String,
	name: Schema.String,
	role: Schema.Literals(["projection", "process", "subscription", "sealer"]),
	/** The position in the log it has handled through. */
	position: Schema.Number,
	/** The position it stood at before this step, when a step was observed. */
	from: Schema.optionalKey(Schema.Number),
	outcome: Schema.optionalKey(Schema.String),
	parked: Schema.optionalKey(Schema.Array(Schema.String)),
	deadLetters: Schema.optionalKey(Schema.Number),
});
export type RecordedConsumer = typeof RecordedConsumer.Type;

export const RecordedMessage = Schema.Struct({
	kind: Schema.Literal("message"),
	at: Schema.String,
	queue: Schema.String,
	id: Schema.String,
	state: Schema.Literals([
		"waiting",
		"scheduled",
		"delivering",
		"done",
		"cancelled",
		"dead",
	]),
	attempts: Schema.optionalKey(Schema.Number),
	/** When a scheduled message is due, as ISO. */
	dueAt: Schema.optionalKey(Schema.String),
	label: Schema.optionalKey(Schema.String),
});
export type RecordedMessage = typeof RecordedMessage.Type;

export const PrivacyOperation = Schema.Literals([
	"erasure-requested",
	"forget",
	"forget-deferred",
	"restrict",
	"lift-restriction",
	"place-hold",
	"release-hold",
	"correct",
	"access",
	"retention-due",
	"key-destroyed",
]);
export type PrivacyOperation = typeof PrivacyOperation.Type;

export const RecordedPrivacy = Schema.Struct({
	kind: Schema.Literal("privacy"),
	at: Schema.String,
	op: PrivacyOperation,
	subject: Schema.String,
	actor: Schema.optionalKey(Schema.String),
	reason: Schema.optionalKey(Schema.String),
	/** The marker's position in the log, when the operation appended one. */
	position: Schema.optionalKey(Schema.Number),
	/** For a hold on one aggregate: `Type/id`. */
	aggregate: Schema.optionalKey(Schema.String),
	/** For a deferral or a retention rule: when it comes due, as ISO. */
	until: Schema.optionalKey(Schema.String),
	/** For an access: what was read, and why. */
	detail: Schema.optionalKey(Schema.Record(Schema.String, Scalar)),
});
export type RecordedPrivacy = typeof RecordedPrivacy.Type;

export const RecordedLifecycle = Schema.Struct({
	kind: Schema.Literal("lifecycle"),
	at: Schema.String,
	op: Schema.Literals(["archive", "tombstone", "rewrite", "redact"]),
	aggregateType: Schema.String,
	aggregateId: Schema.String,
	/** For a rewrite: the position of the event rewritten. */
	position: Schema.optionalKey(Schema.Number),
	reason: Schema.optionalKey(Schema.String),
});
export type RecordedLifecycle = typeof RecordedLifecycle.Type;

export const RecordedIntegrity = Schema.Struct({
	kind: Schema.Literal("integrity"),
	at: Schema.String,
	op: Schema.Literals(["seal", "verify"]),
	/** For a seal: the last position it covers. For a verification: the tip. */
	through: Schema.Number,
	/** For a seal: the first position it covers. */
	from: Schema.optionalKey(Schema.Number),
	signed: Schema.optionalKey(Schema.Boolean),
	/** For a verification: `sound`, or what broke. */
	result: Schema.optionalKey(Schema.String),
	/** For a broken verification: the positions it names. */
	breaks: Schema.optionalKey(
		Schema.Array(
			Schema.Struct({
				position: Schema.Number,
				what: Schema.String,
			}),
		),
	),
});
export type RecordedIntegrity = typeof RecordedIntegrity.Type;

export const RecordedSpan = Schema.Struct({
	kind: Schema.Literal("span"),
	id: Schema.String,
	parent: Schema.optionalKey(Schema.String),
	trace: Schema.String,
	name: Schema.String,
	at: Schema.String,
	/** Milliseconds from the recording's first span. */
	start: Schema.Number,
	durationMs: Schema.Number,
	status: Schema.Literals(["ok", "error"]),
	attributes: Schema.Record(Schema.String, Scalar),
});
export type RecordedSpan = typeof RecordedSpan.Type;

export const RecordingEntry = Schema.Union([
	RecordedEvent,
	RecordedDispatch,
	RecordedConsumer,
	RecordedMessage,
	RecordedPrivacy,
	RecordedLifecycle,
	RecordedIntegrity,
	RecordedSpan,
]);
export type RecordingEntry = typeof RecordingEntry.Type;

/** Every stream of an aggregate type, or the one stream `aggregateId` names. */
export const RecordedStream = Schema.Struct({
	aggregateType: Schema.String,
	aggregateId: Schema.optionalKey(Schema.String),
});
export type RecordedStream = typeof RecordedStream.Type;

/** The part of a log a recording holds, when it does not hold all of it. */
export const RecordedScope = Schema.Struct({
	/** The streams it was narrowed to. */
	streams: Schema.optionalKey(Schema.Array(RecordedStream)),
	/** The most events it was asked for: the latest ones. */
	last: Schema.optionalKey(Schema.Number),
	/** The last position of the whole log, when the recording was read. */
	tip: Schema.Number,
});
export type RecordedScope = typeof RecordedScope.Type;

/**
 * What a run left behind, as one journal in the order it happened. Values at
 * declared personal paths are masked unless `values` says `clear`. With a
 * `scope` it is part of the log, and the scope says which.
 */
export const Recording = Schema.Struct({
	version: Schema.Literal(CONTRACT_VERSION),
	system: Schema.String,
	title: Schema.optionalKey(Schema.String),
	recordedAt: Schema.String,
	values: RecordedValues,
	scope: Schema.optionalKey(RecordedScope),
	entries: Schema.Array(RecordingEntry),
});
export type Recording = typeof Recording.Type;

/** A description and the recordings shown with it: what a report is made of. */
export const Bundle = Schema.Struct({
	description: SystemDescription,
	recordings: Schema.Array(Recording),
});
export type Bundle = typeof Bundle.Type;

export const decodeDescription = Schema.decodeUnknownSync(SystemDescription);

export const decodeRecording = Schema.decodeUnknownSync(Recording);

export const decodeBundle = Schema.decodeUnknownSync(Bundle);
