import {
	type DataError,
	type StoredEvent,
	storageError,
	subjectStream,
	toSafeInteger,
} from "@lemol/framework/core";
import {
	DEFAULT_CHECKPOINTS_TABLE,
	DEFAULT_EVENTS_TABLE,
	asDataError,
	quoteIdentifier,
	tombstonesTableName,
} from "@lemol/framework/eventstore-pg";
import {
	type RecordableAccess,
	type RecordableEvent,
	type RecordableRequest,
	type RecordedConsumer,
	type RecordedIntegrity,
	type RecordedLifecycle,
	type RecordedMessage,
	type RecordedPrivacy,
	type RecordedStream,
	type Recording,
	type RecordingInput,
	type RecordingScope,
	buildRecording,
	checkedScope,
	recordedScope,
} from "@lemol/framework/inspect";
import { AccessLog, type Reader, withAccess } from "@lemol/framework/privacy";
import { Effect, Option, type Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

/**
 * A recording read from Postgres: the log and the tables beside it, as the
 * journal `@lemol/framework/inspect` describes.
 *
 * @module inspect-pg
 */

/** The tables a recording is read from; each defaults to the framework's own name. */
export interface PgRecordingTables {
	readonly events?: string | undefined;
	readonly checkpoints?: string | undefined;
	readonly deadLetters?: string | undefined;
	readonly parked?: string | undefined;
	readonly ledger?: string | undefined;
	readonly access?: string | undefined;
	readonly keys?: string | undefined;
	readonly rewrites?: string | undefined;
	readonly queue?: string | undefined;
}

export interface PgRecordingOptions extends Pick<
	RecordingInput,
	| "system"
	| "title"
	| "recordedAt"
	| "sources"
	| "models"
	| "dispatches"
	| "spans"
	| "integrity"
	| "states"
> {
	readonly tables?: PgRecordingTables | undefined;
	/** What each checkpoint's consumer is; one not named reads as a subscription. */
	readonly consumers?:
		| Readonly<Record<string, RecordedConsumer["role"]>>
		| undefined;
	/**
	 * Leaves declared values as the store holds them. It names who reads and
	 * why: with an access log in context, each subject whose data the
	 * recording holds gets a row in it.
	 */
	readonly clear?: Reader | undefined;
	/**
	 * The part of the log to hold, for a store too large to tell whole: the
	 * streams named, the latest events, or both. A stream the latest events
	 * join midway is read from its start, so its state is right, and only the
	 * events in scope are told.
	 */
	readonly scope?: RecordingScope | undefined;
}

interface EventRow {
	readonly global_seq: string;
	readonly event_id: string;
	readonly aggregate_type: string;
	readonly aggregate_id: string;
	readonly version: string;
	readonly event_type: string;
	readonly schema_version: string;
	readonly payload: string;
	readonly metadata: string;
	readonly occurred_at: string;
	readonly archived: string;
}

const toRecordable = (row: EventRow): RecordableEvent => {
	const stored: StoredEvent = {
		globalSeq: toSafeInteger(row.global_seq, "global_seq"),
		eventId: row.event_id,
		aggregateType: row.aggregate_type,
		aggregateId: row.aggregate_id,
		version: toSafeInteger(row.version, "version"),
		eventType: row.event_type,
		schemaVersion: toSafeInteger(row.schema_version, "schema_version"),
		payload: JSON.parse(row.payload) as Schema.Json,
		metadata: JSON.parse(row.metadata) as Schema.Json,
		occurredAt: new Date(row.occurred_at),
	};

	return { ...stored, archived: row.archived === "1" };
};

/**
 * A timestamp as ISO text, whatever the driver would have made of it. Every
 * number is read as text for the same reason: one driver returns a `bigint`
 * where another returns a string. The cast is for the queue's own table,
 * whose times have no zone and were written as the session's `NOW()`: taken
 * as UTC they would be off by the session's offset.
 */
const iso = (column: string): string =>
	`to_char(${column}::timestamptz AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS ${column}`;

/** The name of a table that lives beside `table`, in its schema. */
const beside = (table: string, suffix: string): string => `${table}${suffix}`;

/**
 * A scope's streams as a condition on the events table, and what it binds:
 * the first parameters of the statement, whatever follows them.
 */
const within = (
	streams: ReadonlyArray<RecordedStream> | undefined,
): { readonly sql: string; readonly params: ReadonlyArray<string> } => {
	if (streams === undefined) return { sql: "TRUE", params: [] };

	const params: Array<string> = [];

	const bound = (value: string): string => {
		params.push(value);

		return `$${params.length}`;
	};

	const sql = streams
		.map((each) =>
			each.aggregateId === undefined
				? `aggregate_type = ${bound(each.aggregateType)}`
				: `(aggregate_type = ${bound(each.aggregateType)} AND aggregate_id = ${bound(each.aggregateId)})`,
		)
		.join(" OR ");

	return { sql, params };
};

/** Everything a Postgres store holds of a run. */
const read = Effect.fn("inspect.readPg")(function* (
	options: PgRecordingOptions,
) {
	const sql = yield* SqlClient;
	const tables = options.tables ?? {};
	const events = tables.events ?? DEFAULT_EVENTS_TABLE;

	// A table that is not installed contributes nothing: a store without
	// privacy, sealing or queues is still a store.
	const rows = <Row extends object>(
		table: string,
		select: (quoted: string) => string,
		params: ReadonlyArray<unknown> = [],
	) =>
		Effect.gen(function* () {
			const quoted = quoteIdentifier(table);

			const found = yield* sql<{
				readonly present: string | null;
			}>`SELECT to_regclass(${quoted})::text AS present`;

			if (found[0]?.present == null) return [] as ReadonlyArray<Row>;

			return yield* params.length === 0
				? sql.unsafe<Row>(select(quoted))
				: sql.unsafe<Row>(select(quoted), params);
		});

	const columns = `global_seq::text AS global_seq, event_id::text AS event_id, aggregate_type, aggregate_id,
		version::text AS version, event_type, schema_version::text AS schema_version,
		payload::text AS payload, metadata::text AS metadata, ${iso("occurred_at")},
		archived::int::text AS archived`;

	// Ordered by the table's own column: the selected one is text.
	const select = (
		where: (table: string) => string,
		order: "ASC" | "DESC",
		params: ReadonlyArray<unknown>,
		limit = "",
	) =>
		rows<EventRow>(
			events,
			(table) =>
				`SELECT ${columns} FROM ${table} WHERE ${where(table)} ORDER BY ${table}.global_seq ${order}${limit}`,
			params,
		).pipe(Effect.map((found) => found.map(toRecordable)));

	const scope = checkedScope(options.scope);
	const streams = within(scope?.streams);
	const next = `$${streams.params.length + 1}`;

	const stored =
		scope?.last === undefined
			? yield* select(() => streams.sql, "ASC", streams.params)
			: (yield* select(
					() => streams.sql,
					"DESC",
					[...streams.params, scope.last],
					` LIMIT ${next}`,
				)).toReversed();

	const first = stored[0]?.globalSeq;

	// The latest events may join a stream midway: what came before on it.
	const earlier =
		scope?.last === undefined ||
		stored.length < scope.last ||
		first === undefined
			? []
			: yield* select(
					(table) =>
						`${table}.global_seq < ${next} AND (${streams.sql}) AND (aggregate_type, aggregate_id) IN (
						   SELECT aggregate_type, aggregate_id FROM ${table}
						   WHERE ${table}.global_seq >= ${next} AND (${streams.sql}))`,
					"ASC",
					[...streams.params, first],
				);

	const held = new Set(stored.map((each) => each.eventId));

	// A value is erased by a marker in another stream, which a scope may leave out.
	const markers =
		scope === undefined
			? []
			: (yield* select(
					() => "aggregate_type = $1 AND event_type = 'SubjectForgotten'",
					"ASC",
					[subjectStream],
				)).filter((each) => !held.has(each.eventId));

	const tip =
		scope === undefined
			? []
			: yield* rows<{ readonly tip: string }>(
					events,
					(table) =>
						`SELECT COALESCE(max(global_seq), 0)::text AS tip FROM ${table}`,
				);

	const dead = yield* rows<{ subscription: string; letters: string }>(
		tables.deadLetters ?? "subscription_dead_letters",
		(table) =>
			`SELECT subscription, count(*)::text AS letters FROM ${table} GROUP BY subscription`,
	);

	const parked = yield* rows<{
		subscription: string;
		aggregate_type: string;
		aggregate_id: string;
	}>(
		tables.parked ?? "subscription_parked_aggregates",
		(table) =>
			`SELECT subscription, aggregate_type, aggregate_id FROM ${table} ORDER BY parked_at`,
	);

	const consumers = (yield* rows<{
		name: string;
		global_seq: string;
		paused: string;
		closed: string;
		last_error: string | null;
	}>(
		tables.checkpoints ?? DEFAULT_CHECKPOINTS_TABLE,
		// A checkpoint here is a transaction and a sequence within it, and one
		// that has caught up carries "everything in this transaction". What a
		// recording tells is the last event at or before it, in log order.
		(table) =>
			`SELECT name, paused::int::text AS paused, closed::int::text AS closed, last_error,
			 COALESCE((
			   SELECT max(e.global_seq) FROM ${quoteIdentifier(events)} e
			   WHERE (e.transaction_id, e.global_seq) <= (${table}.transaction_id, ${table}.global_seq)
			 ), 0)::text AS global_seq
			 FROM ${table} ORDER BY name`,
	)).map((row) => {
		const aside = parked
			.filter((each) => each.subscription === row.name)
			.map((each) => `${each.aggregate_type}/${each.aggregate_id}`);

		const letters = Number(
			dead.find((each) => each.subscription === row.name)?.letters ?? 0,
		);

		const outcome =
			row.closed === "1"
				? "closed"
				: row.paused === "1"
					? `paused${row.last_error === null ? "" : `: ${row.last_error}`}`
					: undefined;

		return {
			name: row.name,
			// A versioned projection's checkpoint is named `name@version`.
			role:
				options.consumers?.[row.name] ??
				options.consumers?.[row.name.split("@")[0] ?? row.name] ??
				("subscription" as const),
			position: toSafeInteger(row.global_seq, "global_seq"),
			...(outcome === undefined ? {} : { outcome }),
			...(aside.length === 0 ? {} : { parked: aside }),
			...(letters === 0 ? {} : { deadLetters: letters }),
		};
	});

	const requests = (yield* rows<{
		subject: string;
		requested_at: string;
		forgotten_at: string | null;
		deferred_until: string | null;
	}>(
		tables.ledger ?? "erasure_requests",
		(table) =>
			`SELECT subject, ${iso("requested_at")}, ${iso("forgotten_at")}, ${iso("deferred_until")}
			 FROM ${table} ORDER BY ${table}.requested_at`,
	)).map((row): RecordableRequest => ({
		subject: row.subject,
		requestedAt: row.requested_at,
		...(row.deferred_until !== null
			? { deferredUntil: row.deferred_until }
			: {}),
		...(row.forgotten_at !== null ? { forgottenAt: row.forgotten_at } : {}),
	}));

	const accesses = (yield* rows<{
		subject: string;
		actor: string | null;
		purpose: string | null;
		emergency: string;
		what: string;
		at: string;
		kind: string;
	}>(
		tables.access ?? "subject_access",
		(table) =>
			`SELECT subject, actor, purpose, emergency::int::text AS emergency, what::text AS what,
			 ${iso("at")}, kind FROM ${table} ORDER BY seq`,
	)).map((row): RecordableAccess => ({
		subject: row.subject,
		at: row.at,
		actor: row.actor,
		purpose: row.purpose,
		what: row.what,
		kind: row.kind,
		emergency: row.emergency === "1",
	}));

	const privacy = (yield* rows<{
		subject: string;
		version: string;
		destroyed_at: string;
	}>(
		tables.keys ?? "subject_keys",
		(table) =>
			`SELECT subject, version::text AS version, ${iso("destroyed_at")}
			 FROM ${table} WHERE destroyed_at IS NOT NULL ORDER BY ${table}.destroyed_at`,
	)).map((row): RecordedPrivacy => ({
		kind: "privacy",
		at: row.destroyed_at,
		op: "key-destroyed",
		subject: row.subject,
		detail: { version: Number(row.version) },
	}));

	const tombstones = (yield* rows<{
		aggregate_type: string;
		aggregate_id: string;
		tombstoned_at: string;
	}>(
		tombstonesTableName(events),
		(table) =>
			`SELECT aggregate_type, aggregate_id, ${iso("tombstoned_at")}
			 FROM ${table} ORDER BY ${table}.tombstoned_at`,
	)).map((row): RecordedLifecycle => ({
		kind: "lifecycle",
		at: row.tombstoned_at,
		op: "tombstone",
		aggregateType: row.aggregate_type,
		aggregateId: row.aggregate_id,
	}));

	const rewrites = (yield* rows<{
		event_id: string;
		rewritten_at: string;
		reason: string;
	}>(
		tables.rewrites ?? "event_rewrites",
		(table) =>
			`SELECT event_id::text AS event_id, ${iso("rewritten_at")}, reason
			 FROM ${table} ORDER BY ${table}.rewritten_at`,
	)).flatMap((row): ReadonlyArray<RecordedLifecycle> => {
		const event = stored.find((each) => each.eventId === row.event_id);

		if (event === undefined) return [];

		return [
			{
				kind: "lifecycle",
				at: row.rewritten_at,
				op: "rewrite",
				aggregateType: event.aggregateType,
				aggregateId: event.aggregateId,
				position: event.globalSeq,
				reason: row.reason,
			},
		];
	});

	const integrity = (yield* rows<{
		global_seq: string;
		sealed_at: string;
		event_count: string;
		signed: string;
	}>(
		beside(events, "_seals"),
		(table) =>
			`SELECT global_seq::text AS global_seq, ${iso("sealed_at")}, event_count::text AS event_count,
			 (signature IS NOT NULL)::int::text AS signed FROM ${table} ORDER BY seal_seq`,
	)).map((row): RecordedIntegrity => {
		const through = toSafeInteger(row.global_seq, "global_seq");

		return {
			kind: "integrity",
			at: row.sealed_at,
			op: "seal",
			through,
			from: through - Number(row.event_count) + 1,
			signed: row.signed === "1",
		};
	});

	const queue = tables.queue ?? "effect_queue";

	// A message's element is what was sent, which may be anyone's data: a
	// recording tells that it exists and how it stands, and nothing of it.
	const delivered = (yield* rows<{
		queue_name: string;
		id: string;
		state: string;
		attempts: string;
		acquired: string;
		updated_at: string;
	}>(
		queue,
		(table) =>
			`SELECT queue_name, id, state, attempts::text AS attempts,
			 (acquired_at IS NOT NULL)::int::text AS acquired, ${iso("updated_at")}
			 FROM ${table} ORDER BY sequence`,
	)).map((row): RecordedMessage => ({
		kind: "message",
		at: row.updated_at,
		queue: row.queue_name,
		id: row.id,
		state:
			row.state === "completed"
				? "done"
				: row.state === "failed"
					? "dead"
					: row.acquired === "1"
						? "delivering"
						: "waiting",
		attempts: Number(row.attempts),
	}));

	const scheduled = (yield* rows<{
		queue_name: string;
		id: string;
		state: string;
		deliver_at: string;
		updated_at: string;
	}>(
		beside(queue, "_scheduled"),
		(table) =>
			`SELECT queue_name, id, state, ${iso("deliver_at")}, ${iso("updated_at")}
			 FROM ${table} WHERE state <> 'moved' ORDER BY ${table}.deliver_at`,
	)).map((row): RecordedMessage => ({
		kind: "message",
		at: row.updated_at,
		queue: row.queue_name,
		id: row.id,
		state: row.state === "cancelled" ? "cancelled" : "scheduled",
		dueAt: row.deliver_at,
	}));

	return {
		events: stored,
		before: [...earlier, ...markers],
		scope:
			scope === undefined
				? undefined
				: recordedScope(scope, toSafeInteger(tip[0]?.tip ?? "0", "global_seq")),
		consumers,
		requests,
		accesses,
		privacy,
		lifecycle: [...tombstones, ...rewrites],
		integrity,
		messages: [...delivered, ...scheduled],
	};
});

/**
 * A recording of everything the Postgres store in context holds: its log,
 * archived events included, with the privacy markers, the erasure ledger,
 * the access record, destroyed keys, tombstones, rewrites, seals, each
 * consumer's position with what it parked and dead-lettered, and every queued
 * and scheduled message. A table that is not installed contributes nothing.
 * With a `scope` it is part of that log, and says so.
 *
 * It reads in one transaction, so the journal is the store at one moment.
 *
 * Declared values are masked unless `clear` names a reader. A sealed value
 * stays as the store holds it either way: this reads rows, it opens no key.
 */
export const exportRecording = Effect.fn("inspect.exportRecording")(function* (
	options: PgRecordingOptions,
): Effect.fn.Return<Recording, DataError, SqlClient> {
	const sql = yield* SqlClient;

	const held = yield* sql.withTransaction(read(options)).pipe(
		asDataError("Failed to read the store for a recording"),
		Effect.catchDefect((defect) =>
			Effect.fail(
				storageError("Failed to read the store for a recording", defect),
			),
		),
	);

	const recording = buildRecording({
		system: options.system,
		title: options.title,
		recordedAt: options.recordedAt,
		values: options.clear === undefined ? "masked" : "clear",
		sources: options.sources,
		models: options.models,
		events: held.events,
		before: held.before,
		scope: held.scope,
		states: options.states,
		dispatches: options.dispatches,
		spans: options.spans,
		consumers: held.consumers,
		messages: held.messages,
		requests: held.requests,
		accesses: held.accesses,
		privacy: held.privacy,
		lifecycle: held.lifecycle,
		integrity: [...held.integrity, ...(options.integrity ?? [])],
	});

	const log = yield* Effect.serviceOption(AccessLog);

	if (options.clear !== undefined && Option.isSome(log)) {
		const subjects = new Set(
			recording.entries.flatMap((entry) =>
				entry.kind === "event" ? (entry.subjects ?? []) : [],
			),
		);

		yield* withAccess(
			options.clear,
			Effect.forEach(
				subjects,
				(subject) => log.value.record(subject, { export: "inspect recording" }),
				{ discard: true },
			),
		);
	}

	return recording;
});
