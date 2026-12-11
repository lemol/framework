import {
	type DataError,
	type StoredEvent,
	storageError,
	subjectStream,
	toSafeInteger,
} from "@lemol/framework/core";
import { SqliteDatabase } from "@lemol/framework/eventstore-sqlite";
import {
	type RecordableAccess,
	type RecordableEvent,
	type RecordableRequest,
	type RecordedConsumer,
	type RecordedIntegrity,
	type RecordedLifecycle,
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

/** The tables a recording is read from; each defaults to the framework's own name. */
export interface SqliteRecordingTables {
	readonly events?: string | undefined;
	readonly checkpoints?: string | undefined;
	readonly ledger?: string | undefined;
	readonly access?: string | undefined;
	readonly keys?: string | undefined;
	readonly rewrites?: string | undefined;
}

export interface SqliteRecordingOptions extends Pick<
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
	readonly tables?: SqliteRecordingTables | undefined;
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
	readonly archived: number | bigint;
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

	return { ...stored, archived: Number(row.archived) === 1 };
};

const identifier = (name: string): string => {
	if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) {
		throw new RangeError(`Not a table name: ${name}`);
	}

	return name;
};

/** A scope's streams as a condition on the events table, and what it binds. */
const within = (
	streams: ReadonlyArray<RecordedStream> | undefined,
): { readonly sql: string; readonly params: ReadonlyArray<string> } => {
	if (streams === undefined) return { sql: "1 = 1", params: [] };

	return {
		sql: streams
			.map((each) =>
				each.aggregateId === undefined
					? "aggregate_type = ?"
					: "(aggregate_type = ? AND aggregate_id = ?)",
			)
			.join(" OR "),
		params: streams.flatMap((each) =>
			each.aggregateId === undefined
				? [each.aggregateType]
				: [each.aggregateType, each.aggregateId],
		),
	};
};

/** Everything a SQLite store holds of a run, read in one go. */
const read = (db: SqliteDatabase, options: SqliteRecordingOptions) => {
	const tables = options.tables ?? {};
	const events = identifier(tables.events ?? "events");

	const has = (table: string): boolean =>
		db.get(
			"SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
			table,
		) != null;

	const rows = <Row>(table: string, sql: string): ReadonlyArray<Row> =>
		has(table) ? (db.all(sql) as ReadonlyArray<Row>) : [];

	const hasArchived = (
		db.all(`PRAGMA table_info(${events})`) as ReadonlyArray<{ name: string }>
	).some((column) => column.name === "archived");

	const columns = `CAST(global_seq AS TEXT) AS global_seq, event_id, aggregate_type, aggregate_id,
		CAST(version AS TEXT) AS version, event_type, CAST(schema_version AS TEXT) AS schema_version,
		payload, metadata, occurred_at, ${hasArchived ? "archived" : "0 AS archived"}`;

	// Ordered by the table's own column: the selected one is text.
	const select = (
		where: string,
		order: "ASC" | "DESC",
		params: ReadonlyArray<unknown>,
		limit?: number,
	): ReadonlyArray<RecordableEvent> =>
		(
			db.all(
				`SELECT ${columns} FROM ${events} WHERE ${where}
				 ORDER BY ${events}.global_seq ${order}${limit === undefined ? "" : " LIMIT ?"}`,
				...params,
				...(limit === undefined ? [] : [limit]),
			) as ReadonlyArray<EventRow>
		).map(toRecordable);

	const scope = checkedScope(options.scope);
	const streams = within(scope?.streams);

	const stored =
		scope?.last === undefined
			? select(streams.sql, "ASC", streams.params)
			: select(streams.sql, "DESC", streams.params, scope.last).toReversed();

	const first = stored[0]?.globalSeq;

	// The latest events may join a stream midway: what came before on it.
	const earlier =
		scope?.last === undefined ||
		stored.length < scope.last ||
		first === undefined
			? []
			: select(
					`${events}.global_seq < ? AND (${streams.sql}) AND (aggregate_type, aggregate_id) IN (
					   SELECT aggregate_type, aggregate_id FROM ${events}
					   WHERE ${events}.global_seq >= ? AND (${streams.sql}))`,
					"ASC",
					[first, ...streams.params, first, ...streams.params],
				);

	const held = new Set(stored.map((each) => each.eventId));

	// A value is erased by a marker in another stream, which a scope may leave out.
	const markers =
		scope === undefined
			? []
			: select(
					"aggregate_type = ? AND event_type = 'SubjectForgotten'",
					"ASC",
					[subjectStream],
				).filter((each) => !held.has(each.eventId));

	const recorded =
		scope === undefined
			? undefined
			: recordedScope(
					scope,
					toSafeInteger(
						(
							db.get(
								`SELECT CAST(COALESCE(MAX(global_seq), 0) AS TEXT) AS tip FROM ${events}`,
							) as { readonly tip: string }
						).tip,
						"global_seq",
					),
				);

	const checkpoints = identifier(
		tables.checkpoints ?? "projection_checkpoints",
	);

	const consumers = rows<{ name: string; global_seq: string }>(
		checkpoints,
		`SELECT name, CAST(global_seq AS TEXT) AS global_seq FROM ${checkpoints} ORDER BY name`,
	).map((row) => ({
		name: row.name,
		// A versioned projection's checkpoint is named `name@version`.
		role:
			options.consumers?.[row.name] ??
			options.consumers?.[row.name.split("@")[0] ?? row.name] ??
			("subscription" as const),
		position: toSafeInteger(row.global_seq, "global_seq"),
	}));

	const ledger = identifier(tables.ledger ?? "erasure_requests");

	const requests = rows<{
		subject: string;
		requested_at: string;
		forgotten_at: string | null;
		deferred_until: string | null;
	}>(
		ledger,
		`SELECT subject, requested_at, forgotten_at, deferred_until FROM ${ledger} ORDER BY requested_at`,
	).map((row): RecordableRequest => ({
		subject: row.subject,
		requestedAt: row.requested_at,
		...(row.deferred_until !== null
			? { deferredUntil: row.deferred_until }
			: {}),
		...(row.forgotten_at !== null ? { forgottenAt: row.forgotten_at } : {}),
	}));

	const access = identifier(tables.access ?? "subject_access");

	const accesses = rows<{
		subject: string;
		actor: string | null;
		purpose: string | null;
		emergency: number | bigint;
		what: string;
		at: number | bigint;
		kind: string;
	}>(
		access,
		`SELECT subject, actor, purpose, emergency, what, at, kind FROM ${access} ORDER BY seq`,
	).map((row): RecordableAccess => ({
		subject: row.subject,
		at: new Date(Number(row.at)).toISOString(),
		actor: row.actor,
		purpose: row.purpose,
		what: row.what,
		kind: row.kind,
		emergency: Number(row.emergency) === 1,
	}));

	const keys = identifier(tables.keys ?? "subject_keys");

	const privacy = rows<{
		subject: string;
		version: number | bigint;
		destroyed_at: string;
	}>(
		keys,
		`SELECT subject, version, destroyed_at FROM ${keys} WHERE destroyed_at IS NOT NULL ORDER BY destroyed_at`,
	).map((row): RecordedPrivacy => ({
		kind: "privacy",
		at: row.destroyed_at,
		op: "key-destroyed",
		subject: row.subject,
		detail: { version: Number(row.version) },
	}));

	const tombstones = `${events}_tombstones`;
	const rewrites = identifier(tables.rewrites ?? "event_rewrites");

	const lifecycle: ReadonlyArray<RecordedLifecycle> = [
		...rows<{
			aggregate_type: string;
			aggregate_id: string;
			tombstoned_at: string;
		}>(
			tombstones,
			`SELECT aggregate_type, aggregate_id, tombstoned_at FROM ${tombstones} ORDER BY tombstoned_at`,
		).map((row): RecordedLifecycle => ({
			kind: "lifecycle",
			at: row.tombstoned_at,
			op: "tombstone",
			aggregateType: row.aggregate_type,
			aggregateId: row.aggregate_id,
		})),
		...rows<{ event_id: string; rewritten_at: string; reason: string }>(
			rewrites,
			`SELECT event_id, rewritten_at, reason FROM ${rewrites} ORDER BY rewritten_at`,
		).flatMap((row): ReadonlyArray<RecordedLifecycle> => {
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
		}),
	];

	const seals = `${events}_seals`;

	const integrity = rows<{
		global_seq: string;
		sealed_at: string;
		event_count: number | bigint;
		signature: string | null;
	}>(
		seals,
		`SELECT CAST(global_seq AS TEXT) AS global_seq, sealed_at, event_count, signature FROM ${seals} ORDER BY seal_seq`,
	).map((row): RecordedIntegrity => {
		const through = toSafeInteger(row.global_seq, "global_seq");

		return {
			kind: "integrity",
			at: row.sealed_at,
			op: "seal",
			through,
			from: through - Number(row.event_count) + 1,
			signed: row.signature !== null,
		};
	});

	return {
		events: stored,
		before: [...earlier, ...markers],
		scope: recorded,
		consumers,
		requests,
		accesses,
		privacy,
		lifecycle,
		integrity,
	};
};

/**
 * A recording of everything the SQLite store in context holds: its log,
 * archived events included, with the privacy markers, the erasure ledger,
 * the access record, destroyed keys, tombstones, rewrites, seals and each
 * consumer's position. A table that is not installed contributes nothing.
 * With a `scope` it is part of that log, and says so.
 *
 * Declared values are masked unless `clear` names a reader. A sealed value
 * stays as the store holds it either way: this reads rows, it opens no key.
 */
export const exportRecording = Effect.fn("inspect.exportRecording")(function* (
	options: SqliteRecordingOptions,
): Effect.fn.Return<Recording, DataError, SqliteDatabase> {
	const db = yield* SqliteDatabase;

	const held = yield* Effect.try({
		try: () => read(db, options),
		catch: (error): DataError =>
			storageError("Failed to read the store for a recording", error),
	});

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
