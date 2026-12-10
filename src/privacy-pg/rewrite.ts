import {
	AllowRestricted,
	type DataError,
	type Projection,
	type Protection,
	type RewriteResult,
	type StoredEvent,
	encodePayload,
	eventPayloadContext,
	forgottenStream,
	onHold,
	storageError,
} from "@lemol/framework/core";
import {
	DEFAULT_EVENTS_TABLE,
	quoteIdentifier,
	subjectsTableName,
	toDataError,
} from "@lemol/framework/eventstore-pg";
import {
	type PgRewriteTables,
	rewritePgEvents,
} from "@lemol/framework/eventstore-pg/rewrite";
import {
	type AdoptProtectionResult,
	type AdoptableSource,
	type KeptRow,
	KeptValues,
	type RewriteDeclarations,
	SubjectKeys,
	adoptStoredEvent,
	keyGoneSubjects,
	redactRunName,
	redactStoredEvent,
} from "@lemol/framework/privacy";
import { Effect, Option, type Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";

/**
 * Rewriting stored payloads for privacy on Postgres, the same on every
 * driver: adopting a protection over a log written before it, and redacting
 * a value that should never have been stored. Both are `rewritePgEvents`, so
 * each change is on the record and a stopped run resumes.
 *
 * The protection seals each event inside the batch's transaction, as it
 * seals an append inside the append's: a key it makes, a value it keeps
 * apart and the event's rows in the subject index commit with the new
 * payload, or not at all.
 *
 * A subpath of its own, beside `eventstore-pg/rewrite`, whose record's hash
 * is the integrity module's.
 *
 * @module privacy-pg/rewrite
 */

export type { AdoptProtectionResult, AdoptableSource };

/** What a rewrite of a source's events is given beyond the source. */
export interface PgPrivacyRewriteOptions extends PgRewriteTables {
	/** Why: kept in each record. It names the request, never the person. */
	readonly reason: string;
	/** By whom: kept in each record. */
	readonly actor: string;
	/** See `RewriteEventsOptions.run`. */
	readonly run?: string | undefined;
	/** See `RewriteEventsOptions.batchSize`. */
	readonly batchSize?: number | undefined;
	/** See `RewriteEventsOptions.projections`. */
	readonly projections?: ReadonlyArray<Projection<any, any>> | undefined;
	/** See `RewriteEventsOptions.snapshots`. */
	readonly snapshots?: Readonly<Record<string, string>> | undefined;
}

/**
 * The values table as adopting writes it: an event that keeps a value apart
 * already has its row for that subject, and a field declared since joins
 * that row instead of making a second one. Owners with no row yet are
 * inserted as an append inserts them.
 */
const mergingInto = (values: KeptValues): KeptValues => ({
	...values,
	insert: (rows) =>
		Effect.gen(function* () {
			const owners = [...new Set(rows.map((row) => row.owner))];
			const existing = yield* values.read(owners);
			const fresh = rows.filter(
				(row) => !existing.some((each) => each.owner === row.owner),
			);

			if (fresh.length > 0) yield* values.insert(fresh);

			for (const owner of owners) {
				const before = existing.filter((row) => row.owner === owner);

				if (before.length === 0) continue;

				const merged = new Map<string, KeptRow>(
					before.map((row) => [row.subject, row]),
				);

				for (const row of rows.filter((each) => each.owner === owner)) {
					const kept = merged.get(row.subject);

					merged.set(
						row.subject,
						kept === undefined
							? row
							: { ...kept, fields: { ...kept.fields, ...row.fields } },
					);
				}

				yield* values.replace(owner, [...merged.values()]);
			}
		}),
});

/**
 * Seals the declared fields of every stored event of `source` in place, as
 * an event appended under its protection is sealed, and writes each event's
 * rows in the subject index, on Postgres: see `rewriteEvents`.
 *
 * Each event keeps its schema version and is never upcast: a declared field
 * is looked for where the current declarations name it, in the payload as it
 * was stored. An event holding none there is left and reported in `left`.
 * A value a protection already holds is not sealed again; the event's fields
 * still in the clear, declared after protection was on, are sealed beside
 * it. A key holding both, such as an array partly sealed, is left whole and
 * its event reported in `left`. A restricted subject's fields are sealed
 * too: sealing is how they are kept, not a use of them.
 *
 * A subject already forgotten, by its marker in the log or, where
 * `SubjectKeys` is provided, by a key destroyed or past its end, has its
 * fields written as their erased value: there is nothing to seal them under.
 *
 * Started again under the same `reason` (or `run`), it resumes where it
 * stopped. The source's snapshots, written in the clear, go when named in
 * `snapshots`. Writers of the source state the protection before the run
 * starts, so what they append meanwhile is sealed already.
 */
export const adoptPgProtection = <R>(
	source: AdoptableSource<Protection<R>>,
	options: PgPrivacyRewriteOptions,
): Effect.Effect<AdoptProtectionResult, DataError, SqlClient | R> =>
	Effect.gen(function* () {
		const sql = (yield* SqlClient).withoutTransforms();
		const eventsTable = options.eventsTable ?? DEFAULT_EVENTS_TABLE;
		const events = sql(eventsTable);
		const subjectsTable = subjectsTableName(eventsTable);
		const subjects = sql(subjectsTable);
		const keys = yield* Effect.serviceOption(SubjectKeys);
		const values = yield* Effect.serviceOption(KeptValues);

		const build = source.protect.bind({
			aggregateType: source.aggregateType,
			events: source.events,
			subject: source.subject,
		}).transform;

		const transform = Option.isSome(values)
			? yield* Effect.provideService(
					build,
					KeptValues,
					mergingInto(values.value),
				)
			: yield* build;

		const [probe] = yield* sql<{ readonly present: boolean }>`
			SELECT to_regclass(${quoteIdentifier(subjectsTable)}) IS NOT NULL AS present
		`.pipe(Effect.mapError(toDataError("Failed to read the subject index")));

		const indexed = probe?.present === true;

		/** Forgotten by the marker the erasure appends, or by a key gone. */
		const gone = (
			candidates: ReadonlyArray<string>,
		): Effect.Effect<ReadonlySet<string>, DataError> =>
			Effect.gen(function* () {
				if (candidates.length === 0) return new Set<string>();

				const marked = yield* sql<{ readonly subject: string }>`
					SELECT DISTINCT aggregate_id AS subject FROM ${events}
					WHERE aggregate_type = ${forgottenStream}::text
						AND event_type = 'SubjectForgotten'
						AND aggregate_id IN (
							SELECT value FROM jsonb_array_elements_text(${JSON.stringify([
								...new Set(candidates),
							])}::text::jsonb)
						)
				`.pipe(
					Effect.mapError(toDataError("Failed to read the forgotten markers")),
				);

				const out = new Set(marked.map((row) => row.subject));

				if (Option.isSome(keys)) {
					const destroyed = yield* Effect.provideService(
						keyGoneSubjects(candidates),
						SubjectKeys,
						keys.value,
					);

					for (const subject of destroyed) out.add(subject);
				}

				return out;
			});

		const seal = (event: StoredEvent) => (payload: Schema.Json) =>
			Effect.map(
				encodePayload(transform, payload, eventPayloadContext(event)).pipe(
					Effect.provideService(AllowRestricted, true),
				),
				(sealed) => ({ payload: sealed }),
			);

		// A batch that fails is read again by the next start: a set reports
		// each event once.
		const left = new Set<string>();

		const result = yield* rewritePgEvents({
			...options,
			select: { source: { aggregateType: source.aggregateType } },
			transform: (event) =>
				Effect.gen(function* () {
					const adopted = yield* adoptStoredEvent(source, event, {
						gone,
						seal: seal(event),
						left,
					});

					if (adopted === undefined) return undefined;

					if (indexed && adopted.subjects.length > 0) {
						yield* sql`
							INSERT INTO ${subjects} (event_id, subject, paths)
							SELECT r.event_id, r.subject, r.paths
							FROM jsonb_to_recordset(${JSON.stringify(
								adopted.subjects.map((row) => ({
									event_id: event.eventId,
									subject: row.subject,
									paths: row.paths,
								})),
							)}::text::jsonb) AS r(event_id uuid, subject text, paths jsonb)
							ON CONFLICT (event_id, subject) DO UPDATE SET paths = excluded.paths
						`.pipe(
							Effect.mapError(
								toDataError(`Failed to index the subjects of ${event.eventId}`),
							),
						);
					}

					return adopted.payload;
				}),
		});

		return { ...result, left: [...left] };
	});

/** What redacting is given beyond the event and its paths. */
export interface PgRedactOptions extends PgPrivacyRewriteOptions {
	/**
	 * Every source that writes to the log: the event's own states what each
	 * declared path reads as once erased. A path it does not declare reads as
	 * `null`.
	 */
	readonly sources: ReadonlyArray<
		RewriteDeclarations & { readonly aggregateType: string }
	>;
	/** The retention holds table; `retention_holds` by default. */
	readonly holdsTable?: string | undefined;
}

/**
 * Fails with `OnHold` while a hold stands over the event: its aggregate's
 * hold, a subject hold over the aggregate's id, or one over anyone the
 * subject index names in it. Run inside the rewrite's transaction, after the
 * aggregate id's lifecycle lock — the one `placeHold` takes — so a hold
 * placed concurrently either committed first and is seen, or waits.
 */
const refuseHeldPg = (
	event: StoredEvent,
	options: PgRedactOptions,
): Effect.Effect<void, DataError, SqlClient> =>
	Effect.gen(function* () {
		const sql = (yield* SqlClient).withoutTransforms();
		const holdsName = options.holdsTable ?? "retention_holds";
		const eventsName = options.eventsTable ?? DEFAULT_EVENTS_TABLE;
		const subjectsName = subjectsTableName(eventsName);

		const literal = (name: string) =>
			sql.literal(`'${quoteIdentifier(name).replaceAll("'", "''")}'`);

		const [present] = yield* sql<{
			readonly holds: boolean;
			readonly indexed: boolean;
		}>`
			SELECT to_regclass(${literal(holdsName)}) IS NOT NULL AS holds,
				to_regclass(${literal(subjectsName)}) IS NOT NULL AS indexed
		`.pipe(Effect.mapError(toDataError("Failed to read the holds")));

		if (present?.holds !== true) return;

		yield* sql`SELECT pg_advisory_xact_lock(hashtext(${`${forgottenStream}/${event.aggregateId}`}))`.pipe(
			Effect.mapError(toDataError(`Failed to lock ${event.aggregateId}`)),
		);

		const indexed =
			present.indexed === true
				? sql`OR h.subject IN (
						SELECT subject FROM ${sql(subjectsName)}
						WHERE event_id = ${event.eventId}::uuid
					)`
				: sql``;

		const [hold] = yield* sql<{ readonly reason: string }>`
			SELECT h.reason FROM ${sql(holdsName)} AS h
			WHERE h.subject = ${event.aggregateId}
				OR (h.aggregate_type = ${event.aggregateType} AND h.aggregate_id = ${event.aggregateId})
				${indexed}
			LIMIT 1
		`.pipe(Effect.mapError(toDataError("Failed to read the holds")));

		if (hold !== undefined) {
			return yield* Effect.fail(
				onHold({
					aggregate: [event.aggregateType, event.aggregateId],
					reason: hold.reason,
				}),
			);
		}
	});

const uuidPattern =
	/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

/**
 * Replaces each of `paths` in one stored event with its declared erased
 * value, or `null` where its source declares nothing there, on Postgres: see
 * `rewriteEvents`. Its position, version, type and every other event are
 * left as they were, and the change is recorded. A path that reaches
 * nothing, and an event that is not there, are refused. A snapshot written
 * by a load that read the event before the redaction committed still holds
 * the old value: see `rewritePgEvents`. While a hold stands over the event's
 * aggregate or anyone it names, it changes nothing and fails with `OnHold`.
 */
export const redactPgEvent = (
	eventId: string,
	paths: ReadonlyArray<string>,
	options: PgRedactOptions,
): Effect.Effect<RewriteResult, DataError, SqlClient> =>
	Effect.gen(function* () {
		const sql = (yield* SqlClient).withoutTransforms();
		const events = sql(options.eventsTable ?? DEFAULT_EVENTS_TABLE);

		const found = uuidPattern.test(eventId)
			? yield* sql`
					SELECT 1 AS found FROM ${events} WHERE event_id = ${eventId}::uuid
				`.pipe(Effect.mapError(toDataError(`Failed to read event ${eventId}`)))
			: [];

		if (found.length === 0) {
			return yield* Effect.fail(
				storageError(`No event ${eventId} to redact`, undefined),
			);
		}

		return yield* rewritePgEvents({
			...options,
			select: { eventIds: [eventId] },
			run: options.run ?? redactRunName(eventId, paths, options.reason),
			transform: (event) =>
				Effect.flatMap(refuseHeldPg(event, options), () =>
					redactStoredEvent(options.sources, event, paths),
				),
		});
	});
