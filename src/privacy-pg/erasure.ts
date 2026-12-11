import {
	type DataError,
	type Hold,
	type HoldReleased,
	type HoldTarget,
	PrivacySettings,
	type Projection,
	type StoredEvent,
	type SubjectStatus,
	applyProjection,
	correctedStream,
	declaredPersonalFields,
	forgottenStream,
	isForgottenMarker,
	isSubjectMarker,
	makeEventMetadata,
	onHold,
	projectionVersionName,
	serializationError,
	storageError,
	subjectForgotten,
	toSafeInteger,
	warnUnretainedSources,
} from "@lemol/framework/core";
import {
	deletePgMessagesOf,
	pgPendingMessagesOf,
} from "@lemol/framework/distributed-pg";
import {
	DEFAULT_EVENTS_TABLE,
	DEFAULT_SNAPSHOTS_TABLE,
	asDataError,
	derivedName,
	makePgEventSubjectsTableSql,
	makePgProjectionVersions,
	personalTagsTableName,
	quoteIdentifier,
	subjectsTableName,
	tagLocksTableName,
	tagsTableName,
	transactional,
	withSchemaLock,
} from "@lemol/framework/eventstore-pg";
import {
	makePgEventRewritesSql,
	rewritePgEvents,
} from "@lemol/framework/eventstore-pg/rewrite";
import {
	DEFAULT_LEDGER_TABLE,
	type CorrectOptions,
	type Corrected,
	type Erasure,
	type ErasureLedgerEntry,
	type ErasureOptions,
	type ErasureRemainder,
	type ErasureRequest,
	type ErasureSource,
	type ForgetOptions,
	type Forgotten,
	type KeptField,
	KeptValues,
	type Restricted,
	type RestrictionLifted,
	type RestrictionOptions,
	type RetentionCandidate,
	type RetentionPlan,
	type RetentionStore,
	SubjectKeyStore,
	SubjectKeys,
	correctedMarker,
	correctionTarget,
	coverageOf,
	erasureRequestOf,
	forgottenMarker,
	hasKeptReference,
	holdPlacedMarker,
	holdReleasedMarker,
	holdStreamOf,
	inlineCorrectFailed,
	inlineForgetFailed,
	isKeptApartProtection,
	forgetOrDefer,
	makeRetentionKeptUntil,
	makeRetentionPlans,
	makeRetentionSweeper,
	messageOwner,
	messageOwnerPrefix,
	parseMessageOwner,
	reapplyReason,
	refuseUnprotectedSources,
	restrictedMarker,
	restrictionLiftedMarker,
	scrubCoverage,
	scrubPayload,
	scrubRunName,
	snapshotCodecs,
	snapshotRemainder,
	storedEventRemainder,
	storedEventSubjects,
	uncoveredIndex,
	uncoveredTypes,
} from "@lemol/framework/privacy";
import { Clock, Effect, Option, type Schema } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import type { Fragment } from "effect/sql/Statement";
import { DEFAULT_KEPT_VALUES_TABLE } from "./kept-apart";
import {
	DEFAULT_RETENTION_HOLDS_TABLE,
	DEFAULT_SUBJECT_KEYS_TABLE,
	DEFAULT_SUBJECT_RESTRICTIONS_TABLE,
	makePgRetentionHoldsTableSql,
	makePgSubjectRestrictionsTableSql,
} from "./schema";

/**
 * Forgetting a subject on Postgres, in one transaction of the `SqlClient` in
 * context, with the subject's keys beside the events.
 *
 * @module privacy-pg/erasure
 */

export interface PgErasureOptions<P> extends ErasureOptions<P> {
	/** The events table; `events` by default. */
	readonly eventsTable?: string | undefined;
	/** The wrapped-key table; `subject_keys` by default. */
	readonly keysTable?: string | undefined;
	/** The kept-apart values table; `personal_values` by default. */
	readonly keptValuesTable?: string | undefined;
	/** The restricted-subjects table; `subject_restrictions` by default. */
	readonly restrictionsTable?: string | undefined;
	/** The retention holds table; `retention_holds` by default. */
	readonly holdsTable?: string | undefined;
	/** Snapshot tables to clear; `["snapshots"]` by default. */
	readonly snapshotsTables?: ReadonlyArray<string> | undefined;
	/** The bus's projection versions table, for an inline version's handover. */
	readonly projectionVersionsTable?: string | undefined;
	/**
	 * The queues, as `layerPgQueues` was given them. `forget` deletes the
	 * subject's messages not yet delivered, found by the queues' subject
	 * index, whenever that index is there. `encrypted` says a queue is
	 * protected by `encrypted()`: `forget` then destroys the subject's key
	 * even when no source is encrypted. Given at all, `forget` deletes the
	 * subject's rows in the values table, when it is there, and
	 * `verifyForgotten` reports each one a message owns (`messageOwner`) as
	 * a message, with the state `kept`, even when no source keeps values
	 * apart.
	 */
	readonly queues?:
		| {
				/** The queue table; `effect_queue` by default. */
				readonly tableName?: string | undefined;
				readonly encrypted?: boolean | undefined;
		  }
		| undefined;
}

/**
 * The ledger of erasure requests: a subject's id and its dates. A request a
 * minimum deferred holds the date it waits for in `deferred_until`, and one
 * that asked for a scrub holds `scrub`, both added to a ledger made before.
 */
export const makePgErasureLedgerSql = (
	table: string = DEFAULT_LEDGER_TABLE,
): ReadonlyArray<string> => {
	const bare = table.split(".").at(-1) ?? table;

	return [
		`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(table)} (
			subject text PRIMARY KEY,
			requested_at timestamptz NOT NULL,
			forgotten_at timestamptz,
			deferred_until timestamptz,
			scrub boolean NOT NULL DEFAULT false
		)`,
		`ALTER TABLE ${quoteIdentifier(table)}
			ADD COLUMN IF NOT EXISTS deferred_until timestamptz`,
		`ALTER TABLE ${quoteIdentifier(table)}
			ADD COLUMN IF NOT EXISTS scrub boolean NOT NULL DEFAULT false`,
		`CREATE INDEX IF NOT EXISTS ${quoteIdentifier(`${bare}_open`)}
			ON ${quoteIdentifier(table)} (requested_at)
			WHERE forgotten_at IS NULL`,
		`CREATE INDEX IF NOT EXISTS ${quoteIdentifier(`${bare}_deferred`)}
			ON ${quoteIdentifier(table)} (deferred_until, subject)
			WHERE forgotten_at IS NULL AND deferred_until IS NOT NULL`,
	];
};

/** Where an events table records that its subject index covers it. */
export const subjectsCoverageTableName = (eventsTable: string): string =>
	derivedName(eventsTable, "_subjects_coverage");

/**
 * One row per source the subject index covers: its aggregate type, the
 * fingerprint of the declarations it was swept under, and the position it
 * was swept through, from which the next install sweeps on.
 */
export const makePgSubjectsCoverageSql = (
	eventsTable: string = DEFAULT_EVENTS_TABLE,
): ReadonlyArray<string> => [
	`CREATE TABLE IF NOT EXISTS ${quoteIdentifier(subjectsCoverageTableName(eventsTable))} (
		aggregate_type text NOT NULL,
		fingerprint text NOT NULL,
		swept_through bigint NOT NULL,
		covered_at timestamptz NOT NULL DEFAULT now(),
		PRIMARY KEY (aggregate_type, fingerprint)
	)`,
];

const BACKFILL_PAGE = 500;

interface CoverageRow {
	readonly aggregate_type: string;
	readonly fingerprint: string;
	readonly swept_through: string | number | bigint;
}

/**
 * Creates the ledger and the subject index `forget` finds a subject's events
 * and snapshots by, if they are missing, and indexes the log for every
 * declared source in `sources` — every source that writes to the log, as
 * `makePgErasure` is given them — so that `forget` takes it as covered.
 *
 * A source is covered under its declarations: one not swept before, or
 * whose declarations or schema version changed since, has every event of
 * its aggregate type indexed again by what it declares now, an event
 * written at an older schema version read through the source's upcasters
 * (one none brings up fails the install). A source covered under the same
 * declarations has what was written since its last sweep and left
 * unindexed — by a node still running without them — indexed. Each run
 * holds writers off the events table while it reads it, so no event lands
 * between the reading and the covering.
 */
export const installPgErasure = (options: {
	readonly sources: ReadonlyArray<ErasureSource>;
	readonly eventsTable?: string | undefined;
	readonly ledgerTable?: string | undefined;
	readonly restrictionsTable?: string | undefined;
	readonly holdsTable?: string | undefined;
	/** Where a scrub records each change; `event_rewrites` by default. */
	readonly rewritesTable?: string | undefined;
}): Effect.Effect<void, DataError, SqlClient> =>
	Effect.gen(function* () {
		const sql = (yield* SqlClient).withoutTransforms();
		const eventsTableName = options.eventsTable ?? DEFAULT_EVENTS_TABLE;
		const subjectsTable = subjectsTableName(eventsTableName);
		const coverageTable = subjectsCoverageTableName(eventsTableName);
		const events = sql(eventsTableName);
		const index = sql(subjectsTable);
		const coverage = sql(coverageTable);
		const expected = coverageOf(options.sources);

		const literal = (name: string) =>
			sql.literal(`'${quoteIdentifier(name).replaceAll("'", "''")}'`);

		const statements = [
			...makePgEventSubjectsTableSql(eventsTableName),
			...makePgSubjectsCoverageSql(eventsTableName),
			...makePgErasureLedgerSql(options.ledgerTable),
			...makePgSubjectRestrictionsTableSql(options.restrictionsTable),
			...makePgRetentionHoldsTableSql(options.holdsTable),
			...makePgEventRewritesSql(options.rewritesTable),
		];

		const sweep = (
			source: ErasureSource,
			from: number,
			onlyUnindexed: boolean,
		) =>
			Effect.gen(function* () {
				let after = from;

				const unindexed = onlyUnindexed
					? sql`AND NOT EXISTS (SELECT 1 FROM ${index} AS x WHERE x.event_id = e.event_id)`
					: sql``;

				for (;;) {
					const rows = yield* sql<{
						readonly global_seq: string | number | bigint;
						readonly event_id: string;
						readonly aggregate_id: string;
						readonly event_type: string;
						readonly schema_version: number;
						readonly payload: string;
					}>`
						SELECT e.global_seq, e.event_id::text AS event_id, e.aggregate_id,
							e.event_type, e.schema_version, e.payload::text AS payload
						FROM ${events} AS e
						WHERE e.aggregate_type = ${source.aggregateType}
							AND e.global_seq > ${after}
							${unindexed}
						ORDER BY e.global_seq
						LIMIT ${BACKFILL_PAGE}
					`;

					if (rows.length === 0) return;

					const indexed: Array<{
						readonly event_id: string;
						readonly subject: string;
						readonly paths: ReadonlyArray<string>;
					}> = [];

					for (const row of rows) {
						const subjects = yield* Effect.fromResult(
							storedEventSubjects(source, {
								eventType: row.event_type,
								schemaVersion: Number(row.schema_version),
								payload: JSON.parse(row.payload) as Schema.Json,
								aggregateId: row.aggregate_id,
							}),
						);

						for (const entry of subjects) {
							indexed.push({
								event_id: row.event_id,
								subject: entry.subject,
								paths: entry.paths,
							});
						}
					}

					if (indexed.length > 0) {
						yield* sql`
							INSERT INTO ${index} (event_id, subject, paths)
							SELECT r.event_id, r.subject, r.paths
							FROM jsonb_to_recordset(${JSON.stringify(indexed)}::text::jsonb)
								AS r(event_id uuid, subject text, paths jsonb)
							ON CONFLICT (event_id, subject) DO UPDATE SET paths = excluded.paths
						`;
					}

					after = toSafeInteger(rows.at(-1)!.global_seq, "global_seq");
				}
			});

		const backfill = Effect.gen(function* () {
			for (const statement of statements) yield* sql.unsafe(statement);

			const [table] = yield* sql<{ readonly present: boolean }>`
				SELECT to_regclass(${literal(eventsTableName)}) IS NOT NULL AS present
			`;

			const present = table?.present === true;

			// Writers wait until the coverage commits: one already writing is
			// waited for and read, one after indexes its own events.
			if (present) yield* sql`LOCK TABLE ${events} IN SHARE MODE`;

			const through = present
				? toSafeInteger(
						(yield* sql<{ readonly seq: string | number | bigint }>`
							SELECT coalesce(max(global_seq), 0) AS seq FROM ${events}
						`)[0]!.seq,
						"global_seq",
					)
				: 0;

			const recorded = yield* sql<CoverageRow>`
				SELECT aggregate_type, fingerprint, swept_through FROM ${coverage}
			`;

			for (const { source, fingerprint } of expected) {
				const row = recorded.find(
					(entry) =>
						entry.aggregate_type === source.aggregateType &&
						entry.fingerprint === fingerprint,
				);

				if (present) {
					yield* row === undefined
						? sweep(source, 0, false)
						: sweep(
								source,
								toSafeInteger(row.swept_through, "swept_through"),
								true,
							);
				}

				yield* sql`
					INSERT INTO ${coverage} (aggregate_type, fingerprint, swept_through)
					VALUES (${source.aggregateType}, ${fingerprint}, ${through})
					ON CONFLICT (aggregate_type, fingerprint)
					DO UPDATE SET swept_through = excluded.swept_through, covered_at = now()
				`;
			}
		});

		yield* withSchemaLock(backfill).pipe(
			Effect.mapError((error) =>
				storageError("Failed to install the erasure", error),
			),
		);
	});

interface LedgerRow {
	readonly subject: string;
	readonly requested_at: Date | string;
	readonly forgotten_at: Date | string | null;
	readonly deferred_until: Date | string | null;
	readonly scrub: boolean;
}

/** What the inline projections need, beside the client this service has. */
export type InlineProjectionServices<P> =
	P extends Projection<any, infer R, any> ? Exclude<R, SqlClient> : never;

/** Postgres erasure, adding in-place correction for kept-apart sources. */
export interface PgErasure<R = never> extends Erasure<R> {
	/**
	 * Replaces kept-apart values of `subject` — by category across all their
	 * events, or by one event and declared path — in one transaction, deletes
	 * the subject's snapshots, appends a `SubjectCorrected` marker to
	 * `$corrected` (never holding the value) and runs admitted inline
	 * projections. Refused for a forgotten subject or an encrypted source.
	 */
	readonly correct: (
		subject: string,
		options: CorrectOptions,
	) => Effect.Effect<Corrected, DataError, R>;
}

/** The dates the ledger is closed with: a replay's are the entry's own. */
interface LedgerDates {
	readonly requestedAt?: string | undefined;
	readonly forgottenAt?: string | undefined;
	/** A scrub asked for by the entry a replay is given. */
	readonly scrub?: boolean | undefined;
}

/**
 * Forgetting, the ledger and the evidence on Postgres.
 *
 * `forget` takes the subject's key row before it writes anything: an append
 * of a protected source reads that row `FOR SHARE` in its own transaction,
 * so it either commits before the marker or waits and reads the key
 * destroyed, failing with `SubjectForgotten` whatever key its node holds in
 * memory. That needs the keys on the same `SqlClient` as the events, and
 * `forget` in a transaction of its own: made with keys on a client of their
 * own, the erasure is refused, and `forget` inside a caller's transaction
 * fails before it writes, since that transaction could still roll the
 * erasure back after `onForgotten` was told.
 *
 * An inline projection at a version after its first reaches the marker the
 * way the bus admits it: while the version is still building, its projector
 * feeds it, and `forget` leaves it alone.
 */
export const makePgErasure = <
	P extends Projection<any, any, any> = Projection<never, never>,
>(
	options: PgErasureOptions<P>,
): Effect.Effect<
	PgErasure<InlineProjectionServices<P>>,
	DataError,
	SqlClient
> =>
	Effect.gen(function* () {
		yield* Effect.try({
			try: () => refuseUnprotectedSources(options.sources),
			catch: (error) =>
				storageError(
					error instanceof Error ? error.message : String(error),
					error,
				),
		});

		yield* warnUnretainedSources(options.sources, {
			retention: options.retention,
		}).pipe(Effect.mapError((error) => storageError(error.message, error)));

		const needsKeys =
			options.queues?.encrypted === true ||
			options.sources.some(
				(source) =>
					source.protect !== undefined &&
					!isKeptApartProtection(source.protect),
			);

		const needsValues = options.sources.some((source) =>
			isKeptApartProtection(source.protect),
		);

		// A queue may keep a message's values apart, under the message's
		// owner: forget and verifyForgotten read the values table, when it is
		// there, whenever queues are configured.
		const readsValues = needsValues || options.queues !== undefined;

		const client = yield* SqlClient;
		const sql = client.withoutTransforms();
		const keysOption = yield* Effect.serviceOption(SubjectKeys);
		const keyStoreOption = yield* Effect.serviceOption(SubjectKeyStore);
		const keptOption = yield* Effect.serviceOption(KeptValues);

		if (
			needsKeys &&
			(Option.isNone(keysOption) || Option.isNone(keyStoreOption))
		) {
			return yield* Effect.fail(
				storageError(
					"forget destroys the subject's key: an encrypted source or queue needs SubjectKeys and SubjectKeyStore in context",
					undefined,
				),
			);
		}

		if (needsValues && Option.isNone(keptOption)) {
			return yield* Effect.fail(
				storageError(
					"forget deletes the subject's kept values: a kept-apart source needs KeptValues in context (layerPgKeptValues)",
					undefined,
				),
			);
		}

		const keys = Option.isSome(keysOption)
			? keysOption.value
			: (undefined as unknown as SubjectKeys);

		const keyStore = Option.isSome(keyStoreOption)
			? keyStoreOption.value
			: (undefined as unknown as SubjectKeyStore);

		if (needsKeys && keyStore.transactionBinding !== client) {
			return yield* Effect.fail(
				storageError(
					"forget destroys the subject's key in the transaction that appends the marker: the subject keys must be stored through the erasure's own SqlClient",
					undefined,
				),
			);
		}

		const eventsTableName = options.eventsTable ?? DEFAULT_EVENTS_TABLE;
		const subjectsTable = subjectsTableName(eventsTableName);
		const coverageTable = subjectsCoverageTableName(eventsTableName);
		const keysTableName = options.keysTable ?? DEFAULT_SUBJECT_KEYS_TABLE;
		const keptValuesTableName =
			options.keptValuesTable ?? DEFAULT_KEPT_VALUES_TABLE;

		const events = sql(eventsTableName);
		const index = sql(subjectsTable);
		const coverage = sql(coverageTable);
		const keysTable = sql(keysTableName);
		const keptValues = sql(keptValuesTableName);
		const restrictionsTableName =
			options.restrictionsTable ?? DEFAULT_SUBJECT_RESTRICTIONS_TABLE;

		const restrictionsTable = sql(restrictionsTableName);
		const holdsTableName = options.holdsTable ?? DEFAULT_RETENTION_HOLDS_TABLE;
		const holdsTable = sql(holdsTableName);
		const ledger = sql(options.ledgerTable ?? DEFAULT_LEDGER_TABLE);
		const personalTagsName = personalTagsTableName(eventsTableName);
		const personalTags = sql(personalTagsName);
		const tags = sql(tagsTableName(eventsTableName));
		const tagLocks = sql(tagLocksTableName(eventsTableName));

		// A log whose tags tables predate personal tags holds none to delete.
		// A positive answer is cached; an absence is asked again.
		let personalTagsPresent = false;

		/**
		 * Deletes the subject's personal tags, their rows naming them, and the
		 * lock row of a tag no event carries any more — but not one a writer
		 * holds: that tag is in use again. Answers how many tags went.
		 */
		const deletePersonalTags = (subject: string) =>
			Effect.gen(function* () {
				if (!personalTagsPresent) {
					const [found] = yield* sql<{ readonly present: boolean }>`
						SELECT to_regclass(${literal(personalTagsName)}) IS NOT NULL AS present
					`.pipe(asDataError("Failed to look for the personal tags"));

					if (found?.present !== true) return 0;

					personalTagsPresent = true;
				}

				const deleted = yield* sql<{ readonly tag: string }>`
					WITH mine AS (
						SELECT global_seq, tag FROM ${personalTags} WHERE subject = ${subject}
					), gone AS (
						DELETE FROM ${tags} AS t USING mine AS m
						WHERE t.global_seq = m.global_seq AND t.tag = m.tag
						RETURNING t.tag
					), unmarked AS (
						DELETE FROM ${personalTags} AS p USING mine AS m
						WHERE p.global_seq = m.global_seq AND p.tag = m.tag
					)
					SELECT tag FROM gone
				`.pipe(asDataError(`Failed to delete the personal tags of ${subject}`));

				if (deleted.length === 0) return 0;

				const values = [...new Set(deleted.map((row) => row.tag))];

				yield* sql`
					DELETE FROM ${tagLocks} WHERE tag IN (
						SELECT l.tag FROM ${tagLocks} AS l
						WHERE l.tag IN (SELECT jsonb_array_elements_text(${JSON.stringify(values)}::text::jsonb))
							AND NOT EXISTS (SELECT 1 FROM ${tags} AS t WHERE t.tag = l.tag)
						FOR UPDATE SKIP LOCKED
					)
				`.pipe(asDataError(`Failed to delete the tag locks of ${subject}`));

				return deleted.length;
			});

		const snapshotsTables =
			options.snapshotsTables ?? ([DEFAULT_SNAPSHOTS_TABLE] as const);

		const codecs = snapshotCodecs(options.sources);

		const sourceOf = new Map(
			options.sources.map((source) => [source.aggregateType, source] as const),
		);

		const encryptedCategoriesByType = new Map<string, ReadonlySet<string>>();

		for (const source of options.sources) {
			if (
				source.protect === undefined ||
				isKeptApartProtection(source.protect)
			) {
				continue;
			}

			try {
				const categories = new Set(
					declaredPersonalFields(source.events, {
						subject: source.subject,
					}).map((field) => field.category),
				);

				encryptedCategoriesByType.set(source.aggregateType, categories);
			} catch {
				encryptedCategoriesByType.set(source.aggregateType, new Set());
			}
		}

		const inline = (options.projections ?? []).map((projection) => ({
			projection,
			version: projectionVersionName(projection.name, projection.version),
			handedOver: (projection.version ?? 1) > 1,
		}));

		const versions = inline.some((entry) => entry.handedOver)
			? yield* makePgProjectionVersions(options.projectionVersionsTable)
			: undefined;

		/** Versions seen live: going live is for good. */
		const live = new Set<string>();

		const literal = (name: string) =>
			sql.literal(`'${quoteIdentifier(name).replaceAll("'", "''")}'`);

		const expected = coverageOf(options.sources);

		// A positive answer is cached; an absence is asked again.
		let covered = expected.length === 0;

		const requireCoverage = Effect.suspend(() => {
			if (covered) return Effect.void;

			return sql<{ readonly present: boolean }>`
				SELECT to_regclass(${literal(subjectsTable)}) IS NOT NULL
					AND to_regclass(${literal(coverageTable)}) IS NOT NULL AS present
			`.pipe(
				Effect.flatMap((rows) =>
					rows[0]?.present === true
						? Effect.map(
								sql<CoverageRow>`
									SELECT aggregate_type, fingerprint, swept_through FROM ${coverage}
								`,
								(recorded) => uncoveredTypes(expected, recorded),
							)
						: Effect.succeed(
								expected.map((entry) => entry.source.aggregateType),
							),
				),
				asDataError("Failed to read the subject index"),
				Effect.flatMap((missing) => {
					if (missing.length > 0) {
						return Effect.fail(
							uncoveredIndex(subjectsTable, "installPgErasure", missing),
						);
					}

					covered = true;

					return Effect.void;
				}),
			);
		});

		const requireOwnTransaction = Effect.flatMap(
			Effect.serviceOption(client.transactionService),
			(outer) =>
				Option.isSome(outer)
					? Effect.fail(
							storageError(
								"forget runs in a transaction of its own, not inside another: a caller's rollback would undo an erasure already reported",
								undefined,
							),
						)
					: Effect.void,
		);

		const toRequest = (
			row: LedgerRow,
			now: number,
			heldReason?: string | undefined,
		): ErasureRequest =>
			erasureRequestOf(
				{
					subject: row.subject,
					requestedAt: new Date(row.requested_at),
					forgottenAt:
						row.forgotten_at === null ? undefined : new Date(row.forgotten_at),
					deferredUntil:
						row.deferred_until == null
							? undefined
							: new Date(row.deferred_until),
					heldReason,
					scrub: row.scrub,
				},
				now,
			);

		// The subject's aggregates, by the index, for the snapshots to go.
		const aggregatesOf = (subject: string) => sql`
			SELECT DISTINCT e.aggregate_type, e.aggregate_id
			FROM ${events} AS e
			JOIN ${index} AS x ON x.event_id = e.event_id
			WHERE x.subject = ${subject}
		`;

		interface HoldRow {
			readonly subject: string | null;
			readonly aggregate_type: string | null;
			readonly aggregate_id: string | null;
			readonly reason: string;
			readonly actor: string;
			readonly placed_at: Date | string;
		}

		// The holds table is installed beside the restrictions; a positive
		// answer is cached, an absence is asked again.
		let holdsPresentCached = false;

		const holdsPresent: Effect.Effect<boolean, DataError> = Effect.gen(
			function* () {
				if (holdsPresentCached) return true;

				const [found] = yield* sql<{ readonly present: boolean }>`
					SELECT to_regclass(${literal(holdsTableName)}) IS NOT NULL AS present
				`.pipe(asDataError("Failed to look for the retention holds"));

				if (found?.present === true) {
					holdsPresentCached = true;

					return true;
				}

				return false;
			},
		);

		// Hold a relation lock through the operation so a concurrent DROP cannot
		// invalidate the decision. A savepoint confines an absent table error.
		const keptValuesPresent: Effect.Effect<boolean, DataError> = Effect.gen(
			function* () {
				if (!readsValues) return false;

				const present = yield* sql
					.withTransaction(
						sql`LOCK TABLE ${keptValues} IN ACCESS SHARE MODE`.pipe(
							Effect.as(true),
						),
					)
					.pipe(
						Effect.catch((error) => {
							const cause = error.reason.cause as
								| { code?: string; errno?: string }
								| undefined;

							if (cause?.code === "42P01" || cause?.errno === "42P01") {
								return Effect.succeed(false);
							}

							return Effect.fail(error);
						}),
						asDataError("Failed to lock the kept values table"),
					);

				if (!present && needsValues) {
					return yield* Effect.fail(
						storageError(
							`The kept values table ${keptValuesTableName} is missing: create it with installPgKeptValues()`,
							undefined,
						),
					);
				}

				return present;
			},
		);

		const findSubjectHold = (subject: string) =>
			sql<HoldRow>`
				SELECT subject, aggregate_type, aggregate_id, reason, actor, placed_at
				FROM ${holdsTable}
				WHERE subject = ${subject}
			`.pipe(asDataError(`Failed to read the hold of ${subject}`));

		const findAggregateHold = (aggregateType: string, aggregateId: string) =>
			sql<HoldRow>`
				SELECT subject, aggregate_type, aggregate_id, reason, actor, placed_at
				FROM ${holdsTable}
				WHERE aggregate_type = ${aggregateType} AND aggregate_id = ${aggregateId}
			`.pipe(
				asDataError(
					`Failed to read the hold of ${aggregateType}/${aggregateId}`,
				),
			);

		/**
		 * The standing hold's reason over the subject: its own hold, or one
		 * over an aggregate the subject index names for it. A forgotten
		 * subject is never held. Best-effort outside a transaction; the
		 * guarded operations check again under the subject's lock.
		 */
		const heldReasonOf = (
			subject: string,
		): Effect.Effect<string | undefined, DataError> =>
			Effect.gen(function* () {
				if (!(yield* holdsPresent)) return undefined;

				const [direct] = yield* findSubjectHold(subject);

				if (direct !== undefined) return direct.reason;

				const [indexed] = yield* sql<{ readonly present: boolean }>`
					SELECT to_regclass(${literal(subjectsTable)}) IS NOT NULL AS present
				`.pipe(asDataError("Failed to look for the subject index"));

				if (indexed?.present !== true) return undefined;

				const aggregates = (yield* aggregatesOf(subject).pipe(
					asDataError(`Failed to read the aggregates of ${subject}`),
				)) as ReadonlyArray<{
					readonly aggregate_type: string;
					readonly aggregate_id: string;
				}>;

				for (const aggregate of aggregates) {
					const [hold] = yield* findAggregateHold(
						aggregate.aggregate_type,
						aggregate.aggregate_id,
					);

					if (hold !== undefined) return hold.reason;
				}

				return undefined;
			});

		const isSubjectHeld = (
			subject: string,
		): Effect.Effect<boolean, DataError> =>
			Effect.map(heldReasonOf(subject), (reason) => reason !== undefined);

		const isAggregateHeld = (
			aggregateType: string,
			aggregateId: string,
		): Effect.Effect<boolean, DataError> =>
			Effect.gen(function* () {
				if (!(yield* holdsPresent)) return false;

				const [hold] = yield* findAggregateHold(aggregateType, aggregateId);

				return hold !== undefined;
			});

		const findHold = (target: HoldTarget) =>
			"subject" in target
				? findSubjectHold(target.subject)
				: findAggregateHold(target.aggregate[0], target.aggregate[1]);

		/** The inline projections this transaction feeds, admitted before it writes. */
		const admitted = Effect.gen(function* () {
			const applying: Array<P> = [];

			for (const entry of inline) {
				if (!entry.handedOver || live.has(entry.version)) {
					applying.push(entry.projection);

					continue;
				}

				if (yield* versions!.admit(entry.version)) {
					live.add(entry.version);
					applying.push(entry.projection);
				}
			}

			return applying;
		});

		const readSubjectStream = (subject: string) =>
			Effect.gen(function* () {
				const rows = yield* sql<{
					readonly version: number;
					readonly event_type: string;
					readonly schema_version: number;
					readonly payload: string;
				}>`
					SELECT version, event_type, schema_version, payload::text AS payload
					FROM ${events}
					WHERE aggregate_type = ${forgottenStream} AND aggregate_id = ${subject}
					ORDER BY version
				`.pipe(asDataError(`Failed to read the markers of ${subject}`));

				let forgotten = false;
				let lastVersion = 0;

				for (const row of rows) {
					const candidate = {
						aggregateType: forgottenStream,
						aggregateId: subject,
						version: Number(row.version),
						eventType: row.event_type,
						schemaVersion: Number(row.schema_version),
						payload: JSON.parse(row.payload) as unknown,
					};

					if (!isSubjectMarker(candidate, subject)) {
						return yield* Effect.fail(
							storageError(
								`The stream ${forgottenStream}/${subject} holds an event that is not the framework's marker: forget will not take it for one`,
								undefined,
							),
						);
					}

					if (isForgottenMarker(candidate, subject)) forgotten = true;

					lastVersion = Math.max(lastVersion, candidate.version);
				}

				return { forgotten, nextVersion: lastVersion + 1 };
			});

		const appendSubjectMarker = (
			subject: string,
			version: number,
			eventType:
				| "SubjectForgotten"
				| "SubjectRestricted"
				| "SubjectRestrictionLifted"
				| "SubjectHoldPlaced"
				| "SubjectHoldReleased",
			payload: Schema.Json,
			actor: string,
		) =>
			Effect.gen(function* () {
				const eventId = crypto.randomUUID();
				const occurredAt = new Date(yield* Clock.currentTimeMillis);

				const metadata = makeEventMetadata({
					correlationId: crypto.randomUUID(),
					causationId: null,
					actor,
				});

				const rows = yield* sql<{
					readonly global_seq: string | number | bigint;
				}>`
					INSERT INTO ${events}
						(event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
					VALUES (${eventId}::uuid, ${forgottenStream}, ${subject}, ${version}, ${eventType}, 1,
						${JSON.stringify(payload)}::text::jsonb, ${JSON.stringify(metadata)}::text::jsonb,
						${occurredAt.toISOString()}::timestamptz)
					RETURNING global_seq
				`.pipe(asDataError(`Failed to append the marker of ${subject}`));

				return {
					globalSeq: toSafeInteger(rows[0]!.global_seq, "global_seq"),
					eventId,
					aggregateType: forgottenStream,
					aggregateId: subject,
					version,
					eventType,
					schemaVersion: 1,
					payload,
					metadata: metadata as unknown as Schema.Json,
					occurredAt,
				} satisfies StoredEvent;
			});

		const appendMarker = (
			subject: string,
			version: number,
			forgetOptions: ForgetOptions,
		) =>
			appendSubjectMarker(
				subject,
				version,
				"SubjectForgotten",
				forgottenMarker(subject, forgetOptions),
				forgetOptions.actor,
			);

		const forgetOnce = (
			subject: string,
			forgetOptions: ForgetOptions,
			dates: LedgerDates,
		) =>
			Effect.gen(function* () {
				yield* requireOwnTransaction;

				return yield* transactional(
					sql,
					`Failed to forget ${subject}`,
				)(
					Effect.gen(function* () {
						yield* requireCoverage;

						// Before anything is written: a version going live
						// waits for this transaction, or this one for it.
						const applying = yield* admitted;

						if (readsValues) {
							// The subject's turn, exclusively: an append holds
							// it shared and commits before the marker, and one
							// after reads the marker and is refused. The rows
							// go in the same transaction as the marker.
							yield* sql`
								SELECT pg_advisory_xact_lock(hashtext('kept-subject'), hashtext(${subject}))
							`.pipe(
								asDataError(`Failed to lock the kept values of ${subject}`),
							);
						}

						// Serialize lifecycle transitions for this subject even before a key exists.
						yield* sql`SELECT pg_advisory_xact_lock(hashtext(${`${forgottenStream}/${subject}`}))`.pipe(
							asDataError(`Failed to lock lifecycle of ${subject}`),
						);

						// A hold stops every guarded change before its first
						// write: `placeHold` takes this same lock in its own
						// transaction, so one committed before this check is
						// seen here, and one after waits for this commit.
						const held = yield* heldReasonOf(subject);

						if (held !== undefined) {
							return yield* Effect.fail(onHold({ subject, reason: held }));
						}

						// Every row of the subject: an event's, a snapshot's, or
						// a message's.
						if (yield* keptValuesPresent) {
							yield* sql`
								DELETE FROM ${keptValues} WHERE subject = ${subject}
							`.pipe(
								asDataError(`Failed to delete the kept values of ${subject}`),
							);
						}

						if (needsKeys) {
							const [keysPresent] = yield* sql<{ readonly present: boolean }>`
								SELECT to_regclass(${literal(keysTableName)}) IS NOT NULL AS present
							`.pipe(asDataError("Failed to look for the subject keys"));

							if (keysPresent?.present !== true) {
								return yield* Effect.fail(
									storageError(
										`The subject keys table ${keysTableName} is missing: create it with installPgSubjectKeys()`,
										undefined,
									),
								);
							}

							// The key row first, before anything is written: an
							// append holding it commits before the marker, and one
							// after reads it destroyed.
							yield* sql`
								SELECT version FROM ${keysTable}
								WHERE subject = ${subject} AND version = 1
								FOR UPDATE
							`.pipe(asDataError(`Failed to lock the key of ${subject}`));

							yield* keys.destroy(subject);
						}

						yield* sql`
							DELETE FROM ${restrictionsTable} WHERE subject = ${subject}
						`.pipe(
							asDataError(`Failed to clear the restriction of ${subject}`),
						);

						const tagsDeleted = yield* deletePersonalTags(subject);

						// After the key row: a publish holding it commits its
						// message first, and one after it is refused.
						const messages = yield* deletePgMessagesOf(subject, {
							tableName: options.queues?.tableName,
						}).pipe(
							Effect.provideService(SqlClient, client),
							asDataError(`Failed to delete the messages of ${subject}`),
						);

						// A message goes whole: the rows it keeps for its
						// other subjects go with it.
						if (messages.length > 0 && (yield* keptValuesPresent)) {
							const owners = messages.map((message) =>
								messageOwner(message.queue, message.id),
							);

							yield* sql`
								DELETE FROM ${keptValues}
								WHERE owner IN (
									SELECT jsonb_array_elements_text(${JSON.stringify(owners)}::text::jsonb)
								)
							`.pipe(
								asDataError(
									`Failed to delete the values of ${subject}'s messages`,
								),
							);
						}

						const stream = yield* readSubjectStream(subject);
						const appended = !stream.forgotten;

						if (appended) {
							const stored = yield* appendMarker(
								subject,
								stream.nextVersion,
								forgetOptions,
							);

							// The bus never sees the marker: its inline
							// projections reach it here, in the same transaction.
							for (const projection of applying) {
								yield* inlineForgetFailed(
									projection.name,
									subject,
								)(applyProjection(projection, stored));
							}
						}

						let snapshotsDeleted = 0;

						for (const table of snapshotsTables) {
							const deleted = yield* sql`
								DELETE FROM ${sql(table)} AS s
								USING (${aggregatesOf(subject)}) AS a
								WHERE s.aggregate_type = a.aggregate_type
									AND s.aggregate_id = a.aggregate_id
								RETURNING s.aggregate_id
							`.pipe(
								asDataError(`Failed to delete the snapshots of ${subject}`),
							);

							snapshotsDeleted += deleted.length;
						}

						const nowMillis = yield* Clock.currentTimeMillis;
						const now = new Date(nowMillis).toISOString();

						// The earlier date wins: a second forget keeps the
						// first, and a replay brings back the entry's own.
						const rows = yield* sql<LedgerRow>`
							INSERT INTO ${ledger} AS l (subject, requested_at, forgotten_at, scrub)
							VALUES (${subject}, ${dates.requestedAt ?? dates.forgottenAt ?? now}::timestamptz,
								${dates.forgottenAt ?? now}::timestamptz,
								${forgetOptions.scrub === true || dates.scrub === true})
							ON CONFLICT (subject) DO UPDATE
							SET requested_at = least(l.requested_at, excluded.requested_at),
								forgotten_at = coalesce(least(l.forgotten_at, excluded.forgotten_at), excluded.forgotten_at),
								scrub = l.scrub OR excluded.scrub
							RETURNING subject, requested_at, forgotten_at, deferred_until, scrub
						`.pipe(asDataError(`Failed to close the request of ${subject}`));

						const request = toRequest(rows[0]!, nowMillis);

						return {
							forgotten: {
								status: "forgotten",
								subject,
								forgottenAt: request.forgottenAt ?? now,
								appended,
								snapshotsDeleted,
								tagsDeleted,
							} satisfies Forgotten,
							request,
						};
					}),
				);
			});

		const scrubs = scrubCoverage(options.sources, options.retention);

		/**
		 * Overwrites, in batches of their own after the forget committed,
		 * every value sealed under the subject's keys in the events the index
		 * names: see `ForgetOptions.scrub`. Started again, it resumes where it
		 * stopped. Answers how many events it has overwritten.
		 */
		const scrub = (subject: string, forgetOptions: ForgetOptions) =>
			Effect.gen(function* () {
				// Nothing is sealed under a subject key without keys.
				if (!needsKeys) return 0;

				const keyIds = new Set(
					(yield* keyStore.versions(subject)).map((row) => row.keyId),
				);

				const named = yield* sql<{ readonly event_id: string }>`
					SELECT event_id::text AS event_id FROM ${index}
					WHERE subject = ${subject}
				`.pipe(asDataError(`Failed to read the events of ${subject}`));

				const result = yield* rewritePgEvents({
					eventsTable: eventsTableName,
					rewritesTable: options.rewritesTable,
					select: { eventIds: named.map((row) => row.event_id) },
					run: scrubRunName(subject),
					reason: forgetOptions.reason,
					actor: forgetOptions.actor,
					batchSize: options.scrubBatchSize,
					transform: (event) =>
						scrubs(event.aggregateType)
							? scrubPayload(event.payload, keyIds)
							: undefined,
				}).pipe(Effect.provideService(SqlClient, client));

				return result.rewritten;
			});

		const forgetWith = (
			subject: string,
			forgetOptions: ForgetOptions,
			dates: LedgerDates,
		) =>
			Effect.gen(function* () {
				const scrubDefault = yield* Effect.map(
					Effect.serviceOption(PrivacySettings),
					(option) =>
						Option.isSome(option) ? option.value.scrubDefault() : false,
				);

				const withScrub = {
					...forgetOptions,
					scrub: forgetOptions.scrub ?? scrubDefault,
				};

				const { forgotten, request } = yield* forgetOnce(
					subject,
					withScrub,
					dates,
				);

				// Committed: the transaction above was this one's own.
				if (options.onForgotten !== undefined) {
					yield* options.onForgotten(request);
				}

				if (request.scrub !== true) return forgotten;

				return {
					...forgotten,
					scrubbed: yield* scrub(subject, withScrub),
				} satisfies Forgotten;
			}) as Effect.Effect<Forgotten, DataError, InlineProjectionServices<P>>;

		const requestErasure: Erasure["requestErasure"] = (
			subject,
			requestOptions,
		) =>
			Effect.gen(function* () {
				const now = yield* Clock.currentTimeMillis;
				const receivedAt = (
					requestOptions?.receivedAt ?? new Date(now)
				).toISOString();

				const rows = yield* sql<LedgerRow>`
					INSERT INTO ${ledger} AS l (subject, requested_at)
					VALUES (${subject}, ${receivedAt}::timestamptz)
					ON CONFLICT (subject) DO UPDATE SET subject = l.subject
					RETURNING subject, requested_at, forgotten_at, deferred_until, scrub
				`.pipe(asDataError(`Failed to record the request of ${subject}`));

				return toRequest(rows[0]!, now, yield* heldReasonOf(subject));
			});

		const erasureRequests: Erasure["erasureRequests"] = (listOptions) =>
			Effect.gen(function* () {
				const now = yield* Clock.currentTimeMillis;
				const status = listOptions?.status ?? "all";

				// Held is derived from the holds table, not stored: every
				// unforgotten row is read, marked, and then filtered.
				const where =
					status === "met" || status === "done"
						? sql`WHERE forgotten_at IS NOT NULL`
						: status === "all"
							? sql``
							: sql`WHERE forgotten_at IS NULL`;

				const rows = yield* sql<LedgerRow>`
					SELECT subject, requested_at, forgotten_at, deferred_until, scrub FROM ${ledger}
					${where}
					ORDER BY requested_at, subject
				`.pipe(asDataError("Failed to read the erasure requests"));

				const entries: Array<ErasureRequest> = [];

				for (const row of rows) {
					const held =
						row.forgotten_at === null
							? yield* heldReasonOf(row.subject)
							: undefined;

					const entry = toRequest(row, now, held);

					if (
						status === "all" ||
						status === entry.status ||
						(status === "met" && entry.status === "done")
					) {
						entries.push(entry);
					}
				}

				return entries;
			});

		const verifyForgotten: Erasure["verifyForgotten"] = (subject) =>
			transactional(
				sql,
				`Failed to verify ${subject}`,
			)(
				Effect.gen(function* () {
					yield* requireCoverage;

					const now = yield* Clock.currentTimeMillis;

					const indexed = yield* sql<{
						readonly event_id: string;
						readonly aggregate_type: string;
						readonly aggregate_id: string;
						readonly event_type: string;
						readonly schema_version: number;
						readonly payload: string;
						readonly paths: string;
					}>`
					SELECT e.event_id::text AS event_id, e.aggregate_type, e.aggregate_id,
						e.event_type, e.schema_version, e.payload::text AS payload,
						x.paths::text AS paths
					FROM ${events} AS e
					JOIN ${index} AS x ON x.event_id = e.event_id
					WHERE x.subject = ${subject}
					ORDER BY e.transaction_id, e.global_seq
				`.pipe(asDataError(`Failed to read the events of ${subject}`));

					const evidence = needsKeys
						? {
								keyIds: new Set(
									(yield* keyStore.versions(subject)).map((row) => row.keyId),
								),
								destroyed: (yield* keys.status(subject)).state !== "active",
							}
						: { keyIds: new Set<string>(), destroyed: true };

					const entry = yield* sql<LedgerRow>`
					SELECT subject, requested_at, forgotten_at, deferred_until, scrub FROM ${ledger}
					WHERE subject = ${subject}
				`.pipe(asDataError(`Failed to read the request of ${subject}`));

					const scrubbed = entry[0]?.scrub === true;
					const remaining: Array<ErasureRemainder> = [];

					for (const row of indexed) {
						const source = sourceOf.get(row.aggregate_type);

						// Kept-apart events hold references, not sealed values: what
						// remains of them is the values table, read below.
						if (source !== undefined && isKeptApartProtection(source.protect)) {
							continue;
						}

						const reason = storedEventRemainder(
							source,
							{
								eventType: row.event_type,
								schemaVersion: Number(row.schema_version),
								payload: JSON.parse(row.payload) as Schema.Json,
							},
							JSON.parse(row.paths) as ReadonlyArray<string>,
							{
								...evidence,
								scrubbed: scrubbed && scrubs(row.aggregate_type),
							},
						);

						if (reason !== undefined) {
							remaining.push({
								kind: "event",
								eventId: row.event_id,
								aggregate: [row.aggregate_type, row.aggregate_id] as const,
								reason,
							});
						}
					}

					for (const table of snapshotsTables) {
						const rows = yield* sql<{
							readonly aggregate_type: string;
							readonly aggregate_id: string;
							readonly payload: string;
						}>`
						SELECT s.aggregate_type, s.aggregate_id, s.payload::text AS payload
						FROM ${sql(table)} AS s
						JOIN (${aggregatesOf(subject)}) AS a
							ON s.aggregate_type = a.aggregate_type
							AND s.aggregate_id = a.aggregate_id
						ORDER BY s.aggregate_type, s.aggregate_id
					`.pipe(asDataError(`Failed to read the snapshots of ${subject}`));

						for (const row of rows) {
							const source = sourceOf.get(row.aggregate_type);

							if (
								source !== undefined &&
								isKeptApartProtection(source.protect)
							) {
								continue;
							}

							const reason = snapshotRemainder(
								JSON.parse(row.payload) as Schema.Json,
								row.aggregate_id,
								subject,
								codecs.get(row.aggregate_type),
								evidence,
							);

							if (reason !== undefined) {
								remaining.push({
									kind: "snapshot",
									table,
									aggregate: [row.aggregate_type, row.aggregate_id] as const,
									reason,
								});
							}
						}
					}

					// A kept-apart event whose subject still has rows, and a values
					// row left for a forgotten subject: each row is a remainder,
					// by owner — an event's, a snapshot's, or a message's.
					if (readsValues) {
						const valueRows = yield* sql
							.withTransaction(
								sql<{
									readonly owner: string;
									readonly aggregate_type: string;
									readonly aggregate_id: string;
								}>`
							SELECT owner, aggregate_type, aggregate_id FROM ${keptValues}
							WHERE subject = ${subject}
							ORDER BY owner
						`,
							)
							.pipe(
								Effect.catch((error) => {
									const cause = error.reason.cause as
										| { code?: string; errno?: string }
										| undefined;

									if (cause?.code === "42P01" || cause?.errno === "42P01") {
										return Effect.succeed(undefined);
									}

									return Effect.fail(error);
								}),
								asDataError(`Failed to read the kept values of ${subject}`),
							);

						if (valueRows === undefined && needsValues) {
							return yield* Effect.fail(
								storageError(
									`The kept values table ${keptValuesTableName} is missing: create it with installPgKeptValues()`,
									undefined,
								),
							);
						}

						for (const row of valueRows ?? []) {
							const message = parseMessageOwner(row.owner);

							if (message !== undefined) {
								remaining.push({
									kind: "message",
									queue: message.queue,
									id: message.id,
									state: "kept",
									reason: "readable",
								});
							} else if (row.owner.startsWith("snapshot:")) {
								remaining.push({
									kind: "snapshot",
									table: keptValuesTableName,
									aggregate: [row.aggregate_type, row.aggregate_id] as const,
									reason: "readable",
								});
							} else {
								remaining.push({
									kind: "event",
									eventId: row.owner,
									aggregate: [row.aggregate_type, row.aggregate_id] as const,
									reason: "readable",
								});
							}
						}
					}

					const messages = yield* pgPendingMessagesOf(subject, {
						tableName: options.queues?.tableName,
					}).pipe(
						Effect.provideService(SqlClient, client),
						asDataError(`Failed to read the messages of ${subject}`),
					);

					for (const message of messages) {
						remaining.push({
							kind: "message",
							queue: message.queue,
							id: message.id,
							state: message.state,
							reason: evidence.destroyed ? "sealed" : "key-alive",
						});
					}

					const held =
						entry[0] === undefined || entry[0].forgotten_at !== null
							? undefined
							: yield* heldReasonOf(subject);

					return {
						subject,
						remaining,
						request:
							entry[0] === undefined
								? undefined
								: toRequest(entry[0], now, held),
					};
				}),
			);

		const reapplyErasures: Erasure<
			InlineProjectionServices<P>
		>["reapplyErasures"] = (entries, reapplyOptions) =>
			Effect.gen(function* () {
				let appended = 0;

				for (const entry of entries as Iterable<ErasureLedgerEntry>) {
					const forgotten = yield* forgetWith(
						entry.subject,
						reapplyOptions ?? reapplyReason,
						{
							requestedAt: entry.requestedAt,
							forgottenAt: entry.forgottenAt,
							scrub: entry.scrub,
						},
					);

					if (forgotten.appended) appended += 1;
				}

				return appended;
			});

		const isSubjectForgottenInTx = (subject: string) =>
			Effect.gen(function* () {
				const now = yield* Clock.currentTimeMillis;
				const keyStatus = yield* keys.status(subject);

				if (keyStatus.state === "destroyed") return true;

				if (
					keyStatus.state === "active" &&
					keyStatus.expiresAt !== undefined &&
					keyStatus.expiresAt <= now
				) {
					return true;
				}

				return false;
			});

		const restrict: Erasure<InlineProjectionServices<P>>["restrict"] = (
			subject,
			restrictOptions: RestrictionOptions,
		) =>
			transactional(
				sql,
				`Failed to restrict ${subject}`,
			)(
				Effect.gen(function* () {
					const applying = yield* admitted;

					yield* sql`SELECT pg_advisory_xact_lock(hashtext(${`${forgottenStream}/${subject}`}))`.pipe(
						asDataError(`Failed to lock lifecycle of ${subject}`),
					);

					// A kept-apart-only erasure has no key row: the marker
					// stream below answers for a forgotten subject.
					if (needsKeys) {
						yield* sql`
							SELECT version FROM ${keysTable}
							WHERE subject = ${subject} AND version = 1
							FOR UPDATE
						`.pipe(asDataError(`Failed to lock the key of ${subject}`));
					}

					const stream = yield* readSubjectStream(subject);

					if (
						stream.forgotten ||
						(needsKeys && (yield* isSubjectForgottenInTx(subject)))
					) {
						return yield* Effect.fail(
							subjectForgotten(forgottenStream, subject),
						);
					}

					const now = new Date(yield* Clock.currentTimeMillis).toISOString();

					const inserted = yield* sql<{
						readonly restricted_at: Date | string;
					}>`
						INSERT INTO ${restrictionsTable} (subject, restricted_at, reason, actor)
						VALUES (${subject}, ${now}::timestamptz, ${restrictOptions.reason}, ${restrictOptions.actor})
						ON CONFLICT (subject) DO NOTHING
						RETURNING restricted_at
					`.pipe(asDataError(`Failed to restrict ${subject}`));

					if (inserted.length === 0) {
						const existing = yield* sql<{
							readonly restricted_at: Date | string;
						}>`
							SELECT restricted_at FROM ${restrictionsTable}
							WHERE subject = ${subject}
						`.pipe(asDataError(`Failed to read the restriction of ${subject}`));

						return {
							subject,
							restrictedAt:
								existing[0] === undefined
									? now
									: new Date(existing[0].restricted_at).toISOString(),
							appended: false,
						} satisfies Restricted;
					}

					const stored = yield* appendSubjectMarker(
						subject,
						stream.nextVersion,
						"SubjectRestricted",
						restrictedMarker(subject, restrictOptions),
						restrictOptions.actor,
					);

					for (const projection of applying) {
						yield* inlineForgetFailed(
							projection.name,
							subject,
						)(applyProjection(projection, stored));
					}

					return {
						subject,
						restrictedAt: new Date(inserted[0]!.restricted_at).toISOString(),
						appended: true,
					} satisfies Restricted;
				}),
			);

		const liftRestriction: Erasure<
			InlineProjectionServices<P>
		>["liftRestriction"] = (subject, liftOptions: RestrictionOptions) =>
			transactional(
				sql,
				`Failed to lift the restriction of ${subject}`,
			)(
				Effect.gen(function* () {
					const applying = yield* admitted;

					yield* sql`SELECT pg_advisory_xact_lock(hashtext(${`${forgottenStream}/${subject}`}))`.pipe(
						asDataError(`Failed to lock lifecycle of ${subject}`),
					);

					if (needsKeys) {
						yield* sql`
							SELECT version FROM ${keysTable}
							WHERE subject = ${subject} AND version = 1
							FOR UPDATE
						`.pipe(asDataError(`Failed to lock the key of ${subject}`));
					}

					const stream = yield* readSubjectStream(subject);

					if (
						stream.forgotten ||
						(needsKeys && (yield* isSubjectForgottenInTx(subject)))
					) {
						return yield* Effect.fail(
							subjectForgotten(forgottenStream, subject),
						);
					}

					const now = new Date(yield* Clock.currentTimeMillis).toISOString();

					const deleted = yield* sql<{ readonly subject: string }>`
						DELETE FROM ${restrictionsTable}
						WHERE subject = ${subject}
						RETURNING subject
					`.pipe(asDataError(`Failed to lift the restriction of ${subject}`));

					if (deleted.length === 0) {
						return {
							subject,
							liftedAt: now,
							appended: false,
						} satisfies RestrictionLifted;
					}

					const stored = yield* appendSubjectMarker(
						subject,
						stream.nextVersion,
						"SubjectRestrictionLifted",
						restrictionLiftedMarker(subject, liftOptions),
						liftOptions.actor,
					);

					for (const projection of applying) {
						yield* inlineForgetFailed(
							projection.name,
							subject,
						)(applyProjection(projection, stored));
					}

					return {
						subject,
						liftedAt: stored.occurredAt.toISOString(),
						appended: true,
					} satisfies RestrictionLifted;
				}),
			);

		const subjectStatus: Erasure<
			InlineProjectionServices<P>
		>["subjectStatus"] = (subject) =>
			Effect.gen(function* (): Effect.fn.Return<SubjectStatus, DataError> {
				// With no key row the marker stream answers instead.
				if (needsKeys) {
					if (yield* isSubjectForgottenInTx(subject)) return "forgotten";
				} else if ((yield* readSubjectStream(subject)).forgotten) {
					return "forgotten";
				}

				const restricted = yield* sql<{ readonly subject: string }>`
					SELECT subject FROM ${restrictionsTable}
					WHERE subject = ${subject}
				`.pipe(asDataError(`Failed to read the restriction of ${subject}`));

				return restricted.length > 0 ? "restricted" : "active";
			});

		const appendCorrectedMarker = (
			subject: string,
			version: number,
			correctOptions: CorrectOptions,
		) =>
			Effect.gen(function* () {
				const eventId = crypto.randomUUID();
				const occurredAt = new Date(yield* Clock.currentTimeMillis);
				const payload = correctedMarker(subject, correctOptions);
				const actor = payload.actor;

				const metadata = makeEventMetadata({
					correlationId: crypto.randomUUID(),
					causationId: null,
					actor,
				});

				const rows = yield* sql<{
					readonly global_seq: string | number | bigint;
				}>`
					INSERT INTO ${events}
						(event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at)
					VALUES (${eventId}::uuid, ${correctedStream}, ${subject}, ${version}, 'SubjectCorrected', 1,
						${JSON.stringify(payload)}::text::jsonb, ${JSON.stringify(metadata)}::text::jsonb,
						${occurredAt.toISOString()}::timestamptz)
					RETURNING global_seq
				`.pipe(
					asDataError(`Failed to append the correction marker of ${subject}`),
				);

				return {
					globalSeq: toSafeInteger(rows[0]!.global_seq, "global_seq"),
					eventId,
					aggregateType: correctedStream,
					aggregateId: subject,
					version,
					eventType: "SubjectCorrected",
					schemaVersion: 1,
					payload,
					metadata: metadata as unknown as Schema.Json,
					occurredAt,
				} satisfies StoredEvent;
			});

		const correct: PgErasure<InlineProjectionServices<P>>["correct"] = (
			subject,
			correctOptions,
		) =>
			Effect.gen(function* () {
				const preset = yield* Effect.serviceOption(PrivacySettings);

				if (
					Option.isSome(preset) &&
					preset.value.correctionNewEvent() === true
				) {
					const name = preset.value.preset.name;
					const entry = preset.value.preset.settings.find(
						(item) => item.setting === "correction",
					);

					return yield* Effect.fail(
						storageError(
							`correct replaces kept-apart values in place, where ${name} requires a new event${entry?.clause === undefined ? "" : `: ${entry.clause}`}: dispatch a correcting event instead`,
							undefined,
						),
					);
				}

				if (!needsValues) {
					return yield* Effect.fail(
						storageError(
							"correct replaces kept-apart values: encrypted sources cannot be corrected in place",
							undefined,
						),
					);
				}

				if (hasKeptReference(correctOptions.value)) {
					return yield* Effect.fail(
						serializationError(
							`A corrected value for ${subject} holds a string that reads as a kept value's reference`,
							undefined,
						),
					);
				}

				return yield* transactional(
					sql,
					`Failed to correct ${subject}`,
				)(
					Effect.gen(function* () {
						yield* requireCoverage;

						const applying = yield* admitted;

						const [valuesPresent] = yield* sql<{ readonly present: boolean }>`
							SELECT to_regclass(${literal(keptValuesTableName)}) IS NOT NULL AS present
						`.pipe(asDataError("Failed to look for the kept values"));

						if (valuesPresent?.present !== true) {
							return yield* Effect.fail(
								storageError(
									`The kept values table ${keptValuesTableName} is missing: create it with installPgKeptValues()`,
									undefined,
								),
							);
						}

						// Same lock order as forget: kept-subject -> $subject -> key row.
						yield* sql`
							SELECT pg_advisory_xact_lock(hashtext('kept-subject'), hashtext(${subject}))
						`.pipe(asDataError(`Failed to lock the kept values of ${subject}`));

						yield* sql`SELECT pg_advisory_xact_lock(hashtext(${`${forgottenStream}/${subject}`}))`.pipe(
							asDataError(`Failed to lock lifecycle of ${subject}`),
						);

						if (needsKeys) {
							yield* sql`
								SELECT version FROM ${keysTable}
								WHERE subject = ${subject} AND version = 1
								FOR UPDATE
							`.pipe(asDataError(`Failed to lock the key of ${subject}`));
						}

						const stream = yield* readSubjectStream(subject);

						if (
							stream.forgotten ||
							(needsKeys && (yield* isSubjectForgottenInTx(subject)))
						) {
							return yield* Effect.fail(
								subjectForgotten(forgottenStream, subject),
							);
						}

						if (needsKeys) {
							if (
								"eventId" in correctOptions &&
								!correctOptions.eventId.startsWith(messageOwnerPrefix)
							) {
								const [eventRow] = yield* sql<{
									readonly aggregate_type: string;
								}>`
									SELECT aggregate_type FROM ${events}
									WHERE event_id = ${correctOptions.eventId}::uuid
								`.pipe(
									asDataError(`Failed to read event ${correctOptions.eventId}`),
								);

								if (eventRow !== undefined) {
									const source = sourceOf.get(eventRow.aggregate_type);

									if (
										source !== undefined &&
										!isKeptApartProtection(source.protect)
									) {
										return yield* Effect.fail(
											storageError(
												`Event ${correctOptions.eventId} belongs to encrypted source ${source.aggregateType}: encrypted sources cannot be corrected in place`,
												undefined,
											),
										);
									}
								}
							} else if ("category" in correctOptions) {
								const encryptedTypes = [...encryptedCategoriesByType]
									.filter(([, categories]) =>
										categories.has(correctOptions.category),
									)
									.map(([aggregateType]) => aggregateType);

								if (encryptedTypes.length > 0) {
									const [found] = yield* sql<{
										readonly aggregate_type: string;
									}>`
										SELECT e.aggregate_type FROM ${events} AS e
										JOIN ${index} AS x ON x.event_id = e.event_id
										WHERE x.subject = ${subject}
											AND ${sql.in("e.aggregate_type", encryptedTypes)}
										LIMIT 1
									`.pipe(
										asDataError(
											`Failed to check encrypted sources for ${subject}`,
										),
									);

									if (found !== undefined) {
										return yield* Effect.fail(
											storageError(
												`Subject ${subject} has events in encrypted source ${found.aggregate_type} declaring category ${correctOptions.category}: encrypted sources cannot be corrected in place`,
												undefined,
											),
										);
									}
								}
							}
						}

						const candidateRows = yield* (
							"category" in correctOptions
								? sql<{ readonly owner: string; readonly fields: string }>`
										SELECT owner, fields::text AS fields
										FROM ${keptValues}
										WHERE subject = ${subject}
											AND NOT starts_with(owner, 'snapshot:')
											AND NOT starts_with(owner, ${messageOwnerPrefix})
										ORDER BY owner
									`
								: sql<{ readonly owner: string; readonly fields: string }>`
										SELECT owner, fields::text AS fields
										FROM ${keptValues}
										WHERE subject = ${subject}
											AND owner = ${correctOptions.eventId}
											AND NOT starts_with(owner, 'snapshot:')
											AND NOT starts_with(owner, ${messageOwnerPrefix})
									`
						).pipe(asDataError(`Failed to read the kept values of ${subject}`));

						let fieldsUpdated = 0;
						let rowsUpdated = 0;

						for (const row of candidateRows) {
							const fields = JSON.parse(row.fields) as Record<
								string,
								KeptField
							>;

							const updated: Record<string, KeptField> = {};
							let matchedInRow = 0;

							for (const [slot, field] of Object.entries(fields)) {
								const matches =
									"category" in correctOptions
										? field.category === correctOptions.category
										: field.path === correctOptions.path;

								if (matches) {
									updated[slot] = { ...field, value: correctOptions.value };
									matchedInRow += 1;
								} else {
									updated[slot] = field;
								}
							}

							if (matchedInRow > 0) {
								yield* sql`
									UPDATE ${keptValues}
									SET fields = ${JSON.stringify(updated)}::text::jsonb,
										written_at = now()
									WHERE owner = ${row.owner} AND subject = ${subject}
								`.pipe(
									asDataError(`Failed to update the kept values of ${subject}`),
								);
								rowsUpdated += 1;
								fieldsUpdated += matchedInRow;
							}
						}

						let snapshotsDeleted = 0;

						for (const table of snapshotsTables) {
							const deleted = yield* sql`
								DELETE FROM ${sql(table)} AS s
								USING (${aggregatesOf(subject)}) AS a
								WHERE s.aggregate_type = a.aggregate_type
									AND s.aggregate_id = a.aggregate_id
								RETURNING s.aggregate_id
							`.pipe(
								asDataError(`Failed to delete the snapshots of ${subject}`),
							);

							snapshotsDeleted += deleted.length;
						}

						// Remove snapshot value rows for every deleted snapshot (and any
						// snapshot row of this subject) so no old value remains in any table.
						yield* sql`
							DELETE FROM ${keptValues}
							WHERE (subject = ${subject} AND starts_with(owner, 'snapshot:'))
								OR owner IN (
									SELECT 'snapshot:' || a.aggregate_type || ':' || a.aggregate_id
									FROM (${aggregatesOf(subject)}) AS a
								)
						`.pipe(
							asDataError(
								`Failed to delete snapshot kept values of ${subject}`,
							),
						);

						const [last] = yield* sql<{ readonly version: number | string }>`
							SELECT coalesce(max(version), 0) AS version
							FROM ${events}
							WHERE aggregate_type = ${correctedStream} AND aggregate_id = ${subject}
						`.pipe(
							asDataError(`Failed to read the correction stream of ${subject}`),
						);

						const stored = yield* appendCorrectedMarker(
							subject,
							Number(last?.version ?? 0) + 1,
							correctOptions,
						);

						for (const projection of applying) {
							yield* inlineCorrectFailed(
								projection.name,
								subject,
							)(applyProjection(projection, stored));
						}

						return {
							subject,
							target: correctionTarget(correctOptions),
							correctedAt: stored.occurredAt.toISOString(),
							fieldsUpdated,
							rowsUpdated,
							snapshotsDeleted,
						} satisfies Corrected;
					}),
				);
			}) as Effect.Effect<Corrected, DataError, InlineProjectionServices<P>>;

		const forgottenSubject = (subject: Fragment) => sql`
			EXISTS (
				SELECT 1 FROM ${events} AS m
				WHERE m.aggregate_type = ${forgottenStream}
					AND m.aggregate_id = ${subject}
					AND m.event_type = 'SubjectForgotten'
			)
		`;

		interface PageRow {
			readonly aggregate_id: string;
			readonly first_at: Date | string;
			readonly last_at: Date | string;
		}

		/**
		 * A page's closing events, subjects not yet forgotten — or only
		 * `subjectOnly`, when given — and liveness, read over its ids.
		 */
		const enrich = (
			plan: RetentionPlan,
			page: ReadonlyArray<PageRow>,
			subjectOnly: string | undefined,
		) =>
			Effect.gen(function* () {
				const type = plan.aggregateType;

				if (page.length === 0) return [];

				const ids = JSON.stringify(page.map((row) => row.aggregate_id));
				const inPage = sql`(SELECT jsonb_array_elements_text(${ids}::text::jsonb))`;

				const closing =
					plan.closingEvents.length === 0
						? []
						: yield* sql<{
								readonly aggregate_id: string;
								readonly event_type: string;
								readonly at: Date | string;
							}>`
								SELECT aggregate_id, event_type, max(occurred_at) AS at
								FROM ${events}
								WHERE aggregate_type = ${type}
									AND aggregate_id IN ${inPage}
									AND event_type IN (SELECT jsonb_array_elements_text(${JSON.stringify(plan.closingEvents)}::text::jsonb))
								GROUP BY aggregate_id, event_type
							`;

				const which =
					subjectOnly === undefined
						? sql`NOT ${forgottenSubject(sql`x.subject`)}`
						: sql`x.subject = ${subjectOnly}`;

				const subjects =
					plan.forgets || subjectOnly !== undefined
						? yield* sql<{
								readonly aggregate_id: string;
								readonly event_type: string;
								readonly subject: string;
								readonly paths: string;
							}>`
								SELECT DISTINCT s.aggregate_id, s.event_type, x.subject,
									x.paths::text AS paths
								FROM ${events} AS s
								JOIN ${index} AS x ON x.event_id = s.event_id
								WHERE s.aggregate_type = ${type}
									AND s.aggregate_id IN ${inPage}
									AND ${which}
							`
						: [];

				const live =
					plan.archives && subjectOnly === undefined
						? yield* sql<{ readonly aggregate_id: string }>`
								SELECT DISTINCT aggregate_id FROM ${events}
								WHERE aggregate_type = ${type}
									AND aggregate_id IN ${inPage}
									AND archived = false
							`
						: [];

				const liveIds = new Set(live.map((row) => row.aggregate_id));

				return page.map((row): RetentionCandidate => ({
					aggregateId: row.aggregate_id,
					firstAt: new Date(row.first_at),
					lastAt: new Date(row.last_at),
					closing: new Map(
						closing
							.filter((entry) => entry.aggregate_id === row.aggregate_id)
							.map((entry) => [entry.event_type, new Date(entry.at)]),
					),
					live: liveIds.has(row.aggregate_id),
					subjects: subjects
						.filter((entry) => entry.aggregate_id === row.aggregate_id)
						.map((entry) => ({
							subject: entry.subject,
							eventType: entry.event_type,
							paths: JSON.parse(entry.paths) as ReadonlyArray<string>,
						})),
				}));
			});

		const retentionStore: RetentionStore<InlineProjectionServices<P>> = {
			candidates: (plan, cutoff, afterId, limit) =>
				Effect.gen(function* () {
					const type = plan.aggregateType;

					const after =
						afterId === undefined
							? sql``
							: sql`AND e.aggregate_id > ${afterId}`;

					const forgets = plan.forgets
						? sql`EXISTS (
								SELECT 1 FROM ${events} AS s
								JOIN ${index} AS x ON x.event_id = s.event_id
								WHERE s.aggregate_type = ${type}
									AND s.aggregate_id = g.aggregate_id
									AND NOT ${forgottenSubject(sql`x.subject`)}
							)`
						: sql`false`;

					const archives = plan.archives
						? sql`EXISTS (
								SELECT 1 FROM ${events} AS a
								WHERE a.aggregate_type = ${type}
									AND a.aggregate_id = g.aggregate_id
									AND a.archived = false
							)`
						: sql`false`;

					const page = yield* sql<PageRow>`
						SELECT g.aggregate_id, g.first_at, g.last_at
						FROM (
							SELECT e.aggregate_id, min(e.occurred_at) AS first_at,
								max(e.occurred_at) AS last_at
							FROM ${events} AS e
							WHERE e.aggregate_type = ${type} ${after}
							GROUP BY e.aggregate_id
							HAVING min(e.occurred_at) <= ${cutoff.toISOString()}::timestamptz
						) AS g
						WHERE ${forgets} OR ${archives}
						ORDER BY g.aggregate_id
						LIMIT ${limit}
					`;

					return yield* enrich(plan, page, undefined);
				}).pipe(asDataError("Failed to read what retention makes due")),
			subjectCandidates: (plan, subject) =>
				Effect.gen(function* () {
					const type = plan.aggregateType;

					const page = yield* sql<PageRow>`
						SELECT e.aggregate_id, min(e.occurred_at) AS first_at,
							max(e.occurred_at) AS last_at
						FROM ${events} AS e
						WHERE e.aggregate_type = ${type}
							AND e.aggregate_id IN (
								SELECT s.aggregate_id FROM ${events} AS s
								JOIN ${index} AS x ON x.event_id = s.event_id
								WHERE x.subject = ${subject} AND s.aggregate_type = ${type}
							)
						GROUP BY e.aggregate_id
						ORDER BY e.aggregate_id
					`;

					return yield* enrich(plan, page, subject);
				}).pipe(asDataError(`Failed to read what keeps ${subject}`)),
			deferredRequests: (at, after, limit) =>
				Effect.map(
					sql<{
						readonly subject: string;
						readonly deferred_until: Date | string;
					}>`
						SELECT subject, deferred_until FROM ${ledger}
						WHERE forgotten_at IS NULL
							AND deferred_until IS NOT NULL
							AND deferred_until <= ${at.toISOString()}::timestamptz
							${
								after === undefined
									? sql``
									: sql`AND (deferred_until, subject) > (${after.until.toISOString()}::timestamptz, ${after.subject})`
							}
						ORDER BY deferred_until, subject
						LIMIT ${limit}
					`,
					(rows) =>
						rows.map((row) => ({
							subject: row.subject,
							until: new Date(row.deferred_until),
						})),
				).pipe(asDataError("Failed to read the deferred erasure requests")),
			redefer: (subject, until) =>
				sql`
					UPDATE ${ledger} SET deferred_until = ${until.toISOString()}::timestamptz
					WHERE subject = ${subject} AND forgotten_at IS NULL
				`.pipe(
					Effect.asVoid,
					asDataError(`Failed to move the request of ${subject}`),
				),
			forget: (subject, forgetOptions) =>
				Effect.map(
					forgetWith(subject, forgetOptions, {}),
					(done) => done.appended,
				),
			archive: (aggregateType, aggregateId) =>
				Effect.gen(function* () {
					// A hold placed after the walk still stops the action.
					if (yield* isAggregateHeld(aggregateType, aggregateId)) {
						const [hold] = yield* findAggregateHold(aggregateType, aggregateId);

						return yield* Effect.fail(
							onHold({
								aggregate: [aggregateType, aggregateId],
								reason: hold?.reason ?? "on hold",
							}),
						);
					}

					return yield* sql`
						UPDATE ${events} SET archived = true
						WHERE aggregate_type = ${aggregateType}
							AND aggregate_id = ${aggregateId}
							AND archived = false
						RETURNING 1 AS archived
					`.pipe(
						Effect.map((rows) => rows.length > 0),
						asDataError(`Failed to archive ${aggregateType} ${aggregateId}`),
					);
				}),
		};

		const sweeper = yield* Effect.try({
			try: () =>
				makeRetentionSweeper(
					options.sources,
					options.retention,
					retentionStore,
					{
						isSubjectHeld,
						isAggregateHeld,
					},
				),
			catch: (error) =>
				storageError(
					error instanceof Error ? error.message : String(error),
					error,
				),
		});

		const recordHeld: (
			subject: string,
			until: Date,
			forgetOptions: ForgetOptions,
		) => Effect.Effect<
			ErasureRequest,
			DataError,
			InlineProjectionServices<P>
		> = (subject, until, forgetOptions) =>
			transactional(
				sql,
				`Failed to record the held request of ${subject}`,
			)(
				Effect.gen(function* () {
					yield* sql`SELECT pg_advisory_xact_lock(hashtext(${`${forgottenStream}/${subject}`}))`.pipe(
						asDataError(`Failed to lock lifecycle of ${subject}`),
					);

					const nowMillis = yield* Clock.currentTimeMillis;
					const now = new Date(nowMillis).toISOString();
					const scrub = yield* Effect.map(
						Effect.serviceOption(PrivacySettings),
						(option) =>
							forgetOptions.scrub ??
							(Option.isSome(option) ? option.value.scrubDefault() : false),
					);

					// A request met already keeps its dates.
					const rows = yield* sql<LedgerRow>`
						INSERT INTO ${ledger} AS l (subject, requested_at, deferred_until, scrub)
						VALUES (${subject}, ${now}::timestamptz, ${until.toISOString()}::timestamptz,
							${scrub})
						ON CONFLICT (subject) DO UPDATE SET deferred_until = CASE
							WHEN l.forgotten_at IS NULL THEN excluded.deferred_until
							ELSE l.deferred_until
						END,
						scrub = l.scrub OR excluded.scrub
						RETURNING subject, requested_at, forgotten_at, deferred_until, scrub
					`.pipe(
						asDataError(`Failed to record the held request of ${subject}`),
					);

					return toRequest(rows[0]!, nowMillis, yield* heldReasonOf(subject));
				}),
			);

		const forget: Erasure<InlineProjectionServices<P>>["forget"] =
			forgetOrDefer({
				keptUntil: makeRetentionKeptUntil(
					makeRetentionPlans(options.sources, options.retention),
					retentionStore,
				),
				subjectStatus,
				heldReasonOf,
				recordHeld,
				// The restriction and the deferral commit together.
				defer: (subject, until, forgetOptions) =>
					transactional(
						sql,
						`Failed to defer the erasure of ${subject}`,
					)(
						Effect.gen(function* () {
							yield* restrict(subject, forgetOptions);

							const nowMillis = yield* Clock.currentTimeMillis;
							const now = new Date(nowMillis).toISOString();
							const scrub = yield* Effect.map(
								Effect.serviceOption(PrivacySettings),
								(option) =>
									forgetOptions.scrub ??
									(Option.isSome(option) ? option.value.scrubDefault() : false),
							);

							// A request met already keeps its dates.
							const rows = yield* sql<LedgerRow>`
								INSERT INTO ${ledger} AS l (subject, requested_at, deferred_until, scrub)
								VALUES (${subject}, ${now}::timestamptz, ${until.toISOString()}::timestamptz,
									${scrub})
								ON CONFLICT (subject) DO UPDATE
								SET deferred_until = CASE WHEN l.forgotten_at IS NULL
									THEN excluded.deferred_until ELSE l.deferred_until END,
									scrub = l.scrub OR excluded.scrub
								RETURNING subject, requested_at, forgotten_at, deferred_until, scrub
							`.pipe(asDataError(`Failed to defer the request of ${subject}`));

							return toRequest(rows[0]!, nowMillis);
						}),
					),
				forget: (subject, forgetOptions) =>
					forgetWith(subject, forgetOptions, {}),
			});

		const placeHold: Erasure<InlineProjectionServices<P>>["placeHold"] = (
			target,
			holdOptions,
		) =>
			transactional(
				sql,
				"Failed to place the hold",
			)(
				Effect.gen(function* () {
					if (!(yield* holdsPresent)) {
						return yield* Effect.fail(
							storageError(
								`The retention holds table ${holdsTableName} is missing: create it with installPgErasure()`,
								undefined,
							),
						);
					}

					const stream = holdStreamOf(target);

					yield* sql`SELECT pg_advisory_xact_lock(hashtext(${`${forgottenStream}/${stream}`}))`.pipe(
						asDataError("Failed to lock the hold"),
					);

					if (
						"subject" in target &&
						(yield* subjectStatus(target.subject)) === "forgotten"
					) {
						return yield* Effect.fail(
							subjectForgotten(forgottenStream, target.subject),
						);
					}

					const [existing] = yield* findHold(target);
					const now = new Date(yield* Clock.currentTimeMillis).toISOString();

					if (existing !== undefined) {
						return {
							stream,
							...("subject" in target
								? { subject: target.subject }
								: { aggregate: target.aggregate }),
							reason: existing.reason,
							actor: existing.actor,
							placedAt: new Date(existing.placed_at).toISOString(),
							appended: false,
						} satisfies Hold;
					}

					if ("subject" in target) {
						yield* sql`
							INSERT INTO ${holdsTable} (subject, aggregate_type, aggregate_id, reason, actor, placed_at)
							VALUES (${target.subject}, NULL, NULL, ${holdOptions.reason}, ${holdOptions.actor}, ${now}::timestamptz)
						`.pipe(asDataError("Failed to place the hold"));
					} else {
						yield* sql`
							INSERT INTO ${holdsTable} (subject, aggregate_type, aggregate_id, reason, actor, placed_at)
							VALUES (NULL, ${target.aggregate[0]}, ${target.aggregate[1]}, ${holdOptions.reason}, ${holdOptions.actor}, ${now}::timestamptz)
						`.pipe(asDataError("Failed to place the hold"));
					}

					const markers = yield* readSubjectStream(stream);

					yield* appendSubjectMarker(
						stream,
						markers.nextVersion,
						"SubjectHoldPlaced",
						holdPlacedMarker(target, holdOptions),
						holdOptions.actor,
					);

					return {
						stream,
						...("subject" in target
							? { subject: target.subject }
							: { aggregate: target.aggregate }),
						reason: holdOptions.reason,
						actor: holdOptions.actor,
						placedAt: now,
						appended: true,
					} satisfies Hold;
				}),
			);

		const releaseHold: Erasure<InlineProjectionServices<P>>["releaseHold"] = (
			target,
			holdOptions,
		) =>
			transactional(
				sql,
				"Failed to release the hold",
			)(
				Effect.gen(function* () {
					if (!(yield* holdsPresent)) {
						return yield* Effect.fail(
							storageError(
								`The retention holds table ${holdsTableName} is missing: create it with installPgErasure()`,
								undefined,
							),
						);
					}

					const stream = holdStreamOf(target);

					yield* sql`SELECT pg_advisory_xact_lock(hashtext(${`${forgottenStream}/${stream}`}))`.pipe(
						asDataError("Failed to lock the hold"),
					);

					const [standing] = yield* findHold(target);
					const now = new Date(yield* Clock.currentTimeMillis).toISOString();

					if (standing === undefined) {
						return {
							stream,
							releasedAt: now,
							appended: false,
						} satisfies HoldReleased;
					}

					if ("subject" in target) {
						yield* sql`
							DELETE FROM ${holdsTable} WHERE subject = ${target.subject}
						`.pipe(asDataError("Failed to release the hold"));
					} else {
						yield* sql`
							DELETE FROM ${holdsTable}
							WHERE aggregate_type = ${target.aggregate[0]} AND aggregate_id = ${target.aggregate[1]}
						`.pipe(asDataError("Failed to release the hold"));
					}

					const markers = yield* readSubjectStream(stream);

					yield* appendSubjectMarker(
						stream,
						markers.nextVersion,
						"SubjectHoldReleased",
						holdReleasedMarker(target, holdOptions),
						holdOptions.actor,
					);

					return {
						stream,
						releasedAt: now,
						appended: true,
					} satisfies HoldReleased;
				}),
			);

		return {
			forget,
			correct,
			requestErasure,
			erasureRequests,
			verifyForgotten,
			reapplyErasures,
			restrict,
			liftRestriction,
			subjectStatus,
			placeHold,
			releaseHold,
			...sweeper,
		};
	});
