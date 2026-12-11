import {
	type BatchStatement,
	type CategoryRetentionRules,
	correctionNewEventMessage,
	type DataError,
	type Hold,
	type HoldOptions,
	type HoldReleased,
	type HoldTarget,
	type Projection,
	PrivacySettings,
	scrubWanted,
	type StoredEvent,
	type SubjectStatus,
	applyProjection,
	constraintViolation,
	correctedStream,
	declaredPersonalFields,
	forgottenStream,
	isForgottenMarker,
	isOnHold,
	isSubjectMarker,
	serializationError,
	onHold,
	storageError,
	subjectForgotten,
	toSafeInteger,
	warnUnretainedSources,
} from "@lemol/framework/core";
import {
	SqliteAsyncDatabase,
	SqliteDatabase,
	eventPersonalTagsTableName,
	eventSubjectsTableName,
	eventTagsTableName,
	makeEventSubjectsTableSql,
	runSqliteImmediateTransaction,
	uniqueConstraintOf,
} from "@lemol/framework/eventstore-sqlite";
import {
	makeSqliteEventRewritesSql,
	rewriteSqliteAsyncEvents,
	rewriteSqliteEvents,
} from "@lemol/framework/eventstore-sqlite/rewrite";
import {
	DEFAULT_LEDGER_TABLE,
	type CorrectOptions,
	type Corrected,
	type DeferredRequest,
	type Erasure,
	type ErasureLedgerEntry,
	type ErasureOptions,
	type ErasureRemainder,
	type ErasureRequest,
	type ErasureSource,
	type ErasureStatus,
	type ErasureVerification,
	type ForgetOptions,
	type Forgotten,
	type KeptField,
	type Restricted,
	type RestrictionLifted,
	type RestrictionOptions,
	type RetentionCandidate,
	type RetentionPlan,
	type RetentionStore,
	type SubjectKeyEvidence,
	SubjectKeyStore,
	SubjectKeys,
	correctedMarker,
	correctionTarget,
	erasureRequestOf,
	erasureSourcesUnderPrivacy,
	forgetOrDefer,
	forgottenMarker,
	hasKeptReference,
	inlineCorrectFailed,
	holdPlacedMarker,
	holdReleasedMarker,
	holdStreamOf,
	inlineForgetFailed,
	isKeptApartProtection,
	makeRetentionKeptUntil,
	makeRetentionPlans,
	makeRetentionSweeper,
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
	coverageOf,
} from "@lemol/framework/privacy";
import {
	Cause,
	Clock,
	Context,
	Effect,
	Exit,
	Option,
	Result,
	type Schema,
} from "effect";
import { DEFAULT_KEPT_VALUES_TABLE } from "./kept-apart";
import {
	DEFAULT_RETENTION_HOLDS_TABLE,
	DEFAULT_SUBJECT_RESTRICTIONS_TABLE,
	makeSqliteSubjectRestrictionsTableSql,
	tableOf,
} from "./schema";

/**
 * Forgetting a subject on SQLite, in one transaction, and on D1, Durable
 * Objects and libSQL, in one batch.
 *
 * @module privacy-sqlite/erasure
 */

/** A snapshot table and the one aggregate type it holds snapshots of. */
export interface SqliteSnapshotTable {
	readonly aggregateType: string;
	readonly table: string;
}

/** SQLite erasure, adding in-place correction for kept-apart sources. */
export interface SqliteErasure<R = never> extends Erasure<R> {
	/**
	 * Replaces kept-apart values of `subject` — by category across all their
	 * events, or by one event and declared path — in one transaction (one batch
	 * on an asynchronous SQLite), deletes the subject's snapshots, appends a
	 * `SubjectCorrected` marker to `$corrected` (never holding the value) and
	 * runs admitted inline projections. Refused for a forgotten subject or an
	 * encrypted source.
	 */
	readonly correct: (
		subject: string,
		options: CorrectOptions,
	) => Effect.Effect<Corrected, DataError, R>;
}

export interface SqliteErasureOptions<P> extends ErasureOptions<P> {
	/** The events table; `events` by default. */
	readonly eventsTable?: string | undefined;
	/** The kept-apart values table; `personal_values` by default. */
	readonly keptValuesTable?: string | undefined;
	/** The wrapped-key table; `subject_keys` by default. */
	readonly keysTable?: string | undefined;
	/** The restricted-subjects table; `subject_restrictions` by default. */
	readonly restrictionsTable?: string | undefined;
	/** The retention holds table; `retention_holds` by default. */
	readonly holdsTable?: string | undefined;
	/**
	 * The snapshot tables to clear. A SQLite snapshot table holds one
	 * aggregate type's snapshots by id, so each is named with its type.
	 */
	readonly snapshots?: ReadonlyArray<SqliteSnapshotTable> | undefined;
}

/**
 * The retention holds table: one row while a hold stands, over a subject
 * or over an aggregate — exactly one of the two.
 */
export const makeSqliteRetentionHoldsTableSql = (
	table: string = DEFAULT_RETENTION_HOLDS_TABLE,
): ReadonlyArray<string> => [
	`CREATE TABLE IF NOT EXISTS ${tableOf(table)} (
	subject TEXT,
	aggregate_type TEXT,
	aggregate_id TEXT,
	reason TEXT NOT NULL,
	actor TEXT NOT NULL,
	placed_at TEXT NOT NULL,
	CHECK (
		(subject IS NOT NULL AND aggregate_type IS NULL AND aggregate_id IS NULL)
		OR (subject IS NULL AND aggregate_type IS NOT NULL AND aggregate_id IS NOT NULL)
	)
)`,
	`CREATE UNIQUE INDEX IF NOT EXISTS ${tableOf(`${table}_subject`)} ON ${tableOf(table)} (subject) WHERE subject IS NOT NULL`,
	`CREATE UNIQUE INDEX IF NOT EXISTS ${tableOf(`${table}_aggregate`)} ON ${tableOf(table)} (aggregate_type, aggregate_id) WHERE subject IS NULL`,
];

/**
 * The ledger of erasure requests: a subject's id and its dates, and whether
 * a scrub was asked for. A ledger made before deferral lacks
 * `deferred_until`, and one made before scrubbing lacks `scrub`: the install
 * adds them (see `makeSqliteErasureLedgerUpgrade`), and this index then.
 */
export const makeSqliteErasureLedgerSql = (
	table: string = DEFAULT_LEDGER_TABLE,
): ReadonlyArray<string> => [
	`CREATE TABLE IF NOT EXISTS ${tableOf(table)} (
		subject TEXT PRIMARY KEY,
		requested_at TEXT NOT NULL,
		forgotten_at TEXT,
		deferred_until TEXT,
		scrub INTEGER NOT NULL DEFAULT 0
	)`,
	`CREATE INDEX IF NOT EXISTS ${tableOf(`${table}_open`)} ON ${tableOf(table)} (requested_at) WHERE forgotten_at IS NULL`,
];

/**
 * Brings a ledger made before deferral, or before scrubbing, up: `present`
 * finds its definition, and when that names no `deferred_until`, `add` adds
 * the column, as `addScrub` adds `scrub`. `index` is what the sweeper reads
 * deferred requests by.
 */
export const makeSqliteErasureLedgerUpgrade = (
	table: string = DEFAULT_LEDGER_TABLE,
) => ({
	definition: `SELECT sql FROM sqlite_master WHERE type = 'table' AND name = '${table.replaceAll("'", "''")}'`,
	add: `ALTER TABLE ${tableOf(table)} ADD COLUMN deferred_until TEXT`,
	addScrub: `ALTER TABLE ${tableOf(table)} ADD COLUMN scrub INTEGER NOT NULL DEFAULT 0`,
	index: `CREATE INDEX IF NOT EXISTS ${tableOf(`${table}_deferred`)} ON ${tableOf(table)} (deferred_until, subject) WHERE forgotten_at IS NULL AND deferred_until IS NOT NULL`,
});

/** Whether a ledger's definition already holds `deferred_until`. */
const hasDeferredColumn = (definition: unknown): boolean =>
	typeof (definition as { readonly sql?: unknown } | null | undefined)?.sql ===
		"string" &&
	(definition as { readonly sql: string }).sql.includes("deferred_until");

/** Whether a ledger's definition already holds `scrub`. */
const hasScrubColumn = (definition: unknown): boolean =>
	typeof (definition as { readonly sql?: unknown } | null | undefined)?.sql ===
		"string" &&
	/\bscrub\s+INTEGER\b/i.test((definition as { readonly sql: string }).sql);

/** Where an events table records which sources its subject index covers. */
export const sqliteSubjectsCoverageTableName = (eventsTable = "events") =>
	`${eventsTable}_subjects_coverage`;

/**
 * One row per source the subject index covers: its aggregate type, the
 * fingerprint of the declarations it was swept under, and the position it
 * was swept through, from which the next install sweeps on.
 */
export const makeSqliteSubjectsCoverageSql = (eventsTable = "events") =>
	`CREATE TABLE IF NOT EXISTS ${sqliteSubjectsCoverageTableName(eventsTable)} (
		aggregate_type TEXT NOT NULL,
		fingerprint TEXT NOT NULL,
		swept_through INTEGER NOT NULL,
		covered_at TEXT NOT NULL,
		PRIMARY KEY (aggregate_type, fingerprint)
	)`;

interface InstallOptions {
	/** Every source that writes to the log, as the erasure is given them. */
	readonly sources: ReadonlyArray<ErasureSource>;
	readonly eventsTable?: string | undefined;
	readonly ledgerTable?: string | undefined;
	readonly restrictionsTable?: string | undefined;
	readonly holdsTable?: string | undefined;
	/** Where a scrub records each change; `event_rewrites` by default. */
	readonly rewritesTable?: string | undefined;
}

/** One row of the holds table. */
interface HoldRow {
	readonly subject: string | null;
	readonly aggregate_type: string | null;
	readonly aggregate_id: string | null;
	readonly reason: string;
	readonly actor: string;
	readonly placed_at: string;
}

const BACKFILL_PAGE = 500;

interface UnindexedRow {
	readonly global_seq: number | bigint;
	readonly event_id: string;
	readonly aggregate_id: string;
	readonly event_type: string;
	readonly schema_version: number | bigint;
	readonly payload: string;
}

interface CoverageRow {
	readonly aggregate_type: string;
	readonly fingerprint: string;
	readonly swept_through: number | bigint;
}

const installStatements = (options: InstallOptions) => {
	const eventsTable = options.eventsTable ?? "events";
	const subjectsTable = eventSubjectsTableName(eventsTable);
	const coverageTable = sqliteSubjectsCoverageTableName(eventsTable);

	const page = (unindexed: boolean) =>
		`SELECT e.global_seq, e.event_id, e.aggregate_id, e.event_type, e.schema_version, e.payload FROM ${eventsTable} AS e WHERE e.aggregate_type = ? AND e.global_seq > ?${
			unindexed
				? ` AND NOT EXISTS (SELECT 1 FROM ${subjectsTable} AS x WHERE x.event_id = e.event_id)`
				: ""
		} ORDER BY e.global_seq LIMIT ${BACKFILL_PAGE}`;

	return {
		subjectsTable,
		ddl: [
			makeEventSubjectsTableSql(eventsTable),
			makeSqliteSubjectsCoverageSql(eventsTable),
			...makeSqliteErasureLedgerSql(options.ledgerTable),
			makeSqliteSubjectRestrictionsTableSql(options.restrictionsTable),
			...makeSqliteRetentionHoldsTableSql(options.holdsTable),
			...makeSqliteEventRewritesSql(options.rewritesTable),
		],
		ledger: makeSqliteErasureLedgerUpgrade(options.ledgerTable),
		recorded: `SELECT aggregate_type, fingerprint, swept_through FROM ${coverageTable}`,
		eventsPresent: `SELECT name FROM sqlite_master WHERE type = 'table' AND name = '${eventsTable.replaceAll("'", "''")}'`,
		maxSeq: `SELECT coalesce(max(global_seq), 0) AS seq FROM ${eventsTable}`,
		all: page(false),
		unindexed: page(true),
		cover: (
			aggregateType: string,
			fingerprint: string,
			through: number,
			at: string,
		): BatchStatement => ({
			sql: `INSERT INTO ${coverageTable} (aggregate_type, fingerprint, swept_through, covered_at) VALUES (?, ?, ?, ?) ON CONFLICT(aggregate_type, fingerprint) DO UPDATE SET swept_through = excluded.swept_through, covered_at = excluded.covered_at`,
			params: [aggregateType, fingerprint, through, at],
		}),
		/** The index rows of a page, by what the source declares now. */
		indexRows: (
			source: ErasureSource,
			rows: ReadonlyArray<UnindexedRow>,
		): ReadonlyArray<BatchStatement> =>
			rows.flatMap((row) =>
				Result.getOrThrow(
					storedEventSubjects(source, {
						eventType: row.event_type,
						schemaVersion: Number(row.schema_version),
						payload: JSON.parse(row.payload) as Schema.Json,
						aggregateId: row.aggregate_id,
					}),
				).map((entry) => ({
					sql: `INSERT INTO ${subjectsTable} (event_id, subject, paths) VALUES (?, ?, ?) ON CONFLICT(event_id, subject) DO UPDATE SET paths = excluded.paths`,
					params: [row.event_id, entry.subject, JSON.stringify(entry.paths)],
				})),
			),
	};
};

/** Where a covered source's sweep starts, and whether it reads only what is unindexed. */
const sweepStart = (
	recorded: ReadonlyArray<CoverageRow>,
	source: ErasureSource,
	fingerprint: string,
) => {
	const row = recorded.find(
		(entry) =>
			entry.aggregate_type === source.aggregateType &&
			entry.fingerprint === fingerprint,
	);

	return row === undefined
		? { from: 0, unindexed: false }
		: {
				from: toSafeInteger(row.swept_through, "swept_through"),
				unindexed: true,
			};
};

/**
 * Creates the ledger and the subject index `forget` finds a subject's events
 * and snapshots by, if they are missing, and indexes the log for every
 * declared source in `sources`, in one immediate transaction that holds
 * every writer off until the coverage is recorded.
 *
 * A source is covered under its declarations: one not swept before, or
 * whose declarations or schema version changed since, has every event of
 * its aggregate type indexed again by what it declares now, an event
 * written at an older schema version read through the source's upcasters
 * (one none brings up fails the install). A source covered under the same
 * declarations has what was written since its last sweep and left
 * unindexed — by a node still running without them — indexed.
 */
export const installSqliteErasure = (
	options: InstallOptions,
): Effect.Effect<void, DataError, SqliteDatabase> =>
	Effect.flatMap(SqliteDatabase, (db) => {
		const statements = installStatements(options);
		const expected = coverageOf(options.sources);

		const run = (statement: BatchStatement) =>
			db.run(statement.sql, ...(statement.params ?? []));

		const sweep = (
			source: ErasureSource,
			start: { readonly from: number; readonly unindexed: boolean },
		) => {
			let after = start.from;

			for (;;) {
				const rows = db.all(
					start.unindexed ? statements.unindexed : statements.all,
					source.aggregateType,
					after,
				) as ReadonlyArray<UnindexedRow>;

				if (rows.length === 0) return;

				for (const statement of statements.indexRows(source, rows)) {
					run(statement);
				}

				after = toSafeInteger(rows.at(-1)!.global_seq, "global_seq");
			}
		};

		return Effect.fromResult(
			runSqliteImmediateTransaction(db, () => {
				try {
					for (const ddl of statements.ddl) db.exec(ddl);

					if (!hasDeferredColumn(db.get(statements.ledger.definition))) {
						db.exec(statements.ledger.add);
					}

					if (!hasScrubColumn(db.get(statements.ledger.definition))) {
						db.exec(statements.ledger.addScrub);
					}

					db.exec(statements.ledger.index);

					const present = db.get(statements.eventsPresent) != null;
					const recorded = db.all(
						statements.recorded,
					) as ReadonlyArray<CoverageRow>;

					const through = present
						? toSafeInteger(
								(
									db.get(statements.maxSeq) as {
										readonly seq: number | bigint;
									}
								).seq,
								"global_seq",
							)
						: 0;

					const at = new Date().toISOString();

					for (const { source, fingerprint } of expected) {
						// An events table not made yet holds nothing to sweep.
						if (present) {
							sweep(source, sweepStart(recorded, source, fingerprint));
						}

						run(
							statements.cover(source.aggregateType, fingerprint, through, at),
						);
					}

					return Result.void;
				} catch (error) {
					return Result.fail(
						storageError("Failed to install the erasure", error),
					);
				}
			}),
		);
	});

/**
 * `installSqliteErasure`, for a store reached asynchronously. A batch holds
 * no read, so writers are not held off. Each source's sweep goes through
 * the position read before it began, which the coverage records; it then
 * sweeps once more for what is unindexed past that position, and records
 * where that pass began. A writer that looked for the index before it
 * existed, and commits after, lands past the recorded position, where the
 * next run sweeps from: run it again once every writer has the index and
 * the declarations, and what they missed is indexed then.
 */
export const installSqliteAsyncErasure = (
	options: InstallOptions,
): Effect.Effect<void, DataError, SqliteAsyncDatabase> =>
	Effect.flatMap(SqliteAsyncDatabase, (db) =>
		Effect.tryPromise({
			try: async () => {
				const statements = installStatements(options);
				const expected = coverageOf(options.sources);

				for (const ddl of statements.ddl) await db.exec(ddl);

				if (!hasDeferredColumn(await db.get(statements.ledger.definition))) {
					await db.exec(statements.ledger.add);
				}

				if (!hasScrubColumn(await db.get(statements.ledger.definition))) {
					await db.exec(statements.ledger.addScrub);
				}

				await db.exec(statements.ledger.index);

				if ((await db.get(statements.eventsPresent)) == null) {
					const at = new Date().toISOString();

					if (expected.length > 0) {
						await db.batch(
							expected.map(({ source, fingerprint }) =>
								statements.cover(source.aggregateType, fingerprint, 0, at),
							),
						);
					}

					return;
				}

				const top = async () =>
					toSafeInteger(
						(await db.get<{ readonly seq: number | bigint }>(statements.maxSeq))
							?.seq ?? 0,
						"global_seq",
					);

				const sweep = async (
					source: ErasureSource,
					from: number,
					unindexed: boolean,
				) => {
					let after = from;

					for (;;) {
						const rows = await db.all<UnindexedRow>(
							unindexed ? statements.unindexed : statements.all,
							source.aggregateType,
							after,
						);

						if (rows.length === 0) return;

						const batch = statements.indexRows(source, rows);

						if (batch.length > 0) await db.batch(batch);

						after = toSafeInteger(rows.at(-1)!.global_seq, "global_seq");
					}
				};

				const recorded = await db.all<CoverageRow>(statements.recorded);

				for (const { source, fingerprint } of expected) {
					const start = sweepStart(recorded, source, fingerprint);
					const through = await top();

					await sweep(source, start.from, start.unindexed);
					await db.batch([
						statements.cover(
							source.aggregateType,
							fingerprint,
							through,
							new Date().toISOString(),
						),
					]);

					// What landed during the sweep, from a writer that had not
					// seen the index yet.
					const again = await top();

					await sweep(source, through, true);
					await db.batch([
						statements.cover(
							source.aggregateType,
							fingerprint,
							again,
							new Date().toISOString(),
						),
					]);
				}
			},
			catch: (error) => storageError("Failed to install the erasure", error),
		}),
	);

interface LedgerRow {
	readonly subject: string;
	readonly requested_at: string;
	readonly forgotten_at: string | null;
	readonly deferred_until: string | null;
	/** 1 once a scrub was asked for; absent from a ledger not brought up. */
	readonly scrub?: number | bigint | null | undefined;
}

interface MarkerRow {
	readonly version: number | bigint;
	readonly event_type: string;
	readonly schema_version: number | bigint;
	readonly payload: string;
}

/** What the inline projections need, beside the database this service has. */
export type SqliteInlineProjectionServices<P> =
	P extends Projection<any, infer R, any> ? Exclude<R, SqliteDatabase> : never;

/** The dates the ledger is closed with: a replay's are the entry's own. */
interface LedgerDates {
	readonly requestedAt?: string | undefined;
	readonly forgottenAt?: string | undefined;
	/** Whether this forget, or the entry a replay is given, asks for a scrub. */
	readonly scrub?: boolean | undefined;
}

/** One page of what the sweeper reads, as either face reads it. */
interface RetentionPageRow {
	readonly aggregate_id: string;
	readonly first_at: string;
	readonly last_at: string;
}

/**
 * The sweeper's statements: a page of candidates, then their closing
 * events, their subjects not yet forgotten and whether they are live, each
 * over the page's ids, and the archive of one aggregate.
 */
const retentionStatements = (eventsTable: string, subjectsTable: string) => {
	const forgotten = `EXISTS (SELECT 1 FROM ${eventsTable} AS m WHERE m.aggregate_type = '${forgottenStream}' AND m.aggregate_id = x.subject AND m.event_type = 'SubjectForgotten')`;
	const inPage = "(SELECT value FROM json_each(?))";

	return {
		retentionPage: (
			plan: RetentionPlan,
			cutoff: Date,
			afterId: string | undefined,
			limit: number,
		): BatchStatement => {
			const forgets = plan.forgets
				? `EXISTS (SELECT 1 FROM ${eventsTable} AS s JOIN ${subjectsTable} AS x ON x.event_id = s.event_id WHERE s.aggregate_type = ? AND s.aggregate_id = g.aggregate_id AND NOT ${forgotten})`
				: "0";

			const archives = plan.archives
				? `EXISTS (SELECT 1 FROM ${eventsTable} AS a WHERE a.aggregate_type = ? AND a.aggregate_id = g.aggregate_id AND a.archived = 0)`
				: "0";

			return {
				sql: `SELECT g.aggregate_id, g.first_at, g.last_at FROM (SELECT e.aggregate_id AS aggregate_id, min(e.occurred_at) AS first_at, max(e.occurred_at) AS last_at FROM ${eventsTable} AS e WHERE e.aggregate_type = ?${afterId === undefined ? "" : " AND e.aggregate_id > ?"} GROUP BY e.aggregate_id HAVING min(e.occurred_at) <= ?) AS g WHERE ${forgets} OR ${archives} ORDER BY g.aggregate_id LIMIT ?`,
				params: [
					plan.aggregateType,
					...(afterId === undefined ? [] : [afterId]),
					cutoff.toISOString(),
					...(plan.forgets ? [plan.aggregateType] : []),
					...(plan.archives ? [plan.aggregateType] : []),
					limit,
				],
			};
		},
		retentionClosing: (
			plan: RetentionPlan,
			ids: ReadonlyArray<string>,
		): BatchStatement => ({
			sql: `SELECT aggregate_id, event_type, max(occurred_at) AS at FROM ${eventsTable} WHERE aggregate_type = ? AND aggregate_id IN ${inPage} AND event_type IN ${inPage} GROUP BY aggregate_id, event_type`,
			params: [
				plan.aggregateType,
				JSON.stringify(ids),
				JSON.stringify(plan.closingEvents),
			],
		}),
		retentionSubjects: (
			plan: RetentionPlan,
			ids: ReadonlyArray<string>,
		): BatchStatement => ({
			sql: `SELECT DISTINCT s.aggregate_id, s.event_type, x.subject, x.paths FROM ${eventsTable} AS s JOIN ${subjectsTable} AS x ON x.event_id = s.event_id WHERE s.aggregate_type = ? AND s.aggregate_id IN ${inPage} AND NOT ${forgotten}`,
			params: [plan.aggregateType, JSON.stringify(ids)],
		}),
		retentionOfSubject: (
			plan: RetentionPlan,
			subject: string,
		): BatchStatement => ({
			sql: `SELECT e.aggregate_id AS aggregate_id, min(e.occurred_at) AS first_at, max(e.occurred_at) AS last_at FROM ${eventsTable} AS e WHERE e.aggregate_type = ? AND e.aggregate_id IN (SELECT s.aggregate_id FROM ${eventsTable} AS s JOIN ${subjectsTable} AS x ON x.event_id = s.event_id WHERE x.subject = ? AND s.aggregate_type = ?) GROUP BY e.aggregate_id ORDER BY e.aggregate_id`,
			params: [plan.aggregateType, subject, plan.aggregateType],
		}),
		retentionSubjectOf: (
			plan: RetentionPlan,
			subject: string,
		): BatchStatement => ({
			sql: `SELECT DISTINCT s.aggregate_id, s.event_type, x.subject, x.paths FROM ${eventsTable} AS s JOIN ${subjectsTable} AS x ON x.event_id = s.event_id WHERE s.aggregate_type = ? AND x.subject = ?`,
			params: [plan.aggregateType, subject],
		}),
		retentionLive: (
			plan: RetentionPlan,
			ids: ReadonlyArray<string>,
		): BatchStatement => ({
			sql: `SELECT DISTINCT aggregate_id FROM ${eventsTable} WHERE aggregate_type = ? AND aggregate_id IN ${inPage} AND archived = 0`,
			params: [plan.aggregateType, JSON.stringify(ids)],
		}),
		archive: (aggregateType: string, aggregateId: string): BatchStatement => ({
			sql: `UPDATE ${eventsTable} SET archived = 1 WHERE aggregate_type = ? AND aggregate_id = ? AND archived = 0`,
			params: [aggregateType, aggregateId],
		}),
	};
};

/**
 * The sweeper's reads and its archive over one face: `all` answers a
 * statement's rows, `change` how many rows it changed.
 */
const retentionStoreOf = (
	statements: ReturnType<typeof retentionStatements> & {
		readonly deferredPage: (
			at: Date,
			after: DeferredRequest | undefined,
			limit: number,
		) => BatchStatement;
		readonly redefer: (subject: string, until: Date) => BatchStatement;
	},
	all: (
		statement: BatchStatement,
	) => Effect.Effect<ReadonlyArray<unknown>, DataError>,
	change: (statement: BatchStatement) => Effect.Effect<number, DataError>,
): Omit<RetentionStore<never>, "forget"> => {
	/** A page's closing events, subjects and liveness, read over its ids. */
	const enrich = (
		plan: RetentionPlan,
		page: ReadonlyArray<RetentionPageRow>,
		subjectOnly: string | undefined,
	) =>
		Effect.gen(function* () {
			if (page.length === 0) return [];

			const ids = page.map((row) => row.aggregate_id);

			const closing = (
				plan.closingEvents.length === 0
					? []
					: yield* all(statements.retentionClosing(plan, ids))
			) as ReadonlyArray<{
				readonly aggregate_id: string;
				readonly event_type: string;
				readonly at: string;
			}>;

			const subjects = (
				subjectOnly !== undefined
					? yield* all(statements.retentionSubjectOf(plan, subjectOnly))
					: plan.forgets
						? yield* all(statements.retentionSubjects(plan, ids))
						: []
			) as ReadonlyArray<{
				readonly aggregate_id: string;
				readonly event_type: string;
				readonly subject: string;
				readonly paths: string;
			}>;

			const live = new Set(
				(
					(plan.archives && subjectOnly === undefined
						? yield* all(statements.retentionLive(plan, ids))
						: []) as ReadonlyArray<{ readonly aggregate_id: string }>
				).map((row) => row.aggregate_id),
			);

			return page.map((row): RetentionCandidate => ({
				aggregateId: row.aggregate_id,
				firstAt: new Date(row.first_at),
				lastAt: new Date(row.last_at),
				closing: new Map(
					closing
						.filter((entry) => entry.aggregate_id === row.aggregate_id)
						.map((entry) => [entry.event_type, new Date(entry.at)]),
				),
				live: live.has(row.aggregate_id),
				subjects: subjects
					.filter((entry) => entry.aggregate_id === row.aggregate_id)
					.map((entry) => ({
						subject: entry.subject,
						eventType: entry.event_type,
						paths: JSON.parse(entry.paths) as ReadonlyArray<string>,
					})),
			}));
		});

	return {
		candidates: (plan, cutoff, afterId, limit) =>
			Effect.flatMap(
				all(statements.retentionPage(plan, cutoff, afterId, limit)),
				(page) =>
					enrich(plan, page as ReadonlyArray<RetentionPageRow>, undefined),
			),
		subjectCandidates: (plan, subject) =>
			Effect.flatMap(
				all(statements.retentionOfSubject(plan, subject)),
				(page) =>
					enrich(plan, page as ReadonlyArray<RetentionPageRow>, subject),
			),
		deferredRequests: (at, after, limit) =>
			Effect.map(all(statements.deferredPage(at, after, limit)), (rows) =>
				(
					rows as ReadonlyArray<{
						readonly subject: string;
						readonly deferred_until: string;
					}>
				).map((row) => ({
					subject: row.subject,
					until: new Date(row.deferred_until),
				})),
			),
		redefer: (subject, until) =>
			Effect.asVoid(change(statements.redefer(subject, until))),
		archive: (aggregateType, aggregateId) =>
			Effect.map(
				change(statements.archive(aggregateType, aggregateId)),
				(changed) => changed > 0,
			),
	};
};

/**
 * Every statement of one `forget`, the same on either face: the key, the
 * marker, the snapshots and the ledger. The marker goes in with a plain
 * insert, so the stream's version guard refuses a second one, and the rest
 * of its transaction or batch with it.
 */
const makeStatements = <P>(options: SqliteErasureOptions<P>) => {
	const eventsTable = options.eventsTable ?? "events";
	const subjectsTable = eventSubjectsTableName(eventsTable);
	const coverageTable = sqliteSubjectsCoverageTableName(eventsTable);
	const keysTable = tableOf(options.keysTable);
	const restrictionsTable = tableOf(
		options.restrictionsTable ?? DEFAULT_SUBJECT_RESTRICTIONS_TABLE,
	);

	const holdsName = options.holdsTable ?? DEFAULT_RETENTION_HOLDS_TABLE;
	const holdsTable = tableOf(holdsName);

	const ledgerTable = tableOf(options.ledgerTable ?? DEFAULT_LEDGER_TABLE);
	const snapshots = options.snapshots ?? [];

	const aggregatesOf = `SELECT e.aggregate_id FROM ${eventsTable} AS e JOIN ${subjectsTable} AS x ON x.event_id = e.event_id WHERE x.subject = ? AND e.aggregate_type = ?`;
	const aggregatesOfSubject = `SELECT DISTINCT e.aggregate_type, e.aggregate_id FROM ${eventsTable} AS e JOIN ${subjectsTable} AS x ON x.event_id = e.event_id WHERE x.subject = ?`;
	const tagsTable = eventTagsTableName(eventsTable);
	const personalTable = eventPersonalTagsTableName(eventsTable);
	const keptValuesTableBare =
		options.keptValuesTable ?? DEFAULT_KEPT_VALUES_TABLE;

	const keptValuesTable = tableOf(keptValuesTableBare);

	const allAggregatesOf = `SELECT e.aggregate_type, e.aggregate_id FROM ${eventsTable} AS e JOIN ${subjectsTable} AS x ON x.event_id = e.event_id WHERE x.subject = ?`;

	return {
		eventsTable,
		keptValuesTable,
		keptValuesTableName: keptValuesTableBare,
		/** Present on a log whose tags tables know personal tags. */
		personalTagsPresent: `SELECT name FROM sqlite_master WHERE type = 'table' AND name = '${personalTable.replaceAll("'", "''")}'`,
		/** Present once the kept-apart values table was installed. */
		keptValuesPresent: `SELECT name FROM sqlite_master WHERE type = 'table' AND name = '${keptValuesTableBare.replaceAll("'", "''")}'`,
		deleteKeptValues: (subject: string): BatchStatement => ({
			sql: `DELETE FROM ${keptValuesTable} WHERE subject = ?`,
			params: [subject],
		}),
		keptCandidateRows: `SELECT owner, fields FROM ${keptValuesTable} WHERE subject = ? AND owner NOT LIKE 'snapshot:%' ORDER BY owner`,
		keptCandidateRow: `SELECT owner, fields FROM ${keptValuesTable} WHERE subject = ? AND owner = ? AND owner NOT LIKE 'snapshot:%'`,
		updateKeptRow: (
			owner: string,
			subject: string,
			fields: string,
			at: string,
		): BatchStatement => ({
			sql: `UPDATE ${keptValuesTable} SET fields = ?, written_at = ? WHERE owner = ? AND subject = ?`,
			params: [fields, at, owner, subject],
		}),
		deleteSnapshotKeptValues: (subject: string): BatchStatement => ({
			sql: `DELETE FROM ${keptValuesTable} WHERE (subject = ? AND owner LIKE 'snapshot:%') OR owner IN (SELECT 'snapshot:' || a.aggregate_type || ':' || a.aggregate_id FROM (${allAggregatesOf}) AS a)`,
			params: [subject, subject],
		}),
		keptRowsOf: `SELECT owner, aggregate_type, aggregate_id FROM ${keptValuesTable} WHERE subject = ? ORDER BY owner`,
		correctedVersion: `SELECT coalesce(max(version), 0) AS version FROM ${eventsTable} WHERE aggregate_type = ? AND aggregate_id = ?`,
		correctedMarker: (
			eventId: string,
			subject: string,
			version: number,
			payload: Schema.Json,
			actor: string,
			at: string,
		): BatchStatement => ({
			sql: `INSERT INTO ${eventsTable} (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at) VALUES (?, ?, ?, ?, 'SubjectCorrected', 1, ?, ?, ?)`,
			params: [
				eventId,
				correctedStream,
				subject,
				version,
				JSON.stringify(payload),
				JSON.stringify(markerMetadata(actor)),
				at,
			],
		}),
		/**
		 * The subject's personal tags, then every row naming those tags: the
		 * first statement's changes are the tags deleted. A row-value `IN`,
		 * not a correlated `EXISTS`, so both find the rows through
		 * `<events>_personal_tags_by_subject` and the primary keys instead of
		 * scanning either table.
		 */
		deletePersonalTags: (subject: string): ReadonlyArray<BatchStatement> => [
			{
				sql: `DELETE FROM ${tagsTable} WHERE (global_seq, tag) IN (SELECT global_seq, tag FROM ${personalTable} WHERE subject = ?)`,
				params: [subject],
			},
			{
				sql: `DELETE FROM ${personalTable} WHERE (global_seq, tag) IN (SELECT global_seq, tag FROM ${personalTable} WHERE subject = ?)`,
				params: [subject],
			},
		],
		subjectsTable,
		ledgerTable,
		snapshots,
		covered: `SELECT 1 AS found FROM sqlite_master AS m WHERE m.type = 'table' AND m.name = '${coverageTable.replaceAll("'", "''")}' AND EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '${subjectsTable.replaceAll("'", "''")}')`,
		coverageRows: `SELECT aggregate_type, fingerprint FROM ${coverageTable}`,
		markerRows: `SELECT version, event_type, schema_version, payload FROM ${eventsTable} WHERE aggregate_type = ? AND aggregate_id = ? ORDER BY version`,
		readRestriction: `SELECT subject, restricted_at FROM ${restrictionsTable} WHERE subject = ?`,
		insertRestriction: (
			subject: string,
			at: string,
			restrictOptions: RestrictionOptions,
		): BatchStatement => ({
			sql: `INSERT INTO ${restrictionsTable} (subject, restricted_at, reason, actor) VALUES (?, ?, ?, ?)`,
			params: [subject, at, restrictOptions.reason, restrictOptions.actor],
		}),
		deleteRestriction: (subject: string): BatchStatement => ({
			sql: `DELETE FROM ${restrictionsTable} WHERE subject = ?`,
			params: [subject],
		}),
		/** Present on a store installed with the holds table. */
		holdsPresent: `SELECT name FROM sqlite_master WHERE type = 'table' AND name = '${holdsName.replaceAll("'", "''")}'`,
		aggregatesOfSubject,
		findSubjectHold: (subject: string): BatchStatement => ({
			sql: `SELECT subject, aggregate_type, aggregate_id, reason, actor, placed_at FROM ${holdsTable} WHERE subject = ?`,
			params: [subject],
		}),
		findAggregateHold: (
			aggregateType: string,
			aggregateId: string,
		): BatchStatement => ({
			sql: `SELECT subject, aggregate_type, aggregate_id, reason, actor, placed_at FROM ${holdsTable} WHERE aggregate_type = ? AND aggregate_id = ?`,
			params: [aggregateType, aggregateId],
		}),
		insertSubjectHold: (
			subject: string,
			reason: string,
			actor: string,
			at: string,
		): BatchStatement => ({
			sql: `INSERT INTO ${holdsTable} (subject, aggregate_type, aggregate_id, reason, actor, placed_at) VALUES (?, NULL, NULL, ?, ?, ?)`,
			params: [subject, reason, actor, at],
		}),
		insertAggregateHold: (
			aggregateType: string,
			aggregateId: string,
			reason: string,
			actor: string,
			at: string,
		): BatchStatement => ({
			sql: `INSERT INTO ${holdsTable} (subject, aggregate_type, aggregate_id, reason, actor, placed_at) VALUES (NULL, ?, ?, ?, ?, ?)`,
			params: [aggregateType, aggregateId, reason, actor, at],
		}),
		deleteSubjectHold: (subject: string): BatchStatement => ({
			sql: `DELETE FROM ${holdsTable} WHERE subject = ?`,
			params: [subject],
		}),
		deleteAggregateHold: (
			aggregateType: string,
			aggregateId: string,
		): BatchStatement => ({
			sql: `DELETE FROM ${holdsTable} WHERE aggregate_type = ? AND aggregate_id = ?`,
			params: [aggregateType, aggregateId],
		}),
		/**
		 * Fails the batch when a hold stands over the subject: its own
		 * hold, or one over an aggregate `aggregates` names for it. A
		 * batch holds no read, so the guard carries the check inside it —
		 * like `guardNotForgotten` — and the batch writes nothing when a
		 * hold row exists. Only added when the holds table is there.
		 */
		guardNotHeld: (
			subject: string,
			aggregates: ReadonlyArray<{
				readonly aggregate_type: string;
				readonly aggregate_id: string;
			}>,
		): BatchStatement => {
			const conditions = ["h.subject = ?"];
			const params: Array<string> = [subject];

			for (const aggregate of aggregates) {
				conditions.push("(h.aggregate_type = ? AND h.aggregate_id = ?)");
				params.push(aggregate.aggregate_type, aggregate.aggregate_id);
			}

			return {
				sql: `INSERT INTO ${holdsTable} (subject, aggregate_type, aggregate_id, reason, actor, placed_at) SELECT NULL, NULL, NULL, NULL, NULL, NULL WHERE EXISTS (SELECT 1 FROM ${holdsTable} AS h WHERE ${conditions.join(" OR ")})`,
				params,
			};
		},
		guardNotForgotten: (subject: string): BatchStatement => ({
			sql: `INSERT INTO ${keysTable} (subject,version,key_id,wrapped_key,wrapped_by,created_at) SELECT ?,NULL,'',NULL,'','' WHERE EXISTS (SELECT 1 FROM ${keysTable} WHERE subject = ? AND destroyed_at IS NOT NULL)`,
			params: [subject, subject],
		}),
		destroyKey: (
			subject: string,
			at: string,
		): ReadonlyArray<BatchStatement> => [
			{
				sql: `INSERT INTO ${keysTable} (subject,version,key_id,wrapped_key,wrapped_by,created_at,destroyed_at) VALUES (?,1,?,NULL,'',?,?) ON CONFLICT(subject,version) DO NOTHING`,
				params: [subject, crypto.randomUUID(), at, at],
			},
			{
				sql: `UPDATE ${keysTable} SET wrapped_key = NULL, destroyed_at = ? WHERE subject = ? AND destroyed_at IS NULL`,
				params: [at, subject],
			},
		],
		subjectMarker: (
			eventId: string,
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
			at: string,
		): BatchStatement => ({
			sql: `INSERT INTO ${eventsTable} (event_id, aggregate_type, aggregate_id, version, event_type, schema_version, payload, metadata, occurred_at) VALUES (?, ?, ?, ?, ?, 1, ?, ?, ?)`,
			params: [
				eventId,
				forgottenStream,
				subject,
				version,
				eventType,
				JSON.stringify(payload),
				JSON.stringify(markerMetadata(actor)),
				at,
			],
		}),
		deleteSnapshots: (subject: string): ReadonlyArray<BatchStatement> =>
			snapshots.map((snapshot) => ({
				sql: `DELETE FROM ${snapshot.table} WHERE aggregate_id IN (${aggregatesOf})`,
				params: [subject, snapshot.aggregateType],
			})),
		// The earlier date wins: a second forget keeps the first, and a
		// replay brings back the entry's own.
		closeRequest: (
			subject: string,
			at: string,
			dates: LedgerDates,
		): BatchStatement => ({
			sql: `INSERT INTO ${ledgerTable} (subject, requested_at, forgotten_at, scrub) VALUES (?, ?, ?, ?) ON CONFLICT(subject) DO UPDATE SET requested_at = min(requested_at, excluded.requested_at), forgotten_at = CASE WHEN forgotten_at IS NULL THEN excluded.forgotten_at ELSE min(forgotten_at, excluded.forgotten_at) END, scrub = max(scrub, excluded.scrub)`,
			params: [
				subject,
				dates.requestedAt ?? dates.forgottenAt ?? at,
				dates.forgottenAt ?? at,
				dates.scrub === true ? 1 : 0,
			],
		}),
		openRequest: (subject: string, at: string): BatchStatement => ({
			sql: `INSERT INTO ${ledgerTable} (subject, requested_at) VALUES (?, ?) ON CONFLICT(subject) DO NOTHING`,
			params: [subject, at],
		}),
		// A request met already keeps its dates.
		deferRequest: (
			subject: string,
			at: string,
			until: Date,
			scrub: boolean,
		): BatchStatement => ({
			sql: `INSERT INTO ${ledgerTable} (subject, requested_at, deferred_until, scrub) VALUES (?, ?, ?, ?) ON CONFLICT(subject) DO UPDATE SET deferred_until = CASE WHEN forgotten_at IS NULL THEN excluded.deferred_until ELSE deferred_until END, scrub = max(scrub, excluded.scrub)`,
			params: [subject, at, until.toISOString(), scrub ? 1 : 0],
		}),
		redefer: (subject: string, until: Date): BatchStatement => ({
			sql: `UPDATE ${ledgerTable} SET deferred_until = ? WHERE subject = ? AND forgotten_at IS NULL`,
			params: [until.toISOString(), subject],
		}),
		deferredPage: (
			at: Date,
			after: DeferredRequest | undefined,
			limit: number,
		): BatchStatement => ({
			sql: `SELECT subject, deferred_until FROM ${ledgerTable} WHERE forgotten_at IS NULL AND deferred_until IS NOT NULL AND deferred_until <= ?${
				after === undefined
					? ""
					: " AND (deferred_until > ? OR (deferred_until = ? AND subject > ?))"
			} ORDER BY deferred_until, subject LIMIT ?`,
			params: [
				at.toISOString(),
				...(after === undefined
					? []
					: [
							after.until.toISOString(),
							after.until.toISOString(),
							after.subject,
						]),
				limit,
			],
		}),
		readRequest: `SELECT subject, requested_at, forgotten_at, deferred_until, scrub FROM ${ledgerTable} WHERE subject = ?`,
		listRequests: (status: ErasureStatus) =>
			`SELECT subject, requested_at, forgotten_at, deferred_until, scrub FROM ${ledgerTable}${
				status === "open"
					? " WHERE forgotten_at IS NULL AND deferred_until IS NULL"
					: status === "deferred"
						? " WHERE forgotten_at IS NULL AND deferred_until IS NOT NULL"
						: status === "met" || status === "done"
							? " WHERE forgotten_at IS NOT NULL"
							: ""
			} ORDER BY requested_at, subject`,
		namedEvents: `SELECT event_id FROM ${subjectsTable} WHERE subject = ?`,
		indexedEvents: `SELECT e.event_id, e.aggregate_type, e.aggregate_id, e.event_type, e.schema_version, e.payload, x.paths FROM ${eventsTable} AS e JOIN ${subjectsTable} AS x ON x.event_id = e.event_id WHERE x.subject = ? ORDER BY e.global_seq`,
		...retentionStatements(eventsTable, subjectsTable),
		snapshotRows: (snapshot: SqliteSnapshotTable) =>
			`SELECT aggregate_id, payload FROM ${snapshot.table} WHERE aggregate_id IN (${aggregatesOf}) ORDER BY aggregate_id, version`,
	};
};

const markerMetadata = (actor: string) => ({
	correlationId: crypto.randomUUID(),
	causationId: null,
	actor,
});

const subjectMarkerEvent = (
	eventId: string,
	globalSeq: number,
	subject: string,
	version: number,
	eventType:
		| "SubjectForgotten"
		| "SubjectRestricted"
		| "SubjectRestrictionLifted",
	payload: Schema.Json,
	actor: string,
	at: string,
): StoredEvent => ({
	globalSeq,
	eventId,
	aggregateType: forgottenStream,
	aggregateId: subject,
	version,
	eventType,
	schemaVersion: 1,
	payload,
	metadata: markerMetadata(actor),
	occurredAt: new Date(at),
});

const correctedMarkerEvent = (
	eventId: string,
	globalSeq: number,
	subject: string,
	version: number,
	payload: Schema.Json,
	actor: string,
	at: string,
): StoredEvent => ({
	globalSeq,
	eventId,
	aggregateType: correctedStream,
	aggregateId: subject,
	version,
	eventType: "SubjectCorrected",
	schemaVersion: 1,
	payload,
	metadata: markerMetadata(actor),
	occurredAt: new Date(at),
});

interface KeptCandidateRow {
	readonly owner: string;
	readonly fields: string;
}

interface KeptRemainderRow {
	readonly owner: string;
	readonly aggregate_type: string;
	readonly aggregate_id: string;
}

interface RestrictionRow {
	readonly subject: string;
	readonly restricted_at: string;
}

/**
 * Inspects a subject's `$subject` stream: validates every event is a framework
 * lifecycle marker, reports whether `SubjectForgotten` is already present, and
 * answers the next version to append.
 */
const inspectSubjectStream = (
	subject: string,
	rows: ReadonlyArray<MarkerRow>,
): Result.Result<
	{ readonly forgotten: boolean; readonly nextVersion: number },
	DataError
> => {
	let forgotten = false;
	let lastVersion = 0;

	for (const row of rows) {
		const candidate = (() => {
			try {
				return {
					aggregateType: forgottenStream,
					aggregateId: subject,
					version: Number(row.version),
					eventType: row.event_type,
					schemaVersion: Number(row.schema_version),
					payload: JSON.parse(row.payload) as unknown,
				};
			} catch {
				return undefined;
			}
		})();

		if (candidate === undefined || !isSubjectMarker(candidate, subject)) {
			return Result.fail(
				storageError(
					`The stream ${forgottenStream}/${subject} holds an event that is not the framework's marker: forget will not take it for one`,
					undefined,
				),
			);
		}

		if (isForgottenMarker(candidate, subject)) forgotten = true;

		lastVersion = Math.max(lastVersion, candidate.version);
	}

	return Result.succeed({ forgotten, nextVersion: lastVersion + 1 });
};

const requestOf = (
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
				row.deferred_until == null ? undefined : new Date(row.deferred_until),
			heldReason,
			scrub: Number(row.scrub ?? 0) === 1,
		},
		now,
	);

/** An event the index names as the subject's, as the verification reads it. */
interface IndexedRow {
	readonly event_id: string;
	readonly aggregate_type: string;
	readonly aggregate_id: string;
	readonly event_type: string;
	readonly schema_version: number | bigint;
	readonly payload: string;
	readonly paths: string;
}

/** The sources and snapshot codecs the verification reads stored rows by. */
interface Reading {
	readonly sources: ReadonlyMap<string, ErasureSource>;
	readonly codecs: ReadonlyMap<string, Schema.Top>;
	/** Whether a scrub covers the events of an aggregate type. */
	readonly scrubs: (aggregateType: string) => boolean;
}

const readingOf = (
	sources: ReadonlyArray<ErasureSource>,
	rules: CategoryRetentionRules | undefined,
): Reading => ({
	sources: new Map(sources.map((source) => [source.aggregateType, source])),
	codecs: snapshotCodecs(sources),
	scrubs: scrubCoverage(sources, rules),
});

/** What `verifyForgotten` reads, the same on either face. */
const verification = (
	subject: string,
	reading: Reading,
	read: {
		readonly indexed: ReadonlyArray<IndexedRow>;
		readonly keys: SubjectKeyEvidence;
		readonly snapshots: ReadonlyArray<{
			readonly table: string;
			readonly aggregateType: string;
			readonly aggregateId: string;
			readonly payload: string;
		}>;
		readonly kept: ReadonlyArray<KeptRemainderRow>;
		readonly keptTable: string;
		readonly request: LedgerRow | undefined;
		readonly heldReason?: string | undefined;
	},
	now: number,
): ErasureVerification => {
	const remaining: Array<ErasureRemainder> = [];
	const scrubbed = Number(read.request?.scrub ?? 0) === 1;

	for (const row of read.indexed) {
		const source = reading.sources.get(row.aggregate_type);

		// Kept-apart events hold references, not sealed values: what remains
		// of them is the values table, read below.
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
				...read.keys,
				scrubbed: scrubbed && reading.scrubs(row.aggregate_type),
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

	for (const row of read.snapshots) {
		const source = reading.sources.get(row.aggregateType);

		if (source !== undefined && isKeptApartProtection(source.protect)) {
			continue;
		}

		const reason = snapshotRemainder(
			JSON.parse(row.payload) as Schema.Json,
			row.aggregateId,
			subject,
			reading.codecs.get(row.aggregateType),
			read.keys,
		);

		if (reason !== undefined) {
			remaining.push({
				kind: "snapshot",
				table: row.table,
				aggregate: [row.aggregateType, row.aggregateId] as const,
				reason,
			});
		}
	}

	for (const row of read.kept) {
		if (row.owner.startsWith("snapshot:")) {
			remaining.push({
				kind: "snapshot",
				table: read.keptTable,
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

	return {
		subject,
		remaining,
		request:
			read.request === undefined
				? undefined
				: requestOf(read.request, now, read.heldReason),
	};
};

const refuseUnprotected = (sources: ReadonlyArray<ErasureSource>) =>
	Effect.try({
		try: () => refuseUnprotectedSources(sources),
		catch: (error) =>
			storageError(
				error instanceof Error ? error.message : String(error),
				error,
			),
	});

const warnUnretained = (
	sources: ReadonlyArray<ErasureSource>,
	retention: CategoryRetentionRules | undefined,
) =>
	warnUnretainedSources(sources, { retention }).pipe(
		Effect.mapError((error) => storageError(error.message, error)),
	);

/** The subject's keys, as the verification weighs them. */
const keyEvidence = (
	keys: SubjectKeys,
	keyStore: SubjectKeyStore,
	subject: string,
) =>
	Effect.gen(function* () {
		const status = yield* keys.status(subject);
		const versions = yield* keyStore.versions(subject);

		return {
			keyIds: new Set(versions.map((row) => row.keyId)),
			destroyed: status.state !== "active",
		} satisfies SubjectKeyEvidence;
	});

/**
 * Forgetting, the ledger and the evidence on synchronous SQLite: `forget` is
 * one immediate transaction, so nothing else writes between the key, the
 * marker and the snapshots. An append reads the key row in its own
 * transaction, so one after the `forget` fails with `SubjectForgotten`. An
 * inline projection's `forget` runs synchronously in that transaction; one
 * that suspends is stopped before the transaction rolls back, so it cannot
 * write after.
 */
export const makeSqliteErasure = <
	P extends Projection<any, any, any> = Projection<never, never>,
>(
	given: SqliteErasureOptions<P>,
): Effect.Effect<
	SqliteErasure<SqliteInlineProjectionServices<P>>,
	DataError,
	SqliteDatabase | SubjectKeys | SubjectKeyStore
> =>
	Effect.gen(function* () {
		const options = {
			...given,
			sources: yield* erasureSourcesUnderPrivacy(
				given.sources,
				"syncTransform",
			),
		};

		yield* refuseUnprotected(options.sources);
		yield* warnUnretained(options.sources, options.retention);

		const db = yield* SqliteDatabase;
		const keys = yield* SubjectKeys;
		const keyStore = yield* SubjectKeyStore;
		const statements = makeStatements(options);
		const inline = options.projections ?? [];
		const reading = readingOf(options.sources, options.retention);
		const expected = coverageOf(options.sources);
		const keptTable = statements.keptValuesTableName;

		const needsValues = options.sources.some((source) =>
			isKeptApartProtection(source.protect),
		);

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

		const attempt = <A>(message: string, run: () => A) =>
			Effect.try({
				try: run,
				catch: (error): DataError => storageError(message, error),
			});

		const run = (statement: BatchStatement): number => {
			db.run(statement.sql, ...(statement.params ?? []));

			return toSafeInteger(
				(
					db.get("SELECT changes() AS changes") as {
						readonly changes: number | bigint;
					}
				).changes,
				"changes",
			);
		};

		const holdOf = (statement: BatchStatement): HoldRow | undefined =>
			(db.get(statement.sql, ...(statement.params ?? [])) as
				| HoldRow
				| null
				| undefined) ?? undefined;

		/**
		 * The standing hold's reason over the subject: its own hold, or one
		 * over an aggregate the index names for it. The transaction is
		 * already serialised, so the check joins it.
		 */
		const syncHeldReasonOf = (subject: string): string | undefined => {
			if (db.get(statements.holdsPresent) == null) return undefined;

			const direct = holdOf(statements.findSubjectHold(subject));

			if (direct !== undefined) return direct.reason;

			let aggregates: ReadonlyArray<{
				readonly aggregate_type: string;
				readonly aggregate_id: string;
			}>;

			try {
				aggregates = db.all(
					statements.aggregatesOfSubject,
					subject,
				) as ReadonlyArray<{
					readonly aggregate_type: string;
					readonly aggregate_id: string;
				}>;
			} catch {
				return undefined;
			}

			for (const aggregate of aggregates) {
				const hold = holdOf(
					statements.findAggregateHold(
						aggregate.aggregate_type,
						aggregate.aggregate_id,
					),
				);

				if (hold !== undefined) return hold.reason;
			}

			return undefined;
		};

		const syncAggregateHoldReasonOf = (
			aggregateType: string,
			aggregateId: string,
		): string | undefined => {
			if (db.get(statements.holdsPresent) == null) return undefined;

			return holdOf(statements.findAggregateHold(aggregateType, aggregateId))
				?.reason;
		};

		let covered = expected.length === 0;

		const requireCoverage = Effect.suspend(() =>
			covered
				? Effect.void
				: Effect.flatMap(
						attempt("Failed to read the subject index", () =>
							db.get(statements.covered) == null
								? expected.map((entry) => entry.source.aggregateType)
								: uncoveredTypes(
										expected,
										db.all(
											statements.coverageRows,
										) as ReadonlyArray<CoverageRow>,
									),
						),
						(missing) => {
							if (missing.length > 0) {
								return Effect.fail(
									uncoveredIndex(
										statements.subjectsTable,
										"installSqliteErasure",
										missing,
									),
								);
							}

							covered = true;

							return Effect.void;
						},
					),
		);

		/** Runs the body to its end inside the open transaction, or stops it. */
		const runNow = <A>(
			effect: Effect.Effect<A, DataError, SqliteInlineProjectionServices<P>>,
			context: Context.Context<SqliteInlineProjectionServices<P>>,
		): Result.Result<A, DataError> => {
			const exit = Effect.runSyncExit(
				Effect.provide(
					Effect.provideService(effect, SqliteDatabase, db),
					context,
				),
			);

			if (Exit.isSuccess(exit)) return Result.succeed(exit.value);

			const failure = Cause.findErrorOption(exit.cause);
			const defect = Cause.squash(exit.cause);

			// A hook that suspended is still running. Stop it: what it would
			// write later lands outside the transaction about to roll back.
			if (Cause.isAsyncFiberError(defect)) defect.fiber.interruptUnsafe();

			return Result.fail(
				Option.isSome(failure)
					? failure.value
					: storageError(
							"An inline projection's forget must run synchronously and must not throw",
							defect,
						),
			);
		};

		const forgetOnce = (
			subject: string,
			forget: ForgetOptions,
			dates: LedgerDates,
		) =>
			Effect.gen(function* () {
				yield* requireCoverage;

				const context =
					yield* Effect.context<SqliteInlineProjectionServices<P>>();

				const at = new Date(yield* Clock.currentTimeMillis).toISOString();

				const body = Effect.gen(function* () {
					// A hold stops every guarded change before its first
					// write: the transaction is already serialised, so the
					// check joins it.
					const held = yield* attempt(
						`Failed to read the hold of ${subject}`,
						() => syncHeldReasonOf(subject),
					);

					if (held !== undefined) {
						return yield* Effect.fail(onHold({ subject, reason: held }));
					}

					for (const statement of statements.destroyKey(subject, at)) {
						run(statement);
					}

					run(statements.deleteRestriction(subject));

					let tagsDeleted = 0;

					if (db.get(statements.personalTagsPresent) != null) {
						const [tags, rows] = statements.deletePersonalTags(subject);

						tagsDeleted = run(tags!);
						run(rows!);
					}

					if (db.get(statements.keptValuesPresent) != null) {
						run(statements.deleteKeptValues(subject));
					}

					const stream = yield* Effect.fromResult(
						inspectSubjectStream(
							subject,
							db.all(
								statements.markerRows,
								forgottenStream,
								subject,
							) as ReadonlyArray<MarkerRow>,
						),
					);

					const appended = !stream.forgotten;

					if (appended) {
						const eventId = crypto.randomUUID();
						const payload = forgottenMarker(subject, forget);

						run(
							statements.subjectMarker(
								eventId,
								subject,
								stream.nextVersion,
								"SubjectForgotten",
								payload,
								forget.actor,
								at,
							),
						);

						const globalSeq = toSafeInteger(
							(
								db.get("SELECT last_insert_rowid() AS seq") as {
									readonly seq: number | bigint;
								}
							).seq,
							"global_seq",
						);

						const stored = subjectMarkerEvent(
							eventId,
							globalSeq,
							subject,
							stream.nextVersion,
							"SubjectForgotten",
							payload,
							forget.actor,
							at,
						);

						for (const projection of inline) {
							yield* inlineForgetFailed(
								projection.name,
								subject,
							)(applyProjection(projection, stored));
						}
					}

					let snapshotsDeleted = 0;

					for (const statement of statements.deleteSnapshots(subject)) {
						snapshotsDeleted += run(statement);
					}

					run(statements.closeRequest(subject, at, dates));

					const row = db.get(statements.readRequest, subject) as LedgerRow;

					return { appended, snapshotsDeleted, tagsDeleted, row };
				});

				const result = yield* Effect.fromResult(
					runSqliteImmediateTransaction(db, () =>
						runNow(
							Effect.catchDefect(body, (defect) =>
								Effect.fail(
									storageError(`Failed to forget ${subject}`, defect),
								),
							),
							context,
						),
					),
				);

				// The key went with the transaction: every cache lets it go,
				// and nothing is written again.
				yield* keys.evict(subject);

				const request = requestOf(result.row, Date.parse(at));

				return {
					forgotten: {
						status: "forgotten",
						subject,
						forgottenAt: request.forgottenAt ?? at,
						appended: result.appended,
						snapshotsDeleted: result.snapshotsDeleted,
						tagsDeleted: result.tagsDeleted,
					} satisfies Forgotten,
					request,
				};
			});

		const holdBody = (
			target: HoldTarget,
			place: boolean,
			holdOptions: HoldOptions,
			at: string,
		) =>
			Effect.gen(function* () {
				if (db.get(statements.holdsPresent) == null) {
					return yield* Effect.fail(
						storageError(
							`The retention holds table is missing: create it with installSqliteErasure()`,
							undefined,
						),
					);
				}

				const stream = holdStreamOf(target);

				const markers = yield* Effect.fromResult(
					inspectSubjectStream(
						stream,
						db.all(
							statements.markerRows,
							forgottenStream,
							stream,
						) as ReadonlyArray<MarkerRow>,
					),
				);

				if (place && "subject" in target && markers.forgotten) {
					return yield* Effect.fail(
						subjectForgotten(forgottenStream, target.subject),
					);
				}

				const existing =
					"subject" in target
						? holdOf(statements.findSubjectHold(target.subject))
						: holdOf(
								statements.findAggregateHold(
									target.aggregate[0],
									target.aggregate[1],
								),
							);

				if (!place) {
					if (existing === undefined) {
						return {
							kind: "released" as const,
							stream,
							releasedAt: at,
							appended: false,
						};
					}

					run(
						"subject" in target
							? statements.deleteSubjectHold(target.subject)
							: statements.deleteAggregateHold(
									target.aggregate[0],
									target.aggregate[1],
								),
					);
				} else {
					if (existing !== undefined) {
						return {
							kind: "placed" as const,
							stream,
							reason: existing.reason,
							actor: existing.actor,
							placedAt: existing.placed_at,
							appended: false,
						};
					}

					run(
						"subject" in target
							? statements.insertSubjectHold(
									target.subject,
									holdOptions.reason,
									holdOptions.actor,
									at,
								)
							: statements.insertAggregateHold(
									target.aggregate[0],
									target.aggregate[1],
									holdOptions.reason,
									holdOptions.actor,
									at,
								),
					);
				}

				const eventId = crypto.randomUUID();
				const payload = place
					? holdPlacedMarker(target, holdOptions)
					: holdReleasedMarker(target, holdOptions);

				run(
					statements.subjectMarker(
						eventId,
						stream,
						markers.nextVersion,
						place ? "SubjectHoldPlaced" : "SubjectHoldReleased",
						payload,
						holdOptions.actor,
						at,
					),
				);

				return place
					? {
							kind: "placed" as const,
							stream,
							reason: holdOptions.reason,
							actor: holdOptions.actor,
							placedAt: at,
							appended: true,
						}
					: {
							kind: "released" as const,
							stream,
							releasedAt: at,
							appended: true,
						};
			});

		const runHoldSync = (
			target: HoldTarget,
			place: boolean,
			holdOptions: HoldOptions,
		) =>
			Effect.gen(function* () {
				const context =
					yield* Effect.context<SqliteInlineProjectionServices<P>>();

				const at = new Date(yield* Clock.currentTimeMillis).toISOString();

				if (place && "subject" in target) {
					const keyStatus = yield* keys.status(target.subject);
					const now = Date.parse(at);

					if (
						keyStatus.state === "destroyed" ||
						(keyStatus.state === "active" &&
							keyStatus.expiresAt !== undefined &&
							keyStatus.expiresAt <= now)
					) {
						return yield* Effect.fail(
							subjectForgotten(forgottenStream, target.subject),
						);
					}
				}

				return yield* Effect.fromResult(
					runSqliteImmediateTransaction(db, () =>
						runNow(
							Effect.catchDefect(
								holdBody(target, place, holdOptions, at),
								(defect) =>
									Effect.fail(
										storageError(
											place
												? `Failed to place the hold`
												: `Failed to release the hold`,
											defect,
										),
									),
							),
							context,
						),
					),
				);
			});

		const placeHoldSync = (
			target: HoldTarget,
			holdOptions: HoldOptions,
		): Effect.Effect<Hold, DataError, SqliteInlineProjectionServices<P>> =>
			Effect.gen(function* () {
				const done = yield* runHoldSync(target, true, holdOptions);

				if (done.kind !== "placed") {
					return yield* Effect.fail(
						storageError("Failed to place the hold", undefined),
					);
				}

				return {
					stream: done.stream,
					...("subject" in target
						? { subject: target.subject }
						: { aggregate: target.aggregate }),
					reason: done.reason,
					actor: done.actor,
					placedAt: done.placedAt,
					appended: done.appended,
				} satisfies Hold;
			});

		const releaseHoldSync = (
			target: HoldTarget,
			holdOptions: HoldOptions,
		): Effect.Effect<
			HoldReleased,
			DataError,
			SqliteInlineProjectionServices<P>
		> =>
			Effect.gen(function* () {
				const done = yield* runHoldSync(target, false, holdOptions);

				if (done.kind !== "released") {
					return yield* Effect.fail(
						storageError("Failed to release the hold", undefined),
					);
				}

				return {
					stream: done.stream,
					releasedAt: done.releasedAt,
					appended: done.appended,
				} satisfies HoldReleased;
			});

		return makeErasure({
			sources: options.sources,
			retention: options.retention,
			retentionStore: retentionStoreOf(
				statements,
				(statement) =>
					attempt("Failed to read what retention makes due", () =>
						db.all(statement.sql, ...(statement.params ?? [])),
					),
				(statement) =>
					attempt("Failed to archive by retention", () => run(statement)),
			),
			heldReasonOf: (subject) =>
				attempt(`Failed to read the hold of ${subject}`, () =>
					syncHeldReasonOf(subject),
				),
			aggregateHoldReasonOf: (aggregateType, aggregateId) =>
				attempt(
					`Failed to read the hold of ${aggregateType}/${aggregateId}`,
					() => syncAggregateHoldReasonOf(aggregateType, aggregateId),
				),
			placeHold: placeHoldSync,
			releaseHold: releaseHoldSync,
			forgetOnce,
			onForgotten: options.onForgotten,
			requestErasure: (subject, receivedAt) =>
				attempt(`Failed to record the request of ${subject}`, () => {
					run(statements.openRequest(subject, receivedAt));

					return db.get(statements.readRequest, subject) as LedgerRow;
				}),
			deferRequest: (subject, at, until, scrub) =>
				attempt(`Failed to defer the request of ${subject}`, () => {
					run(statements.deferRequest(subject, at, until, scrub));

					return db.get(statements.readRequest, subject) as LedgerRow;
				}),
			scrub: (subject, forgetOptions) =>
				Effect.gen(function* () {
					const keyIds = new Set(
						(yield* keyStore.versions(subject)).map((row) => row.keyId),
					);

					const named = yield* attempt(
						`Failed to read the events of ${subject}`,
						() =>
							db.all(statements.namedEvents, subject) as ReadonlyArray<{
								readonly event_id: string;
							}>,
					);

					const result = yield* rewriteSqliteEvents({
						eventsTable: options.eventsTable,
						rewritesTable: options.rewritesTable,
						select: { eventIds: named.map((row) => row.event_id) },
						run: scrubRunName(subject),
						reason: forgetOptions.reason,
						actor: forgetOptions.actor,
						batchSize: options.scrubBatchSize,
						transform: (event) =>
							reading.scrubs(event.aggregateType)
								? scrubPayload(event.payload, keyIds)
								: undefined,
					}).pipe(Effect.provideService(SqliteDatabase, db));

					return result.rewritten;
				}),
			listRequests: (status) =>
				attempt(
					"Failed to read the erasure requests",
					() =>
						db.all(statements.listRequests(status)) as ReadonlyArray<LedgerRow>,
				),
			verifyForgotten: (subject) =>
				Effect.gen(function* () {
					yield* requireCoverage;

					const now = yield* Clock.currentTimeMillis;
					const evidence = yield* keyEvidence(keys, keyStore, subject);

					return yield* attempt(`Failed to verify ${subject}`, () => {
						const found =
							(db.get(statements.readRequest, subject) as
								| LedgerRow
								| null
								| undefined) ?? undefined;

						return verification(
							subject,
							reading,
							{
								indexed: db.all(statements.indexedEvents, subject) as never,
								keys: evidence,
								snapshots: statements.snapshots.flatMap((snapshot) =>
									(
										db.all(
											statements.snapshotRows(snapshot),
											subject,
											snapshot.aggregateType,
										) as ReadonlyArray<{
											readonly aggregate_id: string;
											readonly payload: string;
										}>
									).map((row) => ({
										table: snapshot.table,
										aggregateType: snapshot.aggregateType,
										aggregateId: row.aggregate_id,
										payload: row.payload,
									})),
								),
								kept:
									db.get(statements.keptValuesPresent) == null
										? []
										: (db.all(
												statements.keptRowsOf,
												subject,
											) as ReadonlyArray<KeptRemainderRow>),
								keptTable: keptTable,
								request: found,
								heldReason:
									found === undefined || found.forgotten_at !== null
										? undefined
										: syncHeldReasonOf(subject),
							},
							now,
						);
					});
				}),
			restrict: (subject, restrictOptions) =>
				Effect.gen(function* () {
					const context =
						yield* Effect.context<SqliteInlineProjectionServices<P>>();

					const now = yield* Clock.currentTimeMillis;
					const at = new Date(now).toISOString();
					const keyStatus = yield* keys.status(subject);

					const keyForgotten =
						keyStatus.state === "destroyed" ||
						(keyStatus.state === "active" &&
							keyStatus.expiresAt !== undefined &&
							keyStatus.expiresAt <= now);

					const body = Effect.gen(function* () {
						const stream = yield* Effect.fromResult(
							inspectSubjectStream(
								subject,
								db.all(
									statements.markerRows,
									forgottenStream,
									subject,
								) as ReadonlyArray<MarkerRow>,
							),
						);

						if (stream.forgotten || keyForgotten) {
							return yield* Effect.fail(
								subjectForgotten(forgottenStream, subject),
							);
						}

						const existing = db.get(statements.readRestriction, subject) as
							| RestrictionRow
							| null
							| undefined;

						if (existing != null) {
							return {
								subject,
								restrictedAt: existing.restricted_at,
								appended: false,
							} satisfies Restricted;
						}

						run(statements.insertRestriction(subject, at, restrictOptions));

						const eventId = crypto.randomUUID();
						const payload = restrictedMarker(subject, restrictOptions);

						run(
							statements.subjectMarker(
								eventId,
								subject,
								stream.nextVersion,
								"SubjectRestricted",
								payload,
								restrictOptions.actor,
								at,
							),
						);

						const globalSeq = toSafeInteger(
							(
								db.get("SELECT last_insert_rowid() AS seq") as {
									readonly seq: number | bigint;
								}
							).seq,
							"global_seq",
						);

						const stored = subjectMarkerEvent(
							eventId,
							globalSeq,
							subject,
							stream.nextVersion,
							"SubjectRestricted",
							payload,
							restrictOptions.actor,
							at,
						);

						for (const projection of inline) {
							yield* inlineForgetFailed(
								projection.name,
								subject,
							)(applyProjection(projection, stored));
						}

						return {
							subject,
							restrictedAt: at,
							appended: true,
						} satisfies Restricted;
					});

					return yield* Effect.fromResult(
						runSqliteImmediateTransaction(db, () =>
							runNow(
								Effect.catchDefect(body, (defect) =>
									Effect.fail(
										storageError(`Failed to restrict ${subject}`, defect),
									),
								),
								context,
							),
						),
					);
				}),
			liftRestriction: (subject, liftOptions) =>
				Effect.gen(function* () {
					const context =
						yield* Effect.context<SqliteInlineProjectionServices<P>>();

					const now = yield* Clock.currentTimeMillis;
					const at = new Date(now).toISOString();
					const keyStatus = yield* keys.status(subject);

					const keyForgotten =
						keyStatus.state === "destroyed" ||
						(keyStatus.state === "active" &&
							keyStatus.expiresAt !== undefined &&
							keyStatus.expiresAt <= now);

					const body = Effect.gen(function* () {
						const stream = yield* Effect.fromResult(
							inspectSubjectStream(
								subject,
								db.all(
									statements.markerRows,
									forgottenStream,
									subject,
								) as ReadonlyArray<MarkerRow>,
							),
						);

						if (stream.forgotten || keyForgotten) {
							return yield* Effect.fail(
								subjectForgotten(forgottenStream, subject),
							);
						}

						const removed = run(statements.deleteRestriction(subject));

						if (removed === 0) {
							return {
								subject,
								liftedAt: at,
								appended: false,
							} satisfies RestrictionLifted;
						}

						const eventId = crypto.randomUUID();
						const payload = restrictionLiftedMarker(subject, liftOptions);

						run(
							statements.subjectMarker(
								eventId,
								subject,
								stream.nextVersion,
								"SubjectRestrictionLifted",
								payload,
								liftOptions.actor,
								at,
							),
						);

						const globalSeq = toSafeInteger(
							(
								db.get("SELECT last_insert_rowid() AS seq") as {
									readonly seq: number | bigint;
								}
							).seq,
							"global_seq",
						);

						const stored = subjectMarkerEvent(
							eventId,
							globalSeq,
							subject,
							stream.nextVersion,
							"SubjectRestrictionLifted",
							payload,
							liftOptions.actor,
							at,
						);

						for (const projection of inline) {
							yield* inlineForgetFailed(
								projection.name,
								subject,
							)(applyProjection(projection, stored));
						}

						return {
							subject,
							liftedAt: at,
							appended: true,
						} satisfies RestrictionLifted;
					});

					return yield* Effect.fromResult(
						runSqliteImmediateTransaction(db, () =>
							runNow(
								Effect.catchDefect(body, (defect) =>
									Effect.fail(
										storageError(
											`Failed to lift the restriction of ${subject}`,
											defect,
										),
									),
								),
								context,
							),
						),
					);
				}),
			subjectStatus: (subject) =>
				Effect.gen(function* (): Effect.fn.Return<SubjectStatus, DataError> {
					const now = yield* Clock.currentTimeMillis;
					const keyStatus = yield* keys.status(subject);

					if (
						keyStatus.state === "destroyed" ||
						(keyStatus.state === "active" &&
							keyStatus.expiresAt !== undefined &&
							keyStatus.expiresAt <= now)
					) {
						return "forgotten";
					}

					const restricted = yield* attempt(
						`Failed to read the restriction of ${subject}`,
						() => db.get(statements.readRestriction, subject) != null,
					);

					return restricted ? "restricted" : "active";
				}),
			correct: (subject, correctOptions) =>
				Effect.gen(function* () {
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

					yield* requireCoverage;

					const context =
						yield* Effect.context<SqliteInlineProjectionServices<P>>();

					const now = yield* Clock.currentTimeMillis;
					const at = new Date(now).toISOString();
					const keyStatus = yield* keys.status(subject);

					const keyForgotten =
						keyStatus.state === "destroyed" ||
						(keyStatus.state === "active" &&
							keyStatus.expiresAt !== undefined &&
							keyStatus.expiresAt <= now);

					const body = Effect.gen(function* () {
						if (db.get(statements.keptValuesPresent) == null) {
							return yield* Effect.fail(
								storageError(
									`The kept values table ${keptTable} is missing: create it with installSqliteKeptValues()`,
									undefined,
								),
							);
						}

						const stream = yield* Effect.fromResult(
							inspectSubjectStream(
								subject,
								db.all(
									statements.markerRows,
									forgottenStream,
									subject,
								) as ReadonlyArray<MarkerRow>,
							),
						);

						if (stream.forgotten || keyForgotten) {
							return yield* Effect.fail(
								subjectForgotten(forgottenStream, subject),
							);
						}

						if ("eventId" in correctOptions) {
							const eventRow = db.get(
								`SELECT aggregate_type FROM ${statements.eventsTable} WHERE event_id = ?`,
								correctOptions.eventId,
							) as { readonly aggregate_type: string } | null | undefined;

							if (eventRow !== undefined && eventRow !== null) {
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
						} else {
							const encryptedTypes = [...encryptedCategoriesByType]
								.filter(([, categories]) =>
									categories.has(correctOptions.category),
								)
								.map(([aggregateType]) => aggregateType);

							if (encryptedTypes.length > 0) {
								const placeholders = encryptedTypes.map(() => "?").join(", ");

								const found = db.get(
									`SELECT e.aggregate_type FROM ${statements.eventsTable} AS e JOIN ${statements.subjectsTable} AS x ON x.event_id = e.event_id WHERE x.subject = ? AND e.aggregate_type IN (${placeholders}) LIMIT 1`,
									subject,
									...encryptedTypes,
								) as { readonly aggregate_type: string } | null | undefined;

								if (found !== undefined && found !== null) {
									return yield* Effect.fail(
										storageError(
											`Subject ${subject} has events in encrypted source ${found.aggregate_type} declaring category ${correctOptions.category}: encrypted sources cannot be corrected in place`,
											undefined,
										),
									);
								}
							}
						}

						const candidateRows =
							"category" in correctOptions
								? (db.all(
										statements.keptCandidateRows,
										subject,
									) as ReadonlyArray<KeptCandidateRow>)
								: (db.all(
										statements.keptCandidateRow,
										subject,
										correctOptions.eventId,
									) as ReadonlyArray<KeptCandidateRow>);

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
								run(
									statements.updateKeptRow(
										row.owner,
										subject,
										JSON.stringify(updated),
										at,
									),
								);
								rowsUpdated += 1;
								fieldsUpdated += matchedInRow;
							}
						}

						let snapshotsDeleted = 0;

						for (const statement of statements.deleteSnapshots(subject)) {
							snapshotsDeleted += run(statement);
						}

						run(statements.deleteSnapshotKeptValues(subject));

						const last = db.get(
							statements.correctedVersion,
							correctedStream,
							subject,
						) as { readonly version: number | bigint } | null | undefined;

						const version = toSafeInteger(last?.version ?? 0, "version") + 1;
						const eventId = crypto.randomUUID();
						const payload = correctedMarker(subject, correctOptions);
						const actor =
							"actor" in correctOptions && correctOptions.actor !== undefined
								? correctOptions.actor
								: "system";

						run(
							statements.correctedMarker(
								eventId,
								subject,
								version,
								payload,
								actor,
								at,
							),
						);

						const globalSeq = toSafeInteger(
							(
								db.get("SELECT last_insert_rowid() AS seq") as {
									readonly seq: number | bigint;
								}
							).seq,
							"global_seq",
						);

						const stored = correctedMarkerEvent(
							eventId,
							globalSeq,
							subject,
							version,
							payload,
							actor,
							at,
						);

						for (const projection of inline) {
							yield* inlineCorrectFailed(
								projection.name,
								subject,
							)(applyProjection(projection, stored));
						}

						return {
							subject,
							target: correctionTarget(correctOptions),
							correctedAt: at,
							fieldsUpdated,
							rowsUpdated,
							snapshotsDeleted,
						} satisfies Corrected;
					});

					return yield* Effect.fromResult(
						runSqliteImmediateTransaction(db, () =>
							runNow(
								Effect.catchDefect(body, (defect) =>
									Effect.fail(
										storageError(`Failed to correct ${subject}`, defect),
									),
								),
								context,
							),
						),
					);
				}),
		});
	});

/**
 * Forgetting, the ledger and the evidence on a SQLite reached asynchronously
 * — D1, Durable Objects, libSQL. `forget` is one batch, which holds no read:
 * whether the marker is there is read before it, and a plain insert of the
 * marker refuses the whole batch when another `forget` got there first, which
 * then runs again with nothing to append. An append's batch checks the key
 * row in the same way, so one after the `forget` fails with
 * `SubjectForgotten`. Inline projections write through the database as a
 * batch projector's do: their statements join the batch.
 */
export const makeSqliteAsyncErasure = <
	P extends Projection<any, any, any> = Projection<never, never>,
>(
	given: SqliteErasureOptions<P>,
): Effect.Effect<
	SqliteErasure<SqliteInlineProjectionServices<P>>,
	DataError,
	SqliteAsyncDatabase | SubjectKeys | SubjectKeyStore
> =>
	Effect.gen(function* () {
		const options = {
			...given,
			sources: yield* erasureSourcesUnderPrivacy(
				given.sources,
				"batchTransform",
			),
		};

		yield* refuseUnprotected(options.sources);
		yield* warnUnretained(options.sources, options.retention);

		const db = yield* SqliteAsyncDatabase;
		const keys = yield* SubjectKeys;
		const keyStore = yield* SubjectKeyStore;
		const statements = makeStatements(options);
		const inline = options.projections ?? [];
		const reading = readingOf(options.sources, options.retention);
		const expected = coverageOf(options.sources);
		const keptTable = statements.keptValuesTableName;

		const needsValues = options.sources.some((source) =>
			isKeptApartProtection(source.protect),
		);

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

		const attempt = <A>(message: string, run: () => Promise<A>) =>
			Effect.tryPromise({
				try: run,
				catch: (error): DataError => storageError(message, error),
			});

		let covered = expected.length === 0;

		// A log whose tags tables predate personal tags holds none to delete.
		// A positive answer is cached; an absence is asked again.
		let personalTagsPresent = false;

		const hasPersonalTags = Effect.suspend(() =>
			personalTagsPresent
				? Effect.succeed(true)
				: Effect.map(
						attempt("Failed to look for the personal tags", () =>
							db.get(statements.personalTagsPresent),
						),
						(row) => {
							personalTagsPresent = row != null;

							return personalTagsPresent;
						},
					),
		);

		let keptValuesPresent = false;

		const hasKeptValues = Effect.suspend(() =>
			keptValuesPresent
				? Effect.succeed(true)
				: Effect.map(
						attempt("Failed to look for the kept values", () =>
							db.get(statements.keptValuesPresent),
						),
						(row) => {
							keptValuesPresent = row != null;

							return keptValuesPresent;
						},
					),
		);

		const requireCoverage = Effect.suspend(() =>
			covered
				? Effect.void
				: Effect.flatMap(
						attempt("Failed to read the subject index", async () =>
							(await db.get(statements.covered)) == null
								? expected.map((entry) => entry.source.aggregateType)
								: uncoveredTypes(
										expected,
										await db.all<CoverageRow>(statements.coverageRows),
									),
						),
						(missing) => {
							if (missing.length > 0) {
								return Effect.fail(
									uncoveredIndex(
										statements.subjectsTable,
										"installSqliteAsyncErasure",
										missing,
									),
								);
							}

							covered = true;

							return Effect.void;
						},
					),
		);

		const readRequest = (subject: string) =>
			attempt(`Failed to read the request of ${subject}`, () =>
				db.get<LedgerRow>(statements.readRequest, subject),
			);

		/** Writes one statement of the ledger, then reads the subject's entry. */
		const writeRequest = (subject: string, statement: BatchStatement) =>
			Effect.flatMap(
				attempt(`Failed to record the request of ${subject}`, () =>
					db.batch([statement]),
				),
				() =>
					Effect.flatMap(readRequest(subject), (row) =>
						row === undefined
							? Effect.fail(
									storageError(
										`The request of ${subject} was not recorded`,
										undefined,
									),
								)
							: Effect.succeed(row),
					),
			);

		const readSubjectStream = (subject: string) =>
			Effect.flatMap(
				attempt(`Failed to read the markers of ${subject}`, () =>
					db.all<MarkerRow>(statements.markerRows, forgottenStream, subject),
				),
				(rows) => Effect.fromResult(inspectSubjectStream(subject, rows)),
			);

		const isKeyForgotten = (subject: string, now: number) =>
			Effect.map(
				keys.status(subject),
				(keyStatus) =>
					keyStatus.state === "destroyed" ||
					(keyStatus.state === "active" &&
						keyStatus.expiresAt !== undefined &&
						keyStatus.expiresAt <= now),
			);

		const asyncHoldOf = (
			statement: BatchStatement,
		): Effect.Effect<HoldRow | undefined, DataError> =>
			Effect.map(
				attempt(`Failed to read the hold`, () =>
					db.get<HoldRow>(statement.sql, ...(statement.params ?? [])),
				),
				(row) => row ?? undefined,
			);

		const asyncHoldsPresent: Effect.Effect<boolean, DataError> = Effect.map(
			attempt("Failed to look for the retention holds", () =>
				db.get(statements.holdsPresent),
			),
			(row) => row != null,
		);

		const asyncAggregatesOfSubject = (
			subject: string,
		): Effect.Effect<
			ReadonlyArray<{
				readonly aggregate_type: string;
				readonly aggregate_id: string;
			}>,
			DataError
		> =>
			Effect.gen(function* () {
				const indexed = yield* attempt(
					"Failed to look for the subject index",
					() =>
						db.get(
							`SELECT name FROM sqlite_master WHERE type = 'table' AND name = '${statements.subjectsTable.replaceAll("'", "''")}'`,
						),
				);

				if (indexed == null) return [];

				return yield* attempt(
					`Failed to read the aggregates of ${subject}`,
					() =>
						db.all<{
							readonly aggregate_type: string;
							readonly aggregate_id: string;
						}>(statements.aggregatesOfSubject, subject),
				);
			});

		/**
		 * The standing hold's reason over the subject, read before the
		 * batch: the batch's guard carries the same check inside it, so a
		 * hold placed after this read still stops the write.
		 */
		const asyncHeldReasonOf = (
			subject: string,
		): Effect.Effect<string | undefined, DataError> =>
			Effect.gen(function* () {
				if (!(yield* asyncHoldsPresent)) return undefined;

				const direct = yield* asyncHoldOf(statements.findSubjectHold(subject));

				if (direct !== undefined) return direct.reason;

				const aggregates = yield* asyncAggregatesOfSubject(subject);

				for (const aggregate of aggregates) {
					const hold = yield* asyncHoldOf(
						statements.findAggregateHold(
							aggregate.aggregate_type,
							aggregate.aggregate_id,
						),
					);

					if (hold !== undefined) return hold.reason;
				}

				return undefined;
			});

		const asyncAggregateHoldReasonOf = (
			aggregateType: string,
			aggregateId: string,
		): Effect.Effect<string | undefined, DataError> =>
			Effect.gen(function* () {
				if (!(yield* asyncHoldsPresent)) return undefined;

				return (yield* asyncHoldOf(
					statements.findAggregateHold(aggregateType, aggregateId),
				))?.reason;
			});

		const batchOnce = (
			subject: string,
			forget: ForgetOptions,
			dates: LedgerDates,
		) =>
			Effect.gen(function* () {
				const at = new Date(yield* Clock.currentTimeMillis).toISOString();

				// A hold stops the batch before it writes: the guard below
				// carries the same check inside the batch, so a hold placed
				// after this read still stops the write.
				const held = yield* asyncHeldReasonOf(subject);

				if (held !== undefined) {
					return yield* Effect.fail(onHold({ subject, reason: held }));
				}

				const aggregates = yield* asyncAggregatesOfSubject(subject);
				const present = yield* asyncHoldsPresent;
				const stream = yield* readSubjectStream(subject);
				const append = !stream.forgotten;

				const batch: Array<BatchStatement> = [
					...(present ? [statements.guardNotHeld(subject, aggregates)] : []),
					...statements.destroyKey(subject, at),
					statements.deleteRestriction(subject),
				];

				// The tags go in the batch that appends the marker, after a tagged
				// append's guard could read it: one that commits first is deleted
				// here, one that commits after is refused by its guard.
				const tagsAt = (yield* hasPersonalTags) ? batch.length : undefined;

				if (tagsAt !== undefined) {
					batch.push(...statements.deletePersonalTags(subject));
				}

				if (yield* hasKeptValues) {
					batch.push(statements.deleteKeptValues(subject));
				}

				if (append) {
					const eventId = crypto.randomUUID();
					const payload = forgottenMarker(subject, forget);

					batch.push(
						statements.subjectMarker(
							eventId,
							subject,
							stream.nextVersion,
							"SubjectForgotten",
							payload,
							forget.actor,
							at,
						),
					);

					const stored = subjectMarkerEvent(
						eventId,
						0,
						subject,
						stream.nextVersion,
						"SubjectForgotten",
						payload,
						forget.actor,
						at,
					);

					for (const projection of inline) {
						yield* Effect.provideService(
							inlineForgetFailed(
								projection.name,
								subject,
							)(applyProjection(projection, stored)),
							SqliteDatabase,
							recorder(batch),
						);
					}
				}

				const snapshotsFrom = batch.length;

				batch.push(...statements.deleteSnapshots(subject));
				batch.push(statements.closeRequest(subject, at, dates));

				const results = yield* Effect.tryPromise({
					try: () => db.batch(batch),
					catch: (error): DataError => {
						const constraint = uniqueConstraintOf(error);

						return constraint === undefined
							? storageError(`Failed to forget ${subject}`, error)
							: constraintViolation(constraint, error);
					},
				}).pipe(
					Effect.catch((error) =>
						Effect.gen(function* () {
							if (isOnHold(error)) return yield* Effect.fail(error);

							// A guard fails the batch when a hold landed after
							// the read: the batch wrote nothing, and the
							// erasure is refused.
							const raced = yield* asyncHeldReasonOf(subject).pipe(
								Effect.orElseSucceed(() => undefined as string | undefined),
							);

							if (raced !== undefined) {
								return yield* Effect.fail(onHold({ subject, reason: raced }));
							}

							return yield* Effect.fail(error);
						}),
					),
				);

				const snapshotsDeleted = results
					.slice(snapshotsFrom, snapshotsFrom + statements.snapshots.length)
					.reduce((sum, result) => sum + Number(result.affectedRows), 0);

				const tagsDeleted =
					tagsAt === undefined ? 0 : Number(results[tagsAt]?.affectedRows ?? 0);

				return { appended: append, snapshotsDeleted, tagsDeleted, at };
			});

		const forgetOnce = (
			subject: string,
			forget: ForgetOptions,
			dates: LedgerDates,
		) =>
			Effect.gen(function* () {
				yield* requireCoverage;

				// A plain insert of the marker refuses a second one, and the
				// batch with it: run again, it finds the marker there.
				const result = yield* batchOnce(subject, forget, dates).pipe(
					Effect.catchTag("ConstraintViolation", (violation) =>
						Effect.flatMap(readSubjectStream(subject), (stream) =>
							stream.forgotten
								? batchOnce(subject, forget, dates)
								: Effect.fail(violation),
						),
					),
				);

				// The batch destroyed the key: every cache lets it go, and
				// nothing is written again.
				yield* keys.evict(subject);

				const row = yield* readRequest(subject);

				if (row === undefined) {
					return yield* Effect.fail(
						storageError(`The request of ${subject} was not closed`, undefined),
					);
				}

				const request = requestOf(row, Date.parse(result.at));

				return {
					forgotten: {
						status: "forgotten",
						subject,
						forgottenAt: request.forgottenAt ?? result.at,
						appended: result.appended,
						snapshotsDeleted: result.snapshotsDeleted,
						tagsDeleted: result.tagsDeleted,
					} satisfies Forgotten,
					request,
				};
			});

		const findHoldAsync = (target: HoldTarget) =>
			"subject" in target
				? asyncHoldOf(statements.findSubjectHold(target.subject))
				: asyncHoldOf(
						statements.findAggregateHold(
							target.aggregate[0],
							target.aggregate[1],
						),
					);

		const holdMarkerBatch = (
			target: HoldTarget,
			place: boolean,
			holdOptions: HoldOptions,
			at: string,
			version: number,
		): Array<BatchStatement> => {
			const eventId = crypto.randomUUID();
			const stream = holdStreamOf(target);

			return [
				...("subject" in target && place
					? [statements.guardNotForgotten(stream)]
					: []),
				place
					? "subject" in target
						? statements.insertSubjectHold(
								target.subject,
								holdOptions.reason,
								holdOptions.actor,
								at,
							)
						: statements.insertAggregateHold(
								target.aggregate[0],
								target.aggregate[1],
								holdOptions.reason,
								holdOptions.actor,
								at,
							)
					: "subject" in target
						? statements.deleteSubjectHold(target.subject)
						: statements.deleteAggregateHold(
								target.aggregate[0],
								target.aggregate[1],
							),
				statements.subjectMarker(
					eventId,
					stream,
					version,
					place ? "SubjectHoldPlaced" : "SubjectHoldReleased",
					place
						? holdPlacedMarker(target, holdOptions)
						: holdReleasedMarker(target, holdOptions),
					holdOptions.actor,
					at,
				),
			];
		};

		const placeHoldAsync = (
			target: HoldTarget,
			holdOptions: HoldOptions,
		): Effect.Effect<Hold, DataError, SqliteInlineProjectionServices<P>> =>
			Effect.gen(function* () {
				if (!(yield* asyncHoldsPresent)) {
					return yield* Effect.fail(
						storageError(
							`The retention holds table is missing: create it with installSqliteAsyncErasure()`,
							undefined,
						),
					);
				}

				const at = new Date(yield* Clock.currentTimeMillis).toISOString();
				const stream = holdStreamOf(target);

				if (
					"subject" in target &&
					(yield* isKeyForgotten(target.subject, Date.parse(at)))
				) {
					return yield* Effect.fail(
						subjectForgotten(forgottenStream, target.subject),
					);
				}

				const markers = yield* readSubjectStream(stream);

				if ("subject" in target && markers.forgotten) {
					return yield* Effect.fail(
						subjectForgotten(forgottenStream, target.subject),
					);
				}

				const existing = yield* findHoldAsync(target);

				if (existing !== undefined) {
					return {
						stream,
						...("subject" in target
							? { subject: target.subject }
							: { aggregate: target.aggregate }),
						reason: existing.reason,
						actor: existing.actor,
						placedAt: existing.placed_at,
						appended: false,
					} satisfies Hold;
				}

				type PlaceOutcome =
					| { readonly placed: true }
					| { readonly placed: false; readonly current: HoldRow };

				const outcome: PlaceOutcome = yield* attempt(
					"Failed to place the hold",
					() =>
						db.batch(
							holdMarkerBatch(
								target,
								true,
								holdOptions,
								at,
								markers.nextVersion,
							),
						),
				).pipe(
					Effect.as({ placed: true } as const),
					Effect.catch((error): Effect.Effect<PlaceOutcome, DataError> =>
						Effect.gen(function* () {
							const reread = yield* readSubjectStream(stream);

							if ("subject" in target && reread.forgotten) {
								return yield* Effect.fail(
									subjectForgotten(forgottenStream, target.subject),
								);
							}

							const current = yield* findHoldAsync(target);

							if (current === undefined) return yield* Effect.fail(error);

							return { placed: false, current };
						}),
					),
				);

				if (!outcome.placed) {
					return {
						stream,
						...("subject" in target
							? { subject: target.subject }
							: { aggregate: target.aggregate }),
						reason: outcome.current.reason,
						actor: outcome.current.actor,
						placedAt: outcome.current.placed_at,
						appended: false,
					} satisfies Hold;
				}

				return {
					stream,
					...("subject" in target
						? { subject: target.subject }
						: { aggregate: target.aggregate }),
					reason: holdOptions.reason,
					actor: holdOptions.actor,
					placedAt: at,
					appended: true,
				} satisfies Hold;
			});

		const releaseHoldAsync = (
			target: HoldTarget,
			holdOptions: HoldOptions,
		): Effect.Effect<
			HoldReleased,
			DataError,
			SqliteInlineProjectionServices<P>
		> =>
			Effect.gen(function* () {
				if (!(yield* asyncHoldsPresent)) {
					return yield* Effect.fail(
						storageError(
							`The retention holds table is missing: create it with installSqliteAsyncErasure()`,
							undefined,
						),
					);
				}

				const at = new Date(yield* Clock.currentTimeMillis).toISOString();
				const stream = holdStreamOf(target);
				const markers = yield* readSubjectStream(stream);
				const existing = yield* findHoldAsync(target);

				if (existing === undefined) {
					return {
						stream,
						releasedAt: at,
						appended: false,
					} satisfies HoldReleased;
				}

				yield* attempt("Failed to release the hold", () =>
					db.batch(
						holdMarkerBatch(
							target,
							false,
							holdOptions,
							at,
							markers.nextVersion,
						),
					),
				);

				return {
					stream,
					releasedAt: at,
					appended: true,
				} satisfies HoldReleased;
			});

		return makeErasure({
			sources: options.sources,
			retention: options.retention,
			retentionStore: retentionStoreOf(
				statements,
				(statement) =>
					attempt("Failed to read what retention makes due", () =>
						db.all(statement.sql, ...(statement.params ?? [])),
					),
				(statement) =>
					Effect.map(
						attempt("Failed to archive by retention", () =>
							db.batch([statement]),
						),
						(results) => results[0]?.affectedRows ?? 0,
					),
			),
			heldReasonOf: asyncHeldReasonOf,
			aggregateHoldReasonOf: asyncAggregateHoldReasonOf,
			placeHold: placeHoldAsync,
			releaseHold: releaseHoldAsync,
			forgetOnce,
			onForgotten: options.onForgotten,
			requestErasure: (subject, receivedAt) =>
				writeRequest(subject, statements.openRequest(subject, receivedAt)),
			deferRequest: (subject, at, until, scrub) =>
				writeRequest(
					subject,
					statements.deferRequest(subject, at, until, scrub),
				),
			scrub: (subject, forgetOptions) =>
				Effect.gen(function* () {
					const keyIds = new Set(
						(yield* keyStore.versions(subject)).map((row) => row.keyId),
					);

					const named = yield* attempt(
						`Failed to read the events of ${subject}`,
						() =>
							db.all<{ readonly event_id: string }>(
								statements.namedEvents,
								subject,
							),
					);

					const result = yield* rewriteSqliteAsyncEvents({
						eventsTable: options.eventsTable,
						rewritesTable: options.rewritesTable,
						select: { eventIds: named.map((row) => row.event_id) },
						run: scrubRunName(subject),
						reason: forgetOptions.reason,
						actor: forgetOptions.actor,
						batchSize: options.scrubBatchSize,
						transform: (event) =>
							reading.scrubs(event.aggregateType)
								? scrubPayload(event.payload, keyIds)
								: undefined,
					}).pipe(Effect.provideService(SqliteAsyncDatabase, db));

					return result.rewritten;
				}),
			listRequests: (status) =>
				attempt("Failed to read the erasure requests", () =>
					db.all<LedgerRow>(statements.listRequests(status)),
				),
			verifyForgotten: (subject) =>
				Effect.gen(function* () {
					yield* requireCoverage;

					const now = yield* Clock.currentTimeMillis;
					const evidence = yield* keyEvidence(keys, keyStore, subject);

					const indexed = yield* attempt(`Failed to verify ${subject}`, () =>
						db.all<IndexedRow>(statements.indexedEvents, subject),
					);

					const snapshots = yield* Effect.forEach(
						statements.snapshots,
						(snapshot) =>
							Effect.map(
								attempt(`Failed to verify ${subject}`, () =>
									db.all<{
										readonly aggregate_id: string;
										readonly payload: string;
									}>(
										statements.snapshotRows(snapshot),
										subject,
										snapshot.aggregateType,
									),
								),
								(rows) =>
									rows.map((row) => ({
										table: snapshot.table,
										aggregateType: snapshot.aggregateType,
										aggregateId: row.aggregate_id,
										payload: row.payload,
									})),
							),
					);

					const kept =
						(yield* hasKeptValues) === false
							? []
							: yield* attempt(`Failed to verify ${subject}`, () =>
									db.all<KeptRemainderRow>(statements.keptRowsOf, subject),
								);

					const found = yield* readRequest(subject);

					return verification(
						subject,
						reading,
						{
							indexed,
							keys: evidence,
							snapshots: snapshots.flat(),
							kept,
							keptTable,
							request: found,
							heldReason:
								found === undefined || found.forgotten_at !== null
									? undefined
									: yield* asyncHeldReasonOf(subject),
						},
						now,
					);
				}),
			restrict: (subject, restrictOptions) =>
				Effect.gen(function* () {
					const now = yield* Clock.currentTimeMillis;
					const at = new Date(now).toISOString();
					const stream = yield* readSubjectStream(subject);

					if (stream.forgotten || (yield* isKeyForgotten(subject, now))) {
						return yield* Effect.fail(
							subjectForgotten(forgottenStream, subject),
						);
					}

					const existing = yield* attempt(
						`Failed to read the restriction of ${subject}`,
						() => db.get<RestrictionRow>(statements.readRestriction, subject),
					);

					if (existing != null) {
						return {
							subject,
							restrictedAt: existing.restricted_at,
							appended: false,
						} satisfies Restricted;
					}

					const eventId = crypto.randomUUID();
					const payload = restrictedMarker(subject, restrictOptions);

					const batch: Array<BatchStatement> = [
						statements.guardNotForgotten(subject),
						statements.insertRestriction(subject, at, restrictOptions),
						statements.subjectMarker(
							eventId,
							subject,
							stream.nextVersion,
							"SubjectRestricted",
							payload,
							restrictOptions.actor,
							at,
						),
					];

					const stored = subjectMarkerEvent(
						eventId,
						0,
						subject,
						stream.nextVersion,
						"SubjectRestricted",
						payload,
						restrictOptions.actor,
						at,
					);

					for (const projection of inline) {
						yield* Effect.provideService(
							inlineForgetFailed(
								projection.name,
								subject,
							)(applyProjection(projection, stored)),
							SqliteDatabase,
							recorder(batch),
						);
					}

					return yield* Effect.tryPromise({
						try: () => db.batch(batch),
						catch: (error): DataError => {
							const constraint = uniqueConstraintOf(error);

							return constraint === undefined
								? storageError(`Failed to restrict ${subject}`, error)
								: constraintViolation(constraint, error);
						},
					}).pipe(
						Effect.as({
							subject,
							restrictedAt: at,
							appended: true,
						} satisfies Restricted),
						Effect.catchTag("ConstraintViolation", (violation) =>
							Effect.gen(function* () {
								const raced = yield* attempt(
									`Failed to read the restriction of ${subject}`,
									() =>
										db.get<RestrictionRow>(statements.readRestriction, subject),
								);

								if (raced != null) {
									return {
										subject,
										restrictedAt: raced.restricted_at,
										appended: false,
									} satisfies Restricted;
								}

								return yield* Effect.fail(violation);
							}),
						),
					);
				}),
			liftRestriction: (subject, liftOptions) =>
				Effect.gen(function* () {
					const now = yield* Clock.currentTimeMillis;
					const at = new Date(now).toISOString();
					const stream = yield* readSubjectStream(subject);

					if (stream.forgotten || (yield* isKeyForgotten(subject, now))) {
						return yield* Effect.fail(
							subjectForgotten(forgottenStream, subject),
						);
					}

					const existing = yield* attempt(
						`Failed to read the restriction of ${subject}`,
						() => db.get<RestrictionRow>(statements.readRestriction, subject),
					);

					if (existing == null) {
						return {
							subject,
							liftedAt: at,
							appended: false,
						} satisfies RestrictionLifted;
					}

					const eventId = crypto.randomUUID();
					const payload = restrictionLiftedMarker(subject, liftOptions);

					const batch: Array<BatchStatement> = [
						statements.guardNotForgotten(subject),
						statements.deleteRestriction(subject),
						statements.subjectMarker(
							eventId,
							subject,
							stream.nextVersion,
							"SubjectRestrictionLifted",
							payload,
							liftOptions.actor,
							at,
						),
					];

					const stored = subjectMarkerEvent(
						eventId,
						0,
						subject,
						stream.nextVersion,
						"SubjectRestrictionLifted",
						payload,
						liftOptions.actor,
						at,
					);

					for (const projection of inline) {
						yield* Effect.provideService(
							inlineForgetFailed(
								projection.name,
								subject,
							)(applyProjection(projection, stored)),
							SqliteDatabase,
							recorder(batch),
						);
					}

					yield* attempt(`Failed to lift the restriction of ${subject}`, () =>
						db.batch(batch),
					);

					return {
						subject,
						liftedAt: at,
						appended: true,
					} satisfies RestrictionLifted;
				}),
			subjectStatus: (subject) =>
				Effect.gen(function* (): Effect.fn.Return<SubjectStatus, DataError> {
					const now = yield* Clock.currentTimeMillis;

					if (yield* isKeyForgotten(subject, now)) return "forgotten";

					const restricted = yield* attempt(
						`Failed to read the restriction of ${subject}`,
						() => db.get<RestrictionRow>(statements.readRestriction, subject),
					);

					return restricted != null ? "restricted" : "active";
				}),
			correct: (subject, correctOptions) =>
				Effect.gen(function* () {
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

					yield* requireCoverage;

					const now = yield* Clock.currentTimeMillis;
					const at = new Date(now).toISOString();
					const stream = yield* readSubjectStream(subject);

					if (stream.forgotten || (yield* isKeyForgotten(subject, now))) {
						return yield* Effect.fail(
							subjectForgotten(forgottenStream, subject),
						);
					}

					if ((yield* hasKeptValues) === false) {
						return yield* Effect.fail(
							storageError(
								`The kept values table ${keptTable} is missing: create it with installSqliteAsyncKeptValues()`,
								undefined,
							),
						);
					}

					if ("eventId" in correctOptions) {
						const eventRow = yield* attempt(
							`Failed to read event ${correctOptions.eventId}`,
							() =>
								db.get<{ readonly aggregate_type: string }>(
									`SELECT aggregate_type FROM ${statements.eventsTable} WHERE event_id = ?`,
									correctOptions.eventId,
								),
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
					} else {
						const encryptedTypes = [...encryptedCategoriesByType]
							.filter(([, categories]) =>
								categories.has(correctOptions.category),
							)
							.map(([aggregateType]) => aggregateType);

						if (encryptedTypes.length > 0) {
							const placeholders = encryptedTypes.map(() => "?").join(", ");

							const found = yield* attempt(
								`Failed to check encrypted sources for ${subject}`,
								() =>
									db.get<{ readonly aggregate_type: string }>(
										`SELECT e.aggregate_type FROM ${statements.eventsTable} AS e JOIN ${statements.subjectsTable} AS x ON x.event_id = e.event_id WHERE x.subject = ? AND e.aggregate_type IN (${placeholders}) LIMIT 1`,
										subject,
										...encryptedTypes,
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

					const candidateRows = yield* attempt(
						`Failed to read the kept values of ${subject}`,
						() =>
							"category" in correctOptions
								? db.all<KeptCandidateRow>(
										statements.keptCandidateRows,
										subject,
									)
								: db.all<KeptCandidateRow>(
										statements.keptCandidateRow,
										subject,
										correctOptions.eventId,
									),
					);

					let fieldsUpdated = 0;
					let rowsUpdated = 0;

					const updates: Array<BatchStatement> = [];

					for (const row of candidateRows) {
						const fields = JSON.parse(row.fields) as Record<string, KeptField>;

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
							updates.push(
								statements.updateKeptRow(
									row.owner,
									subject,
									JSON.stringify(updated),
									at,
								),
							);
							rowsUpdated += 1;
							fieldsUpdated += matchedInRow;
						}
					}

					const batch: Array<BatchStatement> = [...updates];
					const snapshotsFrom = batch.length;

					batch.push(...statements.deleteSnapshots(subject));
					batch.push(statements.deleteSnapshotKeptValues(subject));

					const last = yield* attempt(
						`Failed to read the correction stream of ${subject}`,
						() =>
							db.get<{ readonly version: number | bigint }>(
								statements.correctedVersion,
								correctedStream,
								subject,
							),
					);

					const version = toSafeInteger(last?.version ?? 0, "version") + 1;
					const eventId = crypto.randomUUID();
					const payload = correctedMarker(subject, correctOptions);
					const actor =
						"actor" in correctOptions && correctOptions.actor !== undefined
							? correctOptions.actor
							: "system";

					batch.push(
						statements.correctedMarker(
							eventId,
							subject,
							version,
							payload,
							actor,
							at,
						),
					);

					const stored = correctedMarkerEvent(
						eventId,
						0,
						subject,
						version,
						payload,
						actor,
						at,
					);

					for (const projection of inline) {
						yield* Effect.provideService(
							inlineCorrectFailed(
								projection.name,
								subject,
							)(applyProjection(projection, stored)),
							SqliteDatabase,
							recorder(batch),
						);
					}

					const results = yield* Effect.tryPromise({
						try: () => db.batch(batch),
						catch: (error): DataError => {
							const constraint = uniqueConstraintOf(error);

							return constraint === undefined
								? storageError(`Failed to correct ${subject}`, error)
								: constraintViolation(constraint, error);
						},
					});

					const snapshotsDeleted = results
						.slice(snapshotsFrom, snapshotsFrom + statements.snapshots.length)
						.reduce((sum, result) => sum + Number(result.affectedRows), 0);

					return {
						subject,
						target: correctionTarget(correctOptions),
						correctedAt: at,
						fieldsUpdated,
						rowsUpdated,
						snapshotsDeleted,
					} satisfies Corrected;
				}),
		});
	});

/** Stands in for the database while inline projections run: keeps what they write. */
const recorder = (statements: Array<BatchStatement>): SqliteDatabase => ({
	run: (sql, ...params) => {
		statements.push({ sql, params });
	},
	exec: (sql) => {
		statements.push({ sql });
	},
	all: () => {
		throw new Error(
			"An inline projection's forget on an asynchronous SQLite can only write: its statements join the forgetting batch",
		);
	},
	get: () => {
		throw new Error(
			"An inline projection's forget on an asynchronous SQLite can only write: its statements join the forgetting batch",
		);
	},
	transaction: (fn) => fn,
});

/** The service around one store's `forgetOnce`, `correct` and ledger reads. */
const makeErasure = <R>(parts: {
	readonly forgetOnce: (
		subject: string,
		forget: ForgetOptions,
		dates: LedgerDates,
	) => Effect.Effect<
		{ readonly forgotten: Forgotten; readonly request: ErasureRequest },
		DataError,
		R
	>;
	readonly onForgotten:
		| ((request: ErasureRequest) => Effect.Effect<void>)
		| undefined;
	readonly requestErasure: (
		subject: string,
		receivedAt: string,
	) => Effect.Effect<LedgerRow, DataError>;
	/**
	 * Records the request deferred until `until`, keeping its first date, and
	 * a scrub asked for.
	 */
	readonly deferRequest: (
		subject: string,
		at: string,
		until: Date,
		scrub: boolean,
	) => Effect.Effect<LedgerRow, DataError>;
	/**
	 * Overwrites the values sealed under the subject's keys in the events
	 * the index names, after the forget committed: see `ForgetOptions.scrub`.
	 * Answers how many events the scrub has overwritten.
	 */
	readonly scrub: (
		subject: string,
		options: ForgetOptions,
	) => Effect.Effect<number, DataError>;
	/** The standing hold's reason over the subject, if any. */
	readonly heldReasonOf: (
		subject: string,
	) => Effect.Effect<string | undefined, DataError>;
	/** The standing hold's reason over the aggregate, if any. */
	readonly aggregateHoldReasonOf: (
		aggregateType: string,
		aggregateId: string,
	) => Effect.Effect<string | undefined, DataError>;
	readonly placeHold: (
		target: HoldTarget,
		options: HoldOptions,
	) => Effect.Effect<Hold, DataError, R>;
	readonly releaseHold: (
		target: HoldTarget,
		options: HoldOptions,
	) => Effect.Effect<HoldReleased, DataError, R>;
	readonly listRequests: (
		status: ErasureStatus,
	) => Effect.Effect<ReadonlyArray<LedgerRow>, DataError>;
	readonly verifyForgotten: (
		subject: string,
	) => Effect.Effect<ErasureVerification, DataError>;
	readonly restrict: (
		subject: string,
		options: RestrictionOptions,
	) => Effect.Effect<Restricted, DataError, R>;
	readonly liftRestriction: (
		subject: string,
		options: RestrictionOptions,
	) => Effect.Effect<RestrictionLifted, DataError, R>;
	readonly subjectStatus: (
		subject: string,
	) => Effect.Effect<SubjectStatus, DataError>;
	readonly sources: ReadonlyArray<ErasureSource>;
	readonly retention: CategoryRetentionRules | undefined;
	readonly retentionStore: Omit<RetentionStore<never>, "forget">;
	readonly correct: (
		subject: string,
		options: CorrectOptions,
	) => Effect.Effect<Corrected, DataError, R>;
}): SqliteErasure<R> => {
	const scrubAsked = (asked: boolean | undefined) =>
		Effect.map(Effect.serviceOption(PrivacySettings), (option) =>
			scrubWanted(
				asked,
				Option.isSome(option) ? option.value.scrubDefault() : false,
			),
		);

	const refuseCorrection = Effect.flatMap(
		Effect.serviceOption(PrivacySettings),
		(option) => {
			if (Option.isSome(option) && option.value.correctionNewEvent() === true) {
				return Effect.fail(
					storageError(
						correctionNewEventMessage(option.value.preset),
						undefined,
					),
				);
			}

			return Effect.void;
		},
	);

	const forgetWith = (
		subject: string,
		forgetOptions: ForgetOptions,
		dates: LedgerDates,
	) =>
		Effect.gen(function* () {
			const scrub = yield* scrubAsked(forgetOptions.scrub);
			const withScrub = { ...forgetOptions, scrub };

			const { forgotten, request } = yield* parts.forgetOnce(
				subject,
				withScrub,
				{
					...dates,
					scrub: dates.scrub === true || scrub === true,
				},
			);

			if (parts.onForgotten !== undefined) yield* parts.onForgotten(request);

			if (request.scrub !== true) return forgotten;

			return {
				...forgotten,
				scrubbed: yield* parts.scrub(subject, withScrub),
			} satisfies Forgotten;
		});

	const isSubjectHeld = (subject: string) =>
		Effect.map(parts.heldReasonOf(subject), (reason) => reason !== undefined);

	const isAggregateHeld = (aggregateType: string, aggregateId: string) =>
		Effect.map(
			parts.aggregateHoldReasonOf(aggregateType, aggregateId),
			(reason) => reason !== undefined,
		);

	const store: RetentionStore<R> = {
		...parts.retentionStore,
		forget: (subject, forgetOptions) =>
			Effect.map(
				forgetWith(subject, forgetOptions, {}),
				(forgotten) => forgotten.appended,
			),
		archive: (aggregateType, aggregateId) =>
			Effect.gen(function* () {
				// A hold placed after the walk still stops the action.
				const reason = yield* parts.aggregateHoldReasonOf(
					aggregateType,
					aggregateId,
				);

				if (reason !== undefined) {
					return yield* Effect.fail(
						onHold({ aggregate: [aggregateType, aggregateId], reason }),
					);
				}

				return yield* parts.retentionStore.archive(aggregateType, aggregateId);
			}),
	};

	const sweeper = makeRetentionSweeper(parts.sources, parts.retention, store, {
		isSubjectHeld,
		isAggregateHeld,
	});

	const forget = forgetOrDefer<R>({
		keptUntil: makeRetentionKeptUntil(
			makeRetentionPlans(parts.sources, parts.retention),
			store,
		),
		subjectStatus: parts.subjectStatus,
		heldReasonOf: parts.heldReasonOf,
		recordHeld: (subject, until, forgetOptions) =>
			Effect.gen(function* () {
				const now = yield* Clock.currentTimeMillis;

				const row = yield* parts.deferRequest(
					subject,
					new Date(now).toISOString(),
					until,
					yield* scrubAsked(forgetOptions.scrub),
				);

				return requestOf(row, now, yield* parts.heldReasonOf(subject));
			}),
		// A batch-only store has no transaction: the restriction goes first,
		// and a rerun records the deferral a failure left out.
		defer: (subject, until, forgetOptions) =>
			Effect.gen(function* () {
				yield* parts.restrict(subject, forgetOptions);

				const now = yield* Clock.currentTimeMillis;

				return requestOf(
					yield* parts.deferRequest(
						subject,
						new Date(now).toISOString(),
						until,
						yield* scrubAsked(forgetOptions.scrub),
					),
					now,
				);
			}),
		forget: (subject, forgetOptions) => forgetWith(subject, forgetOptions, {}),
	});

	const correct = (
		subject: string,
		options: CorrectOptions,
	): Effect.Effect<Corrected, DataError, R> =>
		Effect.flatMap(refuseCorrection, () => parts.correct(subject, options));

	return {
		...sweeper,
		forget,
		requestErasure: (subject, requestOptions) =>
			Effect.gen(function* () {
				const now = yield* Clock.currentTimeMillis;
				const receivedAt = (
					requestOptions?.receivedAt ?? new Date(now)
				).toISOString();

				const row = yield* parts.requestErasure(subject, receivedAt);

				return requestOf(
					row,
					now,
					row.forgotten_at === null
						? yield* parts.heldReasonOf(subject)
						: undefined,
				);
			}),
		erasureRequests: (listOptions) =>
			Effect.gen(function* () {
				const now = yield* Clock.currentTimeMillis;
				const status = listOptions?.status ?? "all";
				const rows = yield* parts.listRequests(status);

				const entries: Array<ErasureRequest> = [];

				for (const row of rows) {
					const held =
						row.forgotten_at === null
							? yield* parts.heldReasonOf(row.subject)
							: undefined;

					const entry = requestOf(row, now, held);

					if (
						status === "all" ||
						status === entry.status ||
						(status === "met" && entry.status === "done")
					) {
						entries.push(entry);
					}
				}

				return entries;
			}),
		verifyForgotten: parts.verifyForgotten,
		restrict: parts.restrict,
		liftRestriction: parts.liftRestriction,
		subjectStatus: parts.subjectStatus,
		correct,
		placeHold: parts.placeHold,
		releaseHold: parts.releaseHold,
		reapplyErasures: (entries, reapplyOptions) =>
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
			}),
	};
};
