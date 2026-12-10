import type { DataError } from "@lemol/framework/core";
import {
	DEFAULT_CHECKPOINTS_TABLE,
	DEFAULT_EVENTS_TABLE,
	type EventPosition,
	comparePositions,
	makePgCheckpoints,
	makePgEventStoreReader,
	transactional,
} from "@lemol/framework/eventstore-pg";
import {
	type AccessPosition,
	DEFAULT_EVENT_REWRITES_TABLE,
	DEFAULT_SUBJECT_ACCESS_TABLE,
	type PreparedSeal,
	type Seal,
	type SealSigner,
	type SealSigningError,
	compareAccessPositions,
	pendingSealEntries,
	prepareSeal,
} from "@lemol/framework/integrity";
import { Clock, Duration, Effect, Layer } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { makeIntegrityStore, startSealPosition, toSealPosition } from "./store";

export const DEFAULT_LOG_SEALER_NAME = "log-sealer";

export interface PgLogSealerOptions<E = never, R = never> {
	/**
	 * Maximum events and maximum access records a seal covers (each stream is
	 * batched independently up to `every`); 1000 unless given.
	 */
	readonly every?: number | undefined;
	/**
	 * Signs each seal, with a key the database does not hold: `hmacSeal` or
	 * `ed25519Seal` from `integrity`. Unsigned when omitted.
	 */
	readonly sign?: SealSigner | undefined;
	/**
	 * Given each seal, to keep where the database's administrators cannot
	 * write: object storage with a lock, a timestamping service, another
	 * account. It runs in the seal's transaction, before it commits, so a
	 * failure writes no seal and the next pass seals again. A commit that
	 * fails after it succeeded offers the same `sealSeq` again, with another
	 * `sealedAt`: keep the last one offered for a `sealSeq`.
	 */
	readonly onSeal?: ((seal: Seal) => Effect.Effect<void, E, R>) | undefined;
	/**
	 * The checkpoint's name; `log-sealer` unless given. Every sealer of one
	 * log takes the same one: there is one chain of seals per log, and the
	 * checkpoint's lock is what makes its sealers take turns.
	 */
	readonly name?: string | undefined;
	readonly eventsTable?: string | undefined;
	readonly checkpointsTable?: string | undefined;
	/** Where recorded rewrites are read: see `DEFAULT_EVENT_REWRITES_TABLE`. */
	readonly rewritesTable?: string | undefined;
	/** Where access records are read: see `DEFAULT_SUBJECT_ACCESS_TABLE`. */
	readonly accessTable?: string | undefined;
}

export type PgLogSealerError<E = never> = DataError | SealSigningError | E;

export interface PgLogSealerRunOptions {
	/** How long to wait between passes; one second unless given. */
	readonly interval?: Duration.Input | undefined;
}

export interface PgLogSealer<E = never, R = never> {
	readonly name: string;
	/**
	 * Writes one seal when `every` events or `every` access records past the
	 * last seal are final, and resolves to it; to `undefined` when fewer are,
	 * or when another node holds the checkpoint.
	 */
	readonly step: Effect.Effect<Seal | undefined, PgLogSealerError<E>, R>;
	/**
	 * Seals every whole run of `every` events or `every` access records
	 * committed before it was called, waiting for transactions still open, and
	 * resolves to the seals this node wrote. What is left, fewer than `every`
	 * of both, waits for the next seal.
	 */
	readonly catchUp: Effect.Effect<ReadonlyArray<Seal>, PgLogSealerError<E>, R>;
	/**
	 * Like `catchUp`, and seals what is left too — remaining events, access
	 * records, tombstones and recorded rewrites not sealed yet: nothing
	 * committed before it was called is left out of a seal.
	 */
	readonly sealNow: Effect.Effect<ReadonlyArray<Seal>, PgLogSealerError<E>, R>;
	/** `catchUp` over and over, a pass every `interval`; a failure waits for the next. */
	readonly run: (
		options?: PgLogSealerRunOptions,
	) => Effect.Effect<never, never, R>;
}

type Advance =
	| { readonly status: "busy" }
	| {
			readonly status: "sealed";
			readonly seal: Seal;
			readonly next: EventPosition;
			readonly nextAccess: AccessPosition | undefined;
	  }
	| {
			readonly status: "waiting";
			readonly next: EventPosition;
			readonly nextAccess: AccessPosition | undefined;
	  };

const eventReached = (
	current: EventPosition,
	target: EventPosition | undefined,
): boolean => target === undefined || comparePositions(current, target) >= 0;

const accessReached = (
	current: AccessPosition | undefined,
	target: AccessPosition | undefined,
): boolean =>
	target === undefined ||
	(current !== undefined && compareAccessPositions(current, target) >= 0);

/**
 * The log's sealer: a consumer behind a checkpoint, like a projector, that
 * walks the whole log in its final order, archived events included, hashes
 * each event as it reads it and writes a seal every `every` events. A seal
 * holds the position it reached and a hash chained from the last seal over
 * every event hash since, and over each tombstone and recorded rewrite it is
 * the first to see.
 *
 * Writers take no new lock and wait for nothing. Sealers on several nodes take
 * turns through the checkpoint's row lock (`PgCheckpoints.claim`): one seals
 * while the others pass, so there is one chain however many run.
 */
export const makePgLogSealer = Effect.fnUntraced(function* <
	E = never,
	R = never,
>(
	options: PgLogSealerOptions<E, R> = {},
): Effect.fn.Return<PgLogSealer<E, R>, DataError, SqlClient> {
	const sql = (yield* SqlClient).withoutTransforms();
	const every = options.every ?? 1000;

	if (!Number.isInteger(every) || every < 1) {
		return yield* Effect.die(
			new RangeError(`every must be a positive integer, not ${every}`),
		);
	}

	const name = options.name ?? DEFAULT_LOG_SEALER_NAME;
	const eventsTable = options.eventsTable ?? DEFAULT_EVENTS_TABLE;

	const checkpoints = yield* makePgCheckpoints(
		options.checkpointsTable ?? DEFAULT_CHECKPOINTS_TABLE,
	);

	const reader = yield* makePgEventStoreReader(eventsTable);

	const store = makeIntegrityStore(
		sql,
		eventsTable,
		options.rewritesTable ?? DEFAULT_EVENT_REWRITES_TABLE,
		options.accessTable ?? DEFAULT_SUBJECT_ACCESS_TABLE,
	);

	yield* checkpoints.ensure(name);

	const write = Effect.fnUntraced(function* ({
		seal,
		hashes,
		accessHashes,
		records,
	}: PreparedSeal) {
		yield* sql`
			INSERT INTO ${store.seals} (seal_seq, previous_hash, seal_hash, event_count,
				transaction_id, global_seq, sealed_at, signature)
			VALUES (${seal.sealSeq}, ${seal.previousHash}, ${seal.sealHash}, ${seal.eventCount},
				${seal.position.transactionId ?? "0"}::text::xid8, ${seal.position.globalSeq},
				${seal.sealedAt.toISOString()}::text::timestamptz,
				${seal.signature === undefined ? null : JSON.stringify(seal.signature)}::text::jsonb)
		`;

		if (hashes.length > 0) {
			const rows = hashes.map((each) => ({
				g: each.position.globalSeq,
				t: each.position.transactionId,
				e: each.eventId,
				at: each.aggregateType,
				ai: each.aggregateId,
				eh: each.envelopeHash,
				ph: each.payloadHash,
				h: each.eventHash,
			}));

			// One statement whatever the batch, and nothing a driver has to
			// know how to bind but text.
			yield* sql`
				INSERT INTO ${store.hashes} (global_seq, transaction_id, event_id,
					aggregate_type, aggregate_id, envelope_hash, payload_hash, event_hash, seal_seq)
				SELECT (r->>'g')::bigint, (r->>'t')::xid8, (r->>'e')::uuid, r->>'at', r->>'ai',
					r->>'eh', r->>'ph', r->>'h', ${seal.sealSeq}
				FROM jsonb_array_elements(${JSON.stringify(rows)}::text::jsonb) AS r
			`;
		}

		if (accessHashes.length > 0) {
			const rows = accessHashes.map((each) => ({
				s: each.seq,
				t: each.transactionId ?? "0",
				id: each.accessId,
				h: each.accessHash,
			}));

			yield* sql`
				INSERT INTO ${store.accessHashes} (seq, transaction_id, access_id, access_hash, seal_seq)
				SELECT (r->>'s')::bigint, (r->>'t')::xid8, r->>'id', r->>'h', ${seal.sealSeq}
				FROM jsonb_array_elements(${JSON.stringify(rows)}::text::jsonb) AS r
			`;
		}

		for (const [ordinal, record] of records.entries()) {
			yield* sql`
				INSERT INTO ${store.entries} (seal_seq, ordinal, kind, aggregate_type,
					aggregate_id, event_id, entry)
				VALUES (${seal.sealSeq}, ${ordinal}, ${record.kind},
					${record.kind === "tombstone" ? record.aggregateType : null},
					${record.kind === "tombstone" ? record.aggregateId : null},
					${record.kind === "rewrite" ? record.eventId : null}::text::uuid,
					${JSON.stringify(record)}::text::jsonb)
			`;
		}
	});

	const advance = (
		force: boolean,
	): Effect.Effect<Advance, PgLogSealerError<E>, R> =>
		transactional(
			sql,
			"Failed to seal the log",
		)(
			Effect.gen(function* () {
				const claimed = yield* checkpoints.claim(name);

				if (claimed === undefined) return { status: "busy" } as const;

				const batch = yield* reader.readAll(claimed, {
					limit: every,
					filter: { includeArchived: true },
				});

				const lastAccess = yield* store.latestAccessPosition;

				const accessBatch = yield* store.readFinalAccesses(lastAccess, every);

				const full =
					batch.events.length >= every || accessBatch.records.length >= every;

				if (!full && !force) {
					return {
						status: "waiting",
						next: batch.next,
						nextAccess: accessBatch.next,
					} as const;
				}

				const records = yield* pendingSealEntries(store);

				if (
					batch.events.length === 0 &&
					accessBatch.records.length === 0 &&
					records.length === 0
				) {
					return {
						status: "waiting",
						next: batch.next,
						nextAccess: accessBatch.next,
					} as const;
				}

				const prepared = yield* prepareSeal({
					events: batch.events.map((event) => ({
						...event,
						position: toSealPosition(event),
					})),
					accesses: accessBatch.records,
					records,
					last: yield* store.latestSeal,
					start: startSealPosition,
					sealedAt: new Date(yield* Clock.currentTimeMillis),
					sign: options.sign,
				});

				const { seal } = prepared;

				yield* write(prepared);
				yield* checkpoints.write(name, batch.next);

				if (options.onSeal !== undefined) yield* options.onSeal(seal);

				return {
					status: "sealed",
					seal,
					next: batch.next,
					nextAccess: accessBatch.next,
				} as const;
			}),
		);

	const sealUpTo = (force: boolean) =>
		Effect.gen(function* () {
			const target = yield* store.eventTip;
			const accessTarget = yield* store.accessTip;
			const sealed: Array<Seal> = [];

			while (true) {
				const outcome = yield* advance(force);

				if (outcome.status === "sealed") {
					sealed.push(outcome.seal);

					if (
						eventReached(outcome.next, target) &&
						accessReached(outcome.nextAccess, accessTarget)
					) {
						return sealed as ReadonlyArray<Seal>;
					}

					continue;
				}

				if (
					outcome.status === "waiting" &&
					eventReached(outcome.next, target) &&
					accessReached(outcome.nextAccess, accessTarget)
				) {
					return sealed as ReadonlyArray<Seal>;
				}

				// Another node is sealing, or a transaction older than the target
				// is still open and the log is not final up to it yet.
				yield* Effect.sleep("5 millis");
			}
		});

	const step = Effect.map(advance(false), (outcome) =>
		outcome.status === "sealed" ? outcome.seal : undefined,
	);

	const catchUp = sealUpTo(false);

	const run = (runOptions: PgLogSealerRunOptions = {}) =>
		catchUp.pipe(
			Effect.catch((error) =>
				Effect.logWarning("The log sealer failed a pass", error),
			),
			Effect.andThen(Effect.sleep(runOptions.interval ?? Duration.seconds(1))),
			Effect.forever,
		);

	return {
		name,
		step,
		catchUp,
		sealNow: sealUpTo(true),
		run,
	};
});

/**
 * Runs a log sealer in the background for as long as the layer lives: add it
 * to an application the way a projector is added.
 */
export const layerPgLogSealer = <E = never, R = never>(
	options: PgLogSealerOptions<E, R> & PgLogSealerRunOptions = {},
): Layer.Layer<never, DataError, SqlClient | R> =>
	Layer.effectDiscard(
		Effect.gen(function* () {
			const sealer = yield* makePgLogSealer(options);

			yield* Effect.forkScoped(sealer.run(options));
		}),
	);
