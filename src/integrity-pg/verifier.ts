import type { DataError } from "@lemol/framework/core";
import {
	DEFAULT_EVENTS_TABLE,
	transactional,
} from "@lemol/framework/eventstore-pg";
import {
	type EventDigest,
	GENESIS_SEAL_HASH,
	type LogBreakKind,
	type RecordedRewrite,
	type RewrittenEvent,
	type Seal,
	type SealEntry,
	type SealPosition,
	type SealSigningError,
	type SealedEventEntry,
	type TombstonedAggregate,
	type VerifyLogOptions,
	type VerifyLogReport,
	combineEventHash,
	compareSealPositions,
	computeSealHash,
	hashStoredEvent,
	sealSignatureInputOf,
	verifyRewriteChain,
} from "@lemol/framework/integrity";
import { Effect } from "effect";
import { SqlClient } from "effect/sql/SqlClient";
import { DEFAULT_EVENT_REWRITES_TABLE } from "./schema";
import {
	aggregateKey,
	makeIntegrityStore,
	rewriteKey,
	rewriteOfEntry,
	startSealPosition,
} from "./store";

export interface PgLogVerifierOptions {
	readonly eventsTable?: string | undefined;
	/** Where recorded rewrites are read: see `DEFAULT_EVENT_REWRITES_TABLE`. */
	readonly rewritesTable?: string | undefined;
}

export interface PgLogVerifier {
	/**
	 * Recomputes every seal from `from` to `to` — every one when omitted —
	 * from the events as they are stored now, and answers with the first break
	 * and its kind, or with the position verified up to. Events past the last
	 * seal are counted as `unsealed`, not as sound.
	 *
	 * A tombstoned aggregate's sealed events are gone on purpose, and an event
	 * whose payload changed through a chain of recorded rewrites was changed on
	 * purpose: both are reported as what they are, with whether a seal has
	 * committed to the record of it yet.
	 *
	 * It reads in one read-only transaction of its own: call it outside any.
	 */
	readonly verifyLog: (
		options?: VerifyLogOptions,
	) => Effect.Effect<VerifyLogReport, DataError | SealSigningError>;
	/** The digest of an event as it is stored now, or `undefined` when it is not. */
	readonly hashOf: (
		eventId: string,
	) => Effect.Effect<EventDigest | undefined, DataError>;
}

interface Break {
	readonly kind: LogBreakKind;
	readonly at: SealPosition;
	readonly eventId?: string | undefined;
	readonly sealSeq: number;
	readonly detail: string;
}

const samePosition = (a: SealPosition, b: SealPosition): boolean =>
	compareSealPositions(a, b) === 0;

const sameSeal = (a: Seal, b: Seal): boolean =>
	a.sealSeq === b.sealSeq &&
	a.previousHash === b.previousHash &&
	a.sealHash === b.sealHash &&
	a.eventCount === b.eventCount &&
	samePosition(a.position, b.position) &&
	a.sealedAt.getTime() === b.sealedAt.getTime() &&
	a.signature?.algorithm === b.signature?.algorithm &&
	a.signature?.keyId === b.signature?.keyId &&
	a.signature?.value === b.signature?.value;

/** The rewrites that lead from `from`, in the order they were made. */
const rewritesFrom = (
	from: string,
	rewrites: ReadonlyArray<RecordedRewrite>,
): ReadonlyArray<RecordedRewrite> => {
	const start = rewrites.findIndex(
		(rewrite) => rewrite.payloadHashBefore === from,
	);

	return start === -1 ? [] : rewrites.slice(start);
};

export const makePgLogVerifier = Effect.fnUntraced(function* (
	options: PgLogVerifierOptions = {},
): Effect.fn.Return<PgLogVerifier, never, SqlClient> {
	const sql = (yield* SqlClient).withoutTransforms();

	const store = makeIntegrityStore(
		sql,
		options.eventsTable ?? DEFAULT_EVENTS_TABLE,
		options.rewritesTable ?? DEFAULT_EVENT_REWRITES_TABLE,
	);

	/** Every tombstone, and whether a seal has committed to it. */
	const tombstonesNow = Effect.gen(function* () {
		const sealed = yield* store.sealedEntries;
		const found = new Map<string, TombstonedAggregate>();

		for (const { entry } of sealed) {
			if (entry.kind !== "tombstone") continue;

			found.set(aggregateKey(entry.aggregateType, entry.aggregateId), {
				aggregateType: entry.aggregateType,
				aggregateId: entry.aggregateId,
				tombstonedAt: new Date(entry.tombstonedAt),
				sealed: true,
			});
		}

		for (const row of yield* store.tombstoneRows) {
			const key = aggregateKey(row.aggregate_type, row.aggregate_id);

			if (found.has(key)) continue;

			found.set(key, {
				aggregateType: row.aggregate_type,
				aggregateId: row.aggregate_id,
				tombstonedAt: new Date(row.tombstoned_at),
				sealed: false,
			});
		}

		return found;
	});

	/**
	 * Every recorded rewrite, by event, oldest first, and which of them a seal
	 * has committed to. A record removed from the rewrites table after it was
	 * sealed is still read from its seal.
	 */
	const rewritesNow = Effect.gen(function* () {
		const sealed = new Set<string>();
		const byKey = new Map<string, RecordedRewrite>();

		for (const { entry } of yield* store.sealedEntries) {
			if (entry.kind !== "rewrite") continue;

			const rewrite = rewriteOfEntry(entry);

			sealed.add(rewriteKey(rewrite));
			byKey.set(rewriteKey(rewrite), rewrite);
		}

		for (const rewrite of yield* store.recordedRewrites) {
			if (!byKey.has(rewriteKey(rewrite))) {
				byKey.set(rewriteKey(rewrite), rewrite);
			}
		}

		const byEvent = new Map<string, Array<RecordedRewrite>>();

		for (const rewrite of byKey.values()) {
			const list = byEvent.get(rewrite.eventId) ?? [];

			list.push(rewrite);
			byEvent.set(rewrite.eventId, list);
		}

		for (const list of byEvent.values()) {
			list.sort((a, b) => a.rewrittenAt.getTime() - b.rewrittenAt.getTime());
		}

		return { byEvent, sealed };
	});

	const verifyInSnapshot = Effect.fnUntraced(function* (
		verifyOptions: VerifyLogOptions = {},
	): Effect.fn.Return<VerifyLogReport, DataError | SealSigningError> {
		const { from, to, verifier, externalSeals } = verifyOptions;
		const seals = yield* store.allSeals;
		const tombstones = yield* tombstonesNow;
		const rewrites = yield* rewritesNow;
		const records = yield* store.sealedEntries;
		const external = new Map(
			(externalSeals ?? []).map((seal) => [seal.sealSeq, seal]),
		);

		const inRange = (position: SealPosition): boolean =>
			(from === undefined || compareSealPositions(position, from) > 0) &&
			(to === undefined || compareSealPositions(position, to) <= 0);

		const rewritten = yield* Effect.forEach(
			[...rewrites.byEvent.entries()],
			([eventId, list]) =>
				Effect.gen(function* () {
					const event = yield* store.eventById(eventId);

					return {
						eventId,
						position: event?.position ?? startSealPosition,
						rewrites: list,
						sealed: list.every((rewrite) =>
							rewrites.sealed.has(rewriteKey(rewrite)),
						),
					} satisfies RewrittenEvent;
				}),
		);

		const tombstoned = [...tombstones.values()];

		const broken = (found: Break, verifiedTo: SealPosition | undefined) =>
			({
				status: "broken",
				kind: found.kind,
				at: found.at,
				eventId: found.eventId,
				sealSeq: found.sealSeq,
				detail: found.detail,
				verifiedTo,
				tombstoned,
				rewritten,
			}) satisfies VerifyLogReport;

		let anchor: Seal | undefined;
		let verifiedTo: SealPosition | undefined;
		let sealCount = 0;
		let verifiedEvents = 0;

		for (const seal of seals) {
			// The seals up to `from` are not verified; the last of them is what
			// the first verified one has to chain from.
			if (
				from !== undefined &&
				compareSealPositions(seal.position, from) <= 0
			) {
				anchor = seal;

				continue;
			}

			if (to !== undefined && compareSealPositions(seal.position, to) > 0) {
				break;
			}

			const fail = (
				kind: LogBreakKind,
				detail: string,
				at: SealPosition = seal.position,
				eventId?: string,
			) =>
				broken(
					{ kind, at, eventId, sealSeq: seal.sealSeq, detail },
					verifiedTo,
				);

			// The chain first: a seal missing between two others would otherwise
			// show as events its successor does not cover.
			const expectedSeq = (anchor?.sealSeq ?? 0) + 1;
			const expectedPrevious = anchor?.sealHash ?? GENESIS_SEAL_HASH;

			if (seal.sealSeq !== expectedSeq) {
				return fail(
					"broken_chain",
					`Seal ${seal.sealSeq} follows seal ${expectedSeq - 1}: seal ${expectedSeq} is missing`,
				);
			}

			if (seal.previousHash !== expectedPrevious) {
				return fail(
					"broken_chain",
					`Seal ${seal.sealSeq} does not chain from the hash of seal ${expectedSeq - 1}`,
				);
			}

			const hashes = yield* store.hashesOf(seal.sealSeq);
			const present = yield* store.eventsById(
				hashes.map((each) => each.eventId),
			);

			const entries: Array<SealEntry> = [];

			for (const stored of hashes) {
				const event = present.get(stored.eventId);

				const entry = (eventHash: string): SealedEventEntry => ({
					kind: "event",
					position: stored.position,
					eventId: stored.eventId,
					eventHash,
				});

				if (event === undefined) {
					if (
						tombstones.has(
							aggregateKey(stored.aggregateType, stored.aggregateId),
						)
					) {
						entries.push(entry(stored.eventHash));

						continue;
					}

					return fail(
						"missing",
						`Event ${stored.eventId} of ${stored.aggregateType} ${stored.aggregateId} is sealed but no longer in the log`,
						stored.position,
						stored.eventId,
					);
				}

				if (!samePosition(event.position, stored.position)) {
					return fail(
						"out_of_order",
						`Event ${stored.eventId} was sealed at ${stored.position.transactionId}/${stored.position.globalSeq} and is now at ${event.position.transactionId}/${event.position.globalSeq}`,
						stored.position,
						stored.eventId,
					);
				}

				const digest = hashStoredEvent(event);

				if (digest.envelopeHash !== stored.envelopeHash) {
					return fail(
						"altered",
						`Event ${stored.eventId} differs from what was sealed, outside its payload`,
						stored.position,
						stored.eventId,
					);
				}

				if (
					digest.payloadHash !== stored.payloadHash &&
					!verifyRewriteChain(
						stored.payloadHash,
						digest.payloadHash,
						rewritesFrom(
							stored.payloadHash,
							rewrites.byEvent.get(stored.eventId) ?? [],
						),
					)
				) {
					return fail(
						"altered",
						`The payload of event ${stored.eventId} differs from what was sealed, and no recorded rewrite explains it`,
						stored.position,
						stored.eventId,
					);
				}

				verifiedEvents++;
				entries.push(
					entry(combineEventHash(digest.envelopeHash, stored.payloadHash)),
				);
			}

			const uncovered = yield* store.firstUncovered(
				anchor?.position ?? startSealPosition,
				seal.position,
				seal.sealSeq,
			);

			if (uncovered !== undefined) {
				return uncovered.hashed
					? fail(
							"out_of_order",
							`Event ${uncovered.eventId} lies in the range of seal ${seal.sealSeq}, which did not seal it`,
							uncovered.position,
							uncovered.eventId,
						)
					: fail(
							"altered",
							`Event ${uncovered.eventId} lies in the range of seal ${seal.sealSeq}, and no seal covers it`,
							uncovered.position,
							uncovered.eventId,
						);
			}

			if (hashes.length !== seal.eventCount) {
				return fail(
					"missing",
					`Seal ${seal.sealSeq} covers ${seal.eventCount} events and the hashes of ${hashes.length} remain`,
				);
			}

			for (const record of records) {
				if (record.sealSeq === seal.sealSeq) entries.push(record.entry);
			}

			const recomputed = computeSealHash({
				sealSeq: seal.sealSeq,
				previousHash: seal.previousHash,
				entries,
			});

			if (recomputed !== seal.sealHash) {
				return fail(
					"altered",
					`Seal ${seal.sealSeq} does not match the events it covers: what it committed to was changed`,
				);
			}

			if (verifier !== undefined) {
				const valid =
					seal.signature !== undefined &&
					(yield* verifier.verify(sealSignatureInputOf(seal), seal.signature));

				if (!valid) {
					return fail(
						"invalid_signature",
						seal.signature === undefined
							? `Seal ${seal.sealSeq} is not signed`
							: `The signature of seal ${seal.sealSeq} does not verify`,
					);
				}
			}

			const kept = external.get(seal.sealSeq);

			if (kept !== undefined && !sameSeal(kept, seal)) {
				return fail(
					"broken_chain",
					`Seal ${seal.sealSeq} differs from the one kept outside the database`,
				);
			}

			anchor = seal;
			verifiedTo = seal.position;
			sealCount++;
		}

		const last = seals.at(-1);

		for (const kept of [...external.values()].toSorted(
			(a, b) => a.sealSeq - b.sealSeq,
		)) {
			if (!inRange(kept.position)) continue;

			if (last === undefined || kept.sealSeq > last.sealSeq) {
				return broken(
					{
						kind: "broken_chain",
						at: kept.position,
						sealSeq: kept.sealSeq,
						detail: `Seal ${kept.sealSeq}, kept outside the database, is not in it`,
					},
					verifiedTo,
				);
			}
		}

		const unsealed = yield* store.countAfter(
			last?.position ?? startSealPosition,
			to,
		);

		return {
			status: "sound",
			sealedTo: verifiedTo,
			sealCount,
			verifiedEvents,
			unsealed,
			tombstoned,
			rewritten,
		} satisfies VerifyLogReport;
	});

	const hashOf = (eventId: string) =>
		Effect.map(store.eventById(eventId), (event) =>
			event === undefined ? undefined : hashStoredEvent(event),
		);

	// One snapshot for every read, so a tombstone or a seal that commits
	// while the log is read cannot show as a break. Read-only, it takes no
	// transaction id and holds no consumer's horizon back.
	const verifyLog = (verifyOptions?: VerifyLogOptions) =>
		transactional(
			sql,
			"Failed to verify the log",
		)(
			Effect.andThen(
				sql`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY`,
				verifyInSnapshot(verifyOptions),
			),
		);

	return { verifyLog, hashOf };
});

/** `verifyLog` on the default tables, or the ones given. */
export const verifyPgLog = (
	options: VerifyLogOptions & PgLogVerifierOptions = {},
): Effect.Effect<VerifyLogReport, DataError | SealSigningError, SqlClient> =>
	Effect.flatMap(makePgLogVerifier(options), (verifier) =>
		verifier.verifyLog(options),
	);
