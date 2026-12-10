import { Effect } from "effect";
import {
	GENESIS_SEAL_HASH,
	combineEventHash,
	computeSealHash,
	hashAccessRecord,
	hashStoredEvent,
} from "./hash";
import type { SealSigner, SealSigningError } from "./signing";
import {
	type AccessPosition,
	type AccessRecordHashInput,
	type EventHashInput,
	type LogBreakKind,
	type RecordedRewrite,
	type RewrittenEvent,
	type Seal,
	type SealEntry,
	type SealPosition,
	type SealedAccessEntry,
	type SealedEventEntry,
	type SealedRewriteEntry,
	type SealedTombstoneEntry,
	type TombstonedAggregate,
	type VerifyLogOptions,
	type VerifyLogReport,
	compareAccessPositions,
	compareSealPositions,
	sealSignatureInputOf,
	verifyRewriteChain,
} from "./types";

/**
 * Where a recorded rewrite of a payload is read from, on every store: one row
 * per rewrite, holding the event's id, when, why, by whom and the payload's
 * hash before and after, never the payload. A sealer and a verifier read it
 * when it exists and pass over it when it does not. Its columns are
 * `event_id`, `rewritten_at`, `reason`, `actor`, `payload_hash_before` and
 * `payload_hash_after`.
 */
export const DEFAULT_EVENT_REWRITES_TABLE = "event_rewrites";

/**
 * Where reads of protected data are recorded, on every store: one row per
 * read, ordered by `seq`. A sealer and a verifier read it when it exists and
 * pass over it when it does not.
 */
export const DEFAULT_SUBJECT_ACCESS_TABLE = "subject_access";

/** An event as stored, with its place in the log. */
export interface PositionedEvent extends EventHashInput {
	readonly position: SealPosition;
}

/** An access record as stored, with its position in the access log. */
export interface PositionedAccessRecord extends AccessRecordHashInput {
	readonly seq: number;
	readonly transactionId?: string | undefined;
	/**
	 * Present when a stored row's columns could not be decoded cleanly (for
	 * example invalid JSON in `what` or a non-boolean `emergency` value in
	 * SQLite); verification reports such a row as `altered`.
	 */
	readonly malformed?: string | undefined;
}

/** A row of the sealer's hashes table: the hash of one event it sealed. */
export interface StoredEventHash {
	readonly position: SealPosition;
	readonly eventId: string;
	readonly aggregateType: string;
	readonly aggregateId: string;
	readonly envelopeHash: string;
	readonly payloadHash: string;
	readonly eventHash: string;
	readonly sealSeq: number;
}

/** A row of the sealer's access hashes table: the hash of one access record it sealed. */
export interface StoredAccessHash {
	readonly seq: number;
	readonly transactionId?: string | undefined;
	readonly accessId: string;
	readonly accessHash: string;
	readonly sealSeq: number;
}

/** A tombstone as the store's marker table holds it. */
export interface StoredTombstone {
	readonly aggregateType: string;
	readonly aggregateId: string;
	/** ISO-8601 UTC, to the millisecond. */
	readonly tombstonedAt: string;
}

/** A tombstone or a rewrite, and the seal that committed to it. */
export interface SealedRecord {
	readonly sealSeq: number;
	readonly entry: SealedTombstoneEntry | SealedRewriteEntry;
}

/** An event in a seal's range that the seal does not cover. */
export interface UncoveredEvent {
	readonly eventId: string;
	readonly position: SealPosition;
	/** Whether any seal has a hash of it. */
	readonly hashed: boolean;
}

/** An access record in a seal's range that the seal does not cover. */
export interface UncoveredAccessRecord {
	readonly accessId: string;
	readonly seq: number;
	readonly transactionId?: string | undefined;
	/** Whether any seal has a hash of it. */
	readonly hashed: boolean;
}

/**
 * The reads a sealer and a verifier need of one log, whatever stores it. A
 * store answers each the same way; the algorithms over them live here.
 */
export interface LogIntegrityReads<E> {
	/** The position before the first event. */
	readonly start: SealPosition;
	/** Every seal, in the order of the chain. */
	readonly allSeals: Effect.Effect<ReadonlyArray<Seal>, E>;
	readonly latestSeal: Effect.Effect<Seal | undefined, E>;
	/** Every tombstone and rewrite some seal committed to, in chain order. */
	readonly sealedEntries: Effect.Effect<ReadonlyArray<SealedRecord>, E>;
	/** Every tombstone the events table's marker table holds, oldest first. */
	readonly tombstones: Effect.Effect<ReadonlyArray<StoredTombstone>, E>;
	/** Every recorded rewrite, oldest first; none when there is no table. */
	readonly recordedRewrites: Effect.Effect<ReadonlyArray<RecordedRewrite>, E>;
	/** The hashes seal `sealSeq` committed to, in log order. */
	readonly hashesOf: (
		sealSeq: number,
	) => Effect.Effect<ReadonlyArray<StoredEventHash>, E>;
	/** The events with these ids that are still stored, by id. */
	readonly eventsById: (
		ids: ReadonlyArray<string>,
	) => Effect.Effect<ReadonlyMap<string, PositionedEvent>, E>;
	/** The first event in `(after, upTo]` that seal `sealSeq` does not cover. */
	readonly firstUncovered: (
		after: SealPosition,
		upTo: SealPosition,
		sealSeq: number,
	) => Effect.Effect<UncoveredEvent | undefined, E>;
	/** How many events lie past `after`, and no further than `upTo`. */
	readonly countAfter: (
		after: SealPosition,
		upTo: SealPosition | undefined,
	) => Effect.Effect<number, E>;
	/** The access record hashes seal `sealSeq` committed to, in log order. */
	readonly accessHashesOf: (
		sealSeq: number,
	) => Effect.Effect<ReadonlyArray<StoredAccessHash>, E>;
	/** The highest access position covered by seals up to `sealSeq`, or `undefined` if none. */
	readonly accessPositionUpTo: (
		sealSeq: number,
	) => Effect.Effect<AccessPosition | undefined, E>;
	/** The access records with these ids that are still stored, by id. */
	readonly accessesById: (
		ids: ReadonlyArray<string>,
	) => Effect.Effect<ReadonlyMap<string, PositionedAccessRecord>, E>;
	/**
	 * The first access record in `(after, upTo]` — or `<= upTo` when `after` is
	 * `undefined` — that seal `sealSeq` does not cover.
	 */
	readonly firstUncoveredAccess: (
		after: AccessPosition | undefined,
		upTo: AccessPosition,
		sealSeq: number,
	) => Effect.Effect<UncoveredAccessRecord | undefined, E>;
	/**
	 * How many access records lie past `after` — or all of them when `after` is
	 * `undefined`; `0` when there is no table.
	 */
	readonly countAccessesAfter: (
		after: AccessPosition | undefined,
	) => Effect.Effect<number, E>;
}

export const aggregateKey = (aggregateType: string, aggregateId: string) =>
	`${aggregateType}\u0000${aggregateId}`;

export const rewriteKey = (rewrite: RecordedRewrite) =>
	`${rewrite.eventId}\u0000${rewrite.rewrittenAt.toISOString()}\u0000${rewrite.payloadHashAfter}`;

export const tombstoneEntryOf = (
	tombstone: StoredTombstone,
): SealedTombstoneEntry => ({
	kind: "tombstone",
	aggregateType: tombstone.aggregateType,
	aggregateId: tombstone.aggregateId,
	tombstonedAt: tombstone.tombstonedAt,
});

export const rewriteEntryOf = (
	rewrite: RecordedRewrite,
): SealedRewriteEntry => ({
	kind: "rewrite",
	eventId: rewrite.eventId,
	rewrittenAt: rewrite.rewrittenAt.toISOString(),
	payloadHashBefore: rewrite.payloadHashBefore,
	payloadHashAfter: rewrite.payloadHashAfter,
	reason: rewrite.reason,
	actor: rewrite.actor,
});

export const rewriteOfEntry = (entry: SealedRewriteEntry): RecordedRewrite => ({
	eventId: entry.eventId,
	rewrittenAt: new Date(entry.rewrittenAt),
	reason: entry.reason,
	actor: entry.actor,
	payloadHashBefore: entry.payloadHashBefore,
	payloadHashAfter: entry.payloadHashAfter,
});

/** The tombstones and rewrites no seal has committed to yet, oldest first. */
export const pendingSealEntries = <E>(
	reads: LogIntegrityReads<E>,
): Effect.Effect<ReadonlyArray<SealEntry>, E> =>
	Effect.gen(function* () {
		const tombstoned = new Set<string>();
		const rewritten = new Set<string>();

		for (const { entry } of yield* reads.sealedEntries) {
			if (entry.kind === "tombstone") {
				tombstoned.add(aggregateKey(entry.aggregateType, entry.aggregateId));
			} else {
				rewritten.add(rewriteKey(rewriteOfEntry(entry)));
			}
		}

		const pending: Array<SealEntry> = [];

		for (const tombstone of yield* reads.tombstones) {
			if (
				!tombstoned.has(
					aggregateKey(tombstone.aggregateType, tombstone.aggregateId),
				)
			) {
				pending.push(tombstoneEntryOf(tombstone));
			}
		}

		for (const rewrite of yield* reads.recordedRewrites) {
			if (!rewritten.has(rewriteKey(rewrite))) {
				pending.push(rewriteEntryOf(rewrite));
			}
		}

		return pending;
	});

/** A seal ready to commit, with the hashes of the events and access records it covers. */
export interface PreparedSeal {
	readonly seal: Seal;
	readonly hashes: ReadonlyArray<StoredEventHash>;
	readonly accessHashes: ReadonlyArray<StoredAccessHash>;
	/** The tombstones and rewrites it commits to, in its order. */
	readonly records: ReadonlyArray<SealEntry>;
}

export interface PrepareSealInput {
	/** The events it covers, in log order. */
	readonly events: ReadonlyArray<PositionedEvent>;
	/** The access records it covers, in `seq` order. */
	readonly accesses?: ReadonlyArray<PositionedAccessRecord> | undefined;
	readonly records: ReadonlyArray<SealEntry>;
	/** The seal it chains from; `undefined` for the first. */
	readonly last: Seal | undefined;
	/** The log's position before its first event. */
	readonly start: SealPosition;
	readonly sealedAt: Date;
	readonly sign?: SealSigner | undefined;
}

/**
 * Hashes each event and access record, chains the next seal from `last` over
 * the hashes and the records, and signs it when a signer is given. Writes
 * nothing.
 */
export const prepareSeal = Effect.fnUntraced(function* (
	input: PrepareSealInput,
): Effect.fn.Return<PreparedSeal, SealSigningError> {
	const sealSeq = (input.last?.sealSeq ?? 0) + 1;
	const previousHash = input.last?.sealHash ?? GENESIS_SEAL_HASH;

	const hashes = input.events.map((event): StoredEventHash => {
		const digest = hashStoredEvent(event);

		return {
			position: event.position,
			eventId: event.eventId,
			aggregateType: event.aggregateType,
			aggregateId: event.aggregateId,
			envelopeHash: digest.envelopeHash,
			payloadHash: digest.payloadHash,
			eventHash: digest.eventHash,
			sealSeq,
		};
	});

	const accessHashes = (input.accesses ?? []).map(
		(record): StoredAccessHash => ({
			seq: record.seq,
			...(record.transactionId === undefined
				? {}
				: { transactionId: record.transactionId }),
			accessId: record.id,
			accessHash: hashAccessRecord(record),
			sealSeq,
		}),
	);

	const entries: Array<SealEntry> = [
		...hashes.map((each): SealedEventEntry => ({
			kind: "event",
			position: each.position,
			eventId: each.eventId,
			eventHash: each.eventHash,
		})),
		...accessHashes.map((each): SealedAccessEntry => ({
			kind: "access",
			seq: each.seq,
			...(each.transactionId === undefined
				? {}
				: { transactionId: each.transactionId }),
			accessId: each.accessId,
			accessHash: each.accessHash,
		})),
		...input.records,
	];

	const unsigned: Seal = {
		sealSeq,
		previousHash,
		sealHash: computeSealHash({ sealSeq, previousHash, entries }),
		eventCount: hashes.length,
		position: hashes.at(-1)?.position ?? input.last?.position ?? input.start,
		sealedAt: input.sealedAt,
	};

	const seal: Seal =
		input.sign === undefined
			? unsigned
			: {
					...unsigned,
					signature: yield* input.sign.sign(sealSignatureInputOf(unsigned)),
				};

	return { seal, hashes, accessHashes, records: input.records };
});

interface Break {
	readonly kind: LogBreakKind;
	readonly at: SealPosition;
	readonly eventId?: string | undefined;
	readonly accessId?: string | undefined;
	readonly accessSeq?: number | undefined;
	readonly sealSeq: number;
	readonly detail: string;
}

const samePosition = (a: SealPosition, b: SealPosition): boolean =>
	compareSealPositions(a, b) === 0;

const accessPositionOf = (item: {
	readonly seq: number;
	readonly transactionId?: string | undefined;
}): AccessPosition =>
	item.transactionId === undefined
		? { seq: item.seq }
		: { seq: item.seq, transactionId: item.transactionId };

const accessPositionText = (position: AccessPosition): string =>
	position.transactionId === undefined
		? `seq ${position.seq}`
		: `${position.transactionId}/${position.seq}`;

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

const positionText = (position: SealPosition): string =>
	position.transactionId === undefined
		? `${position.globalSeq}`
		: `${position.transactionId}/${position.globalSeq}`;

/** Every tombstone, and whether a seal has committed to it. */
const tombstonesOf = (
	sealed: ReadonlyArray<SealedRecord>,
	stored: ReadonlyArray<StoredTombstone>,
): Map<string, TombstonedAggregate> => {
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

	for (const tombstone of stored) {
		const key = aggregateKey(tombstone.aggregateType, tombstone.aggregateId);

		if (found.has(key)) continue;

		found.set(key, {
			aggregateType: tombstone.aggregateType,
			aggregateId: tombstone.aggregateId,
			tombstonedAt: new Date(tombstone.tombstonedAt),
			sealed: false,
		});
	}

	return found;
};

/**
 * Every recorded rewrite, by event, oldest first, and which of them a seal
 * has committed to. A record removed from the rewrites table after it was
 * sealed is still read from its seal.
 */
const rewritesOf = (
	sealedRecords: ReadonlyArray<SealedRecord>,
	stored: ReadonlyArray<RecordedRewrite>,
) => {
	const sealed = new Set<string>();
	const byKey = new Map<string, RecordedRewrite>();

	for (const { entry } of sealedRecords) {
		if (entry.kind !== "rewrite") continue;

		const rewrite = rewriteOfEntry(entry);

		sealed.add(rewriteKey(rewrite));
		byKey.set(rewriteKey(rewrite), rewrite);
	}

	for (const rewrite of stored) {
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
};

/**
 * Recomputes every seal from `from` to `to` — every one when omitted — from
 * the events as `reads` finds them now, and answers with the first break and
 * its kind, or with the position verified up to. Events past the last seal
 * are counted as `unsealed`, not as sound.
 *
 * A tombstoned aggregate's sealed events are gone on purpose, and an event
 * whose payload changed through a chain of recorded rewrites was changed on
 * purpose: both are reported as what they are, with whether a seal has
 * committed to the record of it yet. A store that cannot read in one
 * snapshot may see a tombstone or a rewrite land while it reads: before an
 * event is called missing or altered, the tombstones or rewrites are read
 * again.
 */
export const verifySealedLog = Effect.fnUntraced(function* <E>(
	reads: LogIntegrityReads<E>,
	options: VerifyLogOptions = {},
): Effect.fn.Return<VerifyLogReport, E | SealSigningError> {
	const { from, to, afterSealSeq, verifier, externalSeals } = options;
	const seals = yield* reads.allSeals;
	const records = yield* reads.sealedEntries;
	let tombstones = tombstonesOf(records, yield* reads.tombstones);
	let rewrites = rewritesOf(records, yield* reads.recordedRewrites);

	const external = new Map(
		(externalSeals ?? []).map((seal) => [seal.sealSeq, seal]),
	);

	const inRange = (seal: Seal): boolean =>
		(afterSealSeq === undefined || seal.sealSeq > afterSealSeq) &&
		(from === undefined || compareSealPositions(seal.position, from) > 0) &&
		(to === undefined || compareSealPositions(seal.position, to) <= 0);

	const report = Effect.fnUntraced(function* () {
		const rewritten = yield* Effect.forEach(
			[...rewrites.byEvent.entries()],
			([eventId, list]) =>
				Effect.map(reads.eventsById([eventId]), (found): RewrittenEvent => ({
					eventId,
					position: found.get(eventId)?.position ?? reads.start,
					rewrites: list,
					sealed: list.every((rewrite) =>
						rewrites.sealed.has(rewriteKey(rewrite)),
					),
				})),
		);

		return { tombstoned: [...tombstones.values()], rewritten };
	});

	const broken = (found: Break, verifiedTo: SealPosition | undefined) =>
		Effect.map(report(), (meant): VerifyLogReport => ({
			status: "broken",
			kind: found.kind,
			at: found.at,
			eventId: found.eventId,
			...(found.accessId === undefined ? {} : { accessId: found.accessId }),
			...(found.accessSeq === undefined ? {} : { accessSeq: found.accessSeq }),
			sealSeq: found.sealSeq,
			detail: found.detail,
			verifiedTo,
			...meant,
		}));

	let anchor: Seal | undefined;
	let anchorAccessResolved = false;
	let lastAccessPosition: AccessPosition | undefined;
	let accessSealedTo: number | undefined;
	let verifiedTo: SealPosition | undefined;
	let lastSealSeq: number | undefined;
	let sealCount = 0;
	let verifiedEvents = 0;
	let verifiedAccesses = 0;

	for (const seal of seals) {
		// The seals up to `from` or `afterSealSeq` are not verified; the last of
		// them is what the first verified one has to chain from.
		if (
			(afterSealSeq !== undefined && seal.sealSeq <= afterSealSeq) ||
			(from !== undefined && compareSealPositions(seal.position, from) <= 0)
		) {
			anchor = seal;

			continue;
		}

		if (to !== undefined && compareSealPositions(seal.position, to) > 0) break;

		if (!anchorAccessResolved) {
			anchorAccessResolved = true;

			if (anchor !== undefined) {
				lastAccessPosition = yield* reads.accessPositionUpTo(anchor.sealSeq);
			}
		}

		const fail = (
			kind: LogBreakKind,
			detail: string,
			at: SealPosition = seal.position,
			eventId?: string,
			accessId?: string,
			accessSeq?: number,
		) =>
			broken(
				{
					kind,
					at,
					eventId,
					accessId,
					accessSeq,
					sealSeq: seal.sealSeq,
					detail,
				},
				verifiedTo,
			);

		// The chain first: a seal missing between two others would otherwise
		// show as events its successor does not cover.
		const expectedSeq = (anchor?.sealSeq ?? 0) + 1;
		const expectedPrevious = anchor?.sealHash ?? GENESIS_SEAL_HASH;

		if (seal.sealSeq !== expectedSeq) {
			return yield* fail(
				"broken_chain",
				`Seal ${seal.sealSeq} follows seal ${expectedSeq - 1}: seal ${expectedSeq} is missing`,
			);
		}

		if (seal.previousHash !== expectedPrevious) {
			return yield* fail(
				"broken_chain",
				`Seal ${seal.sealSeq} does not chain from the hash of seal ${expectedSeq - 1}`,
			);
		}

		const hashes = yield* reads.hashesOf(seal.sealSeq);
		const present = yield* reads.eventsById(hashes.map((each) => each.eventId));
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
				const key = aggregateKey(stored.aggregateType, stored.aggregateId);

				if (!tombstones.has(key)) {
					tombstones = tombstonesOf(
						yield* reads.sealedEntries,
						yield* reads.tombstones,
					);
				}

				if (tombstones.has(key)) {
					entries.push(entry(stored.eventHash));

					continue;
				}

				return yield* fail(
					"missing",
					`Event ${stored.eventId} of ${stored.aggregateType} ${stored.aggregateId} is sealed but no longer in the log`,
					stored.position,
					stored.eventId,
				);
			}

			if (!samePosition(event.position, stored.position)) {
				return yield* fail(
					"out_of_order",
					`Event ${stored.eventId} was sealed at ${positionText(stored.position)} and is now at ${positionText(event.position)}`,
					stored.position,
					stored.eventId,
				);
			}

			const digest = hashStoredEvent(event);

			if (digest.envelopeHash !== stored.envelopeHash) {
				return yield* fail(
					"altered",
					`Event ${stored.eventId} differs from what was sealed, outside its payload`,
					stored.position,
					stored.eventId,
				);
			}

			const explained = () =>
				verifyRewriteChain(
					stored.payloadHash,
					digest.payloadHash,
					rewritesFrom(
						stored.payloadHash,
						rewrites.byEvent.get(stored.eventId) ?? [],
					),
				);

			if (digest.payloadHash !== stored.payloadHash && !explained()) {
				rewrites = rewritesOf(
					yield* reads.sealedEntries,
					yield* reads.recordedRewrites,
				);

				if (!explained()) {
					return yield* fail(
						"altered",
						`The payload of event ${stored.eventId} differs from what was sealed, and no recorded rewrite explains it`,
						stored.position,
						stored.eventId,
					);
				}
			}

			verifiedEvents++;
			entries.push(
				entry(combineEventHash(digest.envelopeHash, stored.payloadHash)),
			);
		}

		const uncovered = yield* reads.firstUncovered(
			anchor?.position ?? reads.start,
			seal.position,
			seal.sealSeq,
		);

		if (uncovered !== undefined) {
			return yield* uncovered.hashed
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
			return yield* fail(
				"missing",
				`Seal ${seal.sealSeq} covers ${seal.eventCount} events and the hashes of ${hashes.length} remain`,
			);
		}

		const accessHashes = yield* reads.accessHashesOf(seal.sealSeq);

		if (accessHashes.length > 0) {
			const firstAccess = accessHashes[0] as StoredAccessHash;
			const firstAccessPos = accessPositionOf(firstAccess);

			if (
				lastAccessPosition !== undefined &&
				compareAccessPositions(firstAccessPos, lastAccessPosition) <= 0
			) {
				return yield* fail(
					"out_of_order",
					`Access record ${firstAccess.accessId} (${accessPositionText(firstAccessPos)}) in seal ${seal.sealSeq} is not after ${accessPositionText(lastAccessPosition)}`,
					seal.position,
					undefined,
					firstAccess.accessId,
					firstAccess.seq,
				);
			}

			const presentAccesses = yield* reads.accessesById(
				accessHashes.map((each) => each.accessId),
			);

			for (const stored of accessHashes) {
				const record = presentAccesses.get(stored.accessId);

				if (record === undefined) {
					return yield* fail(
						"missing",
						`Access record ${stored.accessId} (seq ${stored.seq}) is sealed but no longer in the access log`,
						seal.position,
						undefined,
						stored.accessId,
						stored.seq,
					);
				}

				const storedPos = accessPositionOf(stored);
				const recordPos = accessPositionOf(record);

				if (compareAccessPositions(recordPos, storedPos) !== 0) {
					return yield* fail(
						"out_of_order",
						`Access record ${stored.accessId} was sealed at ${accessPositionText(storedPos)} and is now at ${accessPositionText(recordPos)}`,
						seal.position,
						undefined,
						stored.accessId,
						stored.seq,
					);
				}

				if (record.malformed !== undefined) {
					return yield* fail(
						"altered",
						`Access record ${stored.accessId} (seq ${stored.seq}) has an invalid stored representation: ${record.malformed}`,
						seal.position,
						undefined,
						stored.accessId,
						stored.seq,
					);
				}

				const accessHash = hashAccessRecord(record);

				if (accessHash !== stored.accessHash) {
					return yield* fail(
						"altered",
						`Access record ${stored.accessId} (seq ${stored.seq}) differs from what was sealed`,
						seal.position,
						undefined,
						stored.accessId,
						stored.seq,
					);
				}

				verifiedAccesses++;
				entries.push({
					kind: "access",
					seq: stored.seq,
					...(stored.transactionId === undefined
						? {}
						: { transactionId: stored.transactionId }),
					accessId: stored.accessId,
					accessHash,
				});
			}

			const upToAccessPos = accessPositionOf(accessHashes.at(-1)!);

			const uncoveredAccess = yield* reads.firstUncoveredAccess(
				lastAccessPosition,
				upToAccessPos,
				seal.sealSeq,
			);

			if (uncoveredAccess !== undefined) {
				return yield* uncoveredAccess.hashed
					? fail(
							"out_of_order",
							`Access record ${uncoveredAccess.accessId} (seq ${uncoveredAccess.seq}) lies in the range of seal ${seal.sealSeq}, which did not seal it`,
							seal.position,
							undefined,
							uncoveredAccess.accessId,
							uncoveredAccess.seq,
						)
					: fail(
							"altered",
							`Access record ${uncoveredAccess.accessId} (seq ${uncoveredAccess.seq}) lies in the range of seal ${seal.sealSeq}, and no seal covers it`,
							seal.position,
							undefined,
							uncoveredAccess.accessId,
							uncoveredAccess.seq,
						);
			}

			lastAccessPosition = upToAccessPos;
			accessSealedTo = upToAccessPos.seq;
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
			return yield* fail(
				"altered",
				`Seal ${seal.sealSeq} does not match the events it covers: what it committed to was changed`,
			);
		}

		if (verifier !== undefined) {
			const valid =
				seal.signature !== undefined &&
				(yield* verifier.verify(sealSignatureInputOf(seal), seal.signature));

			if (!valid) {
				return yield* fail(
					"invalid_signature",
					seal.signature === undefined
						? `Seal ${seal.sealSeq} is not signed`
						: `The signature of seal ${seal.sealSeq} does not verify`,
				);
			}
		}

		const kept = external.get(seal.sealSeq);

		if (kept !== undefined && !sameSeal(kept, seal)) {
			return yield* fail(
				"broken_chain",
				`Seal ${seal.sealSeq} differs from the one kept outside the database`,
			);
		}

		anchor = seal;
		verifiedTo = seal.position;
		lastSealSeq = seal.sealSeq;
		sealCount++;
	}

	const last = seals.at(-1);

	for (const kept of [...external.values()].toSorted(
		(a, b) => a.sealSeq - b.sealSeq,
	)) {
		if (!inRange(kept)) continue;

		if (last === undefined || kept.sealSeq > last.sealSeq) {
			return yield* broken(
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

	const unsealed = yield* reads.countAfter(last?.position ?? reads.start, to);

	const sealedAccessPosition =
		last === undefined
			? undefined
			: yield* reads.accessPositionUpTo(last.sealSeq);

	const unsealedAccesses =
		yield* reads.countAccessesAfter(sealedAccessPosition);

	return {
		status: "sound",
		sealedTo: verifiedTo,
		lastSealSeq,
		sealCount,
		verifiedEvents,
		unsealed,
		verifiedAccesses,
		unsealedAccesses,
		accessSealedTo,
		...(yield* report()),
	} satisfies VerifyLogReport;
});
