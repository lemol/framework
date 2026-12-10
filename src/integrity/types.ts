import type { Schema } from "effect";
import type { SealVerifier } from "./signing";

/**
 * A JSON-serializable position in the log. SQLite carries only `globalSeq`;
 * Postgres carries `transactionId` as a decimal string alongside it so seals
 * serialize directly to JSON without BigInt errors.
 */
export interface SealPosition {
	readonly globalSeq: number;
	readonly transactionId?: string | undefined;
}

/**
 * Compares two seal positions in log order: `transactionId` numerically (as
 * `BigInt`) when present on either side, then `globalSeq`.
 */
export function compareSealPositions(a: SealPosition, b: SealPosition): number {
	if (a.transactionId !== undefined || b.transactionId !== undefined) {
		const txA = BigInt(a.transactionId ?? "0");
		const txB = BigInt(b.transactionId ?? "0");

		if (txA !== txB) return txA < txB ? -1 : 1;
	}

	return a.globalSeq - b.globalSeq;
}

/**
 * A position in the access log. SQLite carries only `seq`; Postgres carries
 * `transactionId` as a decimal string alongside it so concurrent writers never
 * produce out-of-order late arrivals.
 */
export interface AccessPosition {
	readonly seq: number;
	readonly transactionId?: string | undefined;
}

/**
 * Compares two access positions in log order: `transactionId` numerically (as
 * `BigInt`) when present on either side, then `seq`.
 */
export function compareAccessPositions(
	a: AccessPosition,
	b: AccessPosition,
): number {
	if (a.transactionId !== undefined || b.transactionId !== undefined) {
		const txA = BigInt(a.transactionId ?? "0");
		const txB = BigInt(b.transactionId ?? "0");

		if (txA !== txB) return txA < txB ? -1 : 1;
	}

	return a.seq - b.seq;
}

/** Cryptographic signature attached to a seal by a `SealSigner`. */
export interface SealSignature {
	readonly algorithm: string;
	readonly keyId?: string | undefined;
	/** Base64-encoded signature bytes. */
	readonly value: string;
}

/**
 * The canonical fields of a seal covered by its signature. Changing any field
 * here invalidates the signature.
 */
export interface SealSignatureInput {
	readonly sealSeq: number;
	readonly previousHash: string;
	readonly sealHash: string;
	readonly eventCount: number;
	readonly position: SealPosition;
	/** ISO-8601 UTC timestamp (`Date.toISOString()`). */
	readonly sealedAt: string;
}

/** One sealed checkpoint over a contiguous slice of the log. */
export interface Seal {
	readonly sealSeq: number;
	readonly previousHash: string;
	readonly sealHash: string;
	readonly eventCount: number;
	readonly position: SealPosition;
	readonly sealedAt: Date;
	readonly signature?: SealSignature | undefined;
}

/** Plain JSON form of a `Seal`, suitable for external write-once storage. */
export interface SerializedSeal {
	readonly sealSeq: number;
	readonly previousHash: string;
	readonly sealHash: string;
	readonly eventCount: number;
	readonly position: SealPosition;
	readonly sealedAt: string;
	readonly signature?: SealSignature | undefined;
}

export const sealSignatureInputOf = (seal: Seal): SealSignatureInput => ({
	sealSeq: seal.sealSeq,
	previousHash: seal.previousHash,
	sealHash: seal.sealHash,
	eventCount: seal.eventCount,
	position: seal.position,
	sealedAt: seal.sealedAt.toISOString(),
});

export const serializeSeal = (seal: Seal): SerializedSeal => ({
	sealSeq: seal.sealSeq,
	previousHash: seal.previousHash,
	sealHash: seal.sealHash,
	eventCount: seal.eventCount,
	position:
		seal.position.transactionId === undefined
			? { globalSeq: seal.position.globalSeq }
			: {
					globalSeq: seal.position.globalSeq,
					transactionId: seal.position.transactionId,
				},
	sealedAt: seal.sealedAt.toISOString(),
	...(seal.signature === undefined ? {} : { signature: seal.signature }),
});

export const deserializeSeal = (serialized: SerializedSeal): Seal => ({
	sealSeq: serialized.sealSeq,
	previousHash: serialized.previousHash,
	sealHash: serialized.sealHash,
	eventCount: serialized.eventCount,
	position:
		serialized.position.transactionId === undefined
			? { globalSeq: serialized.position.globalSeq }
			: {
					globalSeq: serialized.position.globalSeq,
					transactionId: serialized.position.transactionId,
				},
	sealedAt: new Date(serialized.sealedAt),
	...(serialized.signature === undefined
		? {}
		: { signature: serialized.signature }),
});

/**
 * A recorded, intentional rewrite of an event's payload (such as redaction or
 * adopting encryption). Holds hashes only, never the payload itself.
 */
export interface RecordedRewrite {
	readonly eventId: string;
	readonly rewrittenAt: Date;
	readonly reason: string;
	readonly actor: string;
	readonly payloadHashBefore: string;
	readonly payloadHashAfter: string;
}

/**
 * Checks that a chronologically ordered list of recorded rewrites connects
 * `originalPayloadHash` to `currentPayloadHash` with no gap.
 */
export function verifyRewriteChain(
	originalPayloadHash: string,
	currentPayloadHash: string,
	rewrites: ReadonlyArray<RecordedRewrite>,
): boolean {
	if (rewrites.length === 0) return false;

	let expected = originalPayloadHash;

	for (const rewrite of rewrites) {
		if (rewrite.payloadHashBefore !== expected) return false;

		expected = rewrite.payloadHashAfter;
	}

	return expected === currentPayloadHash;
}

/** An aggregate whose events were removed by a recorded tombstone. */
export interface TombstonedAggregate {
	readonly aggregateType: string;
	readonly aggregateId: string;
	readonly tombstonedAt: Date;
	readonly sealed: boolean;
}

/** An event whose payload changed through one or more recorded rewrites. */
export interface RewrittenEvent {
	readonly eventId: string;
	readonly position: SealPosition;
	readonly rewrites: ReadonlyArray<RecordedRewrite>;
	readonly sealed: boolean;
}

export type LogBreakKind =
	| "altered"
	| "missing"
	| "out_of_order"
	| "invalid_signature"
	| "broken_chain";

export interface VerifyLogSound {
	readonly status: "sound";
	readonly sealedTo: SealPosition | undefined;
	readonly lastSealSeq: number | undefined;
	readonly sealCount: number;
	readonly verifiedEvents: number;
	readonly unsealed: number;
	readonly verifiedAccesses: number;
	readonly unsealedAccesses: number;
	readonly accessSealedTo: number | undefined;
	readonly tombstoned: ReadonlyArray<TombstonedAggregate>;
	readonly rewritten: ReadonlyArray<RewrittenEvent>;
}

export interface VerifyLogBroken {
	readonly status: "broken";
	readonly kind: LogBreakKind;
	readonly at: SealPosition;
	readonly eventId?: string | undefined;
	readonly accessId?: string | undefined;
	readonly accessSeq?: number | undefined;
	readonly sealSeq?: number | undefined;
	readonly detail: string;
	readonly verifiedTo: SealPosition | undefined;
	readonly tombstoned: ReadonlyArray<TombstonedAggregate>;
	readonly rewritten: ReadonlyArray<RewrittenEvent>;
}

export type VerifyLogReport = VerifyLogSound | VerifyLogBroken;

export interface VerifyLogOptions {
	readonly from?: SealPosition | undefined;
	readonly to?: SealPosition | undefined;
	/**
	 * Resume verification strictly after this `sealSeq` (typically `lastSealSeq`
	 * from a prior sound report). Unlike `from`, this distinguishes consecutive
	 * seals that share the same event position (such as access-only seals).
	 */
	readonly afterSealSeq?: number | undefined;
	readonly verifier?: SealVerifier | undefined;
	/**
	 * Externally stored seals (for example from write-once object storage) to
	 * cross-check against the database's seals table. A missing or mismatched
	 * seal is reported as `broken_chain`.
	 */
	readonly externalSeals?: ReadonlyArray<Seal> | undefined;
}

/** One item committed inside a seal's hash. */
export interface SealedEventEntry {
	readonly kind: "event";
	readonly position: SealPosition;
	readonly eventId: string;
	readonly eventHash: string;
}

export interface SealedAccessEntry {
	readonly kind: "access";
	readonly seq: number;
	readonly transactionId?: string | undefined;
	readonly accessId: string;
	readonly accessHash: string;
}

export interface SealedTombstoneEntry {
	readonly kind: "tombstone";
	readonly aggregateType: string;
	readonly aggregateId: string;
	readonly tombstonedAt: string;
}

export interface SealedRewriteEntry {
	readonly kind: "rewrite";
	readonly eventId: string;
	readonly rewrittenAt: string;
	readonly payloadHashBefore: string;
	readonly payloadHashAfter: string;
	readonly reason: string;
	readonly actor: string;
}

export type SealEntry =
	| SealedEventEntry
	| SealedAccessEntry
	| SealedTombstoneEntry
	| SealedRewriteEntry;

/** Stored access record fields hashed by the sealer. */
export interface AccessRecordHashInput {
	readonly id: string;
	readonly subject: string;
	readonly actor: string | null;
	readonly purpose: string | null;
	readonly emergency: boolean;
	readonly what: Schema.Json;
	/** ISO-8601 UTC timestamp (`Date.toISOString()`). */
	readonly at: string;
	readonly instance: string;
	readonly kind: string;
}

/** Stored event fields hashed by the sealer (`StoredEvent` fits directly). */
export interface EventHashInput {
	readonly eventId: string;
	readonly aggregateType: string;
	readonly aggregateId: string;
	readonly version: number;
	readonly eventType: string;
	readonly schemaVersion: number;
	readonly payload: Schema.Json;
	readonly metadata: Schema.Json;
	readonly occurredAt: Date;
}

/** Two-level SHA-256 digest of a stored event. */
export interface EventDigest {
	readonly envelopeHash: string;
	readonly payloadHash: string;
	readonly eventHash: string;
}
