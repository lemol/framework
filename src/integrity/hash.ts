import type { Schema } from "effect";
import { hexOfBytes, primitives, utf8Bytes } from "#crypto";
import { canonicalizeJson } from "./jcs";
import type {
	AccessRecordHashInput,
	EventDigest,
	EventHashInput,
	SealEntry,
	SealPosition,
	SealSignatureInput,
} from "./types";

/** Previous hash of the first seal in a chain (`sealSeq === 1`). */
export const GENESIS_SEAL_HASH = "0".repeat(64);

const ENVELOPE_DOMAIN = "lemol:event-envelope:v1:";
const EVENT_DOMAIN = "lemol:event:v1:";
const ACCESS_DOMAIN = "lemol:access:v1:";
const SEAL_DOMAIN = "lemol:seal:v1:";
const SEAL_SIG_DOMAIN = "lemol:seal-sig:v1:";

/** Lowercase 64-character hex SHA-256 digest. */
export const sha256Hex = (input: string | Uint8Array): string =>
	hexOfBytes(
		primitives.sha256(typeof input === "string" ? utf8Bytes(input) : input),
	);

/** SHA-256 over the RFC 8785 canonical JSON of a stored payload. */
export const hashPayload = (payload: Schema.Json): string =>
	sha256Hex(canonicalizeJson(payload));

/**
 * SHA-256 over every stored event field except `payload` (and excluding
 * `archived`, so archiving an aggregate changes no hash).
 */
export const hashEventEnvelope = (
	event: Omit<EventHashInput, "payload">,
): string => {
	const canonical = canonicalizeJson({
		aggregateId: event.aggregateId,
		aggregateType: event.aggregateType,
		eventId: event.eventId,
		eventType: event.eventType,
		metadata: event.metadata,
		occurredAt: event.occurredAt.toISOString(),
		schemaVersion: event.schemaVersion,
		version: event.version,
	});

	return sha256Hex(`${ENVELOPE_DOMAIN}${canonical}`);
};

/** Combines `envelopeHash` and `payloadHash` into the event's single digest. */
export const combineEventHash = (
	envelopeHash: string,
	payloadHash: string,
): string => sha256Hex(`${EVENT_DOMAIN}${envelopeHash}:${payloadHash}`);

/**
 * Computes the two-level SHA-256 digest of a stored event. `payload` is hashed
 * as stored (after any encryption/protection), so destroying a subject's key
 * changes no hash, and a recorded payload rewrite can be verified against
 * `payloadHash` while `envelopeHash` still pins every other field.
 */
export const hashStoredEvent = (event: EventHashInput): EventDigest => {
	const envelopeHash = hashEventEnvelope(event);
	const payloadHash = hashPayload(event.payload);
	const eventHash = combineEventHash(envelopeHash, payloadHash);

	return { envelopeHash, payloadHash, eventHash };
};

/**
 * SHA-256 over the RFC 8785 canonical JSON of a stored access record. Every
 * column except `seq` (which is pinned by `SealedAccessEntry`) is covered.
 */
export const hashAccessRecord = (record: AccessRecordHashInput): string => {
	const canonical = canonicalizeJson({
		actor: record.actor,
		at: record.at,
		emergency: record.emergency,
		id: record.id,
		instance: record.instance,
		kind: record.kind,
		purpose: record.purpose,
		subject: record.subject,
		what: record.what,
	});

	return sha256Hex(`${ACCESS_DOMAIN}${canonical}`);
};

const normalizePosition = (position: SealPosition): Schema.Json =>
	position.transactionId === undefined
		? { globalSeq: position.globalSeq }
		: {
				globalSeq: position.globalSeq,
				transactionId: position.transactionId,
			};

const normalizeEntry = (entry: SealEntry): Schema.Json => {
	switch (entry.kind) {
		case "event":
			return {
				eventHash: entry.eventHash,
				eventId: entry.eventId,
				kind: "event",
				position: normalizePosition(entry.position),
			};
		case "access":
			return {
				accessHash: entry.accessHash,
				accessId: entry.accessId,
				kind: "access",
				seq: entry.seq,
			};
		case "tombstone":
			return {
				aggregateId: entry.aggregateId,
				aggregateType: entry.aggregateType,
				kind: "tombstone",
				tombstonedAt: entry.tombstonedAt,
			};
		case "rewrite":
			return {
				actor: entry.actor,
				eventId: entry.eventId,
				kind: "rewrite",
				payloadHashAfter: entry.payloadHashAfter,
				payloadHashBefore: entry.payloadHashBefore,
				reason: entry.reason,
				rewrittenAt: entry.rewrittenAt,
			};
	}
};

export interface SealHashInput {
	readonly sealSeq: number;
	readonly previousHash: string;
	readonly entries: ReadonlyArray<SealEntry>;
}

/**
 * Computes the chained SHA-256 hash of a seal from its sequence number, the
 * previous seal's hash, and the ordered entries (events, tombstones, rewrites)
 * covered by this seal.
 */
export const computeSealHash = (input: SealHashInput): string => {
	const canonical = canonicalizeJson({
		entries: input.entries.map(normalizeEntry),
		previousHash: input.previousHash,
		sealSeq: input.sealSeq,
	});

	return sha256Hex(`${SEAL_DOMAIN}${canonical}`);
};

/**
 * Canonical UTF-8 bytes signed and verified by a `SealSigner` / `SealVerifier`.
 */
export const sealSigningPayload = (seal: SealSignatureInput): Uint8Array => {
	const canonical = canonicalizeJson({
		eventCount: seal.eventCount,
		position: normalizePosition(seal.position),
		previousHash: seal.previousHash,
		sealHash: seal.sealHash,
		sealSeq: seal.sealSeq,
		sealedAt: seal.sealedAt,
	});

	return new TextEncoder().encode(`${SEAL_SIG_DOMAIN}${canonical}`);
};
