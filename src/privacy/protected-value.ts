import type { PayloadContext } from "@lemol/framework/core";
import type { Schema } from "effect";

/**
 * Every protected value starts with this: the format version and the
 * algorithm. A string that starts with it is read as one, wherever it is.
 */
export const protectedValuePrefix = "pd1.A256GCM.";

const FORMAT = "pd1";
const ALGORITHM = "A256GCM";

/**
 * A protected field as stored:
 * `pd1.A256GCM.<key id>.<key version>.<label>.<erased>.<nonce>.<ciphertext>`,
 * the last four in base64url. It carries all reading needs, so reading needs
 * no schema.
 */
export interface ProtectedValue {
	readonly keyId: string;
	readonly version: number;
	readonly label: string;
	/** The JSON the field reads as once its key is gone. */
	readonly erased: Schema.Json;
	readonly nonce: Uint8Array;
	/** The ciphertext with its 128-bit tag. */
	readonly ciphertext: Uint8Array;
	/** The label and erased segments as stored, bound as associated data. */
	readonly labelSegment: string;
	readonly erasedSegment: string;
}

const KEY_ID = /^[A-Za-z0-9_-]+$/;
const VERSION = /^(0|[1-9][0-9]*)$/;
const BASE64URL = /^[A-Za-z0-9_-]*$/;

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });

export const toBase64Url = (bytes: Uint8Array): string => {
	let binary = "";

	for (const byte of bytes) binary += String.fromCharCode(byte);

	return btoa(binary)
		.replaceAll("+", "-")
		.replaceAll("/", "_")
		.replace(/=+$/, "");
};

export const fromBase64Url = (text: string): Uint8Array => {
	const padded = text.replaceAll("-", "+").replaceAll("_", "/");
	const binary = atob(padded + "=".repeat((4 - (padded.length % 4)) % 4));
	const bytes = new Uint8Array(binary.length);

	for (let index = 0; index < binary.length; index++) {
		bytes[index] = binary.charCodeAt(index);
	}

	return bytes;
};

export const textSegment = (text: string): string =>
	toBase64Url(encoder.encode(text));

/** Whether a key id can be written into a protected value as it is. */
export const isWritableKeyId = (keyId: string): boolean => KEY_ID.test(keyId);

export const formatProtectedValue = (value: {
	readonly keyId: string;
	readonly version: number;
	readonly labelSegment: string;
	readonly erasedSegment: string;
	readonly nonce: Uint8Array;
	readonly ciphertext: Uint8Array;
}): string =>
	[
		FORMAT,
		ALGORITHM,
		value.keyId,
		String(value.version),
		value.labelSegment,
		value.erasedSegment,
		toBase64Url(value.nonce),
		toBase64Url(value.ciphertext),
	].join(".");

/** The string as a protected value, or a reason it is not a well-formed one. */
export const parseProtectedValue = (text: string): ProtectedValue | string => {
	const segments = text.split(".");

	if (segments.length !== 8) return "it does not have eight segments";

	const [
		format,
		algorithm,
		keyId,
		version,
		labelSegment,
		erasedSegment,
		nonce,
		ciphertext,
	] = segments as [
		string,
		string,
		string,
		string,
		string,
		string,
		string,
		string,
	];

	if (format !== FORMAT || algorithm !== ALGORITHM) {
		return "its format or algorithm is unknown";
	}

	if (!KEY_ID.test(keyId) || !VERSION.test(version)) {
		return "its key id or version is malformed";
	}

	if (
		![labelSegment, erasedSegment, nonce, ciphertext].every((segment) =>
			BASE64URL.test(segment),
		)
	) {
		return "a segment is not base64url";
	}

	try {
		return {
			keyId,
			version: Number(version),
			label: decoder.decode(fromBase64Url(labelSegment)),
			erased: JSON.parse(
				decoder.decode(fromBase64Url(erasedSegment)),
			) as Schema.Json,
			nonce: fromBase64Url(nonce),
			ciphertext: fromBase64Url(ciphertext),
			labelSegment,
			erasedSegment,
		};
	} catch {
		return "its label or erased value does not decode";
	}
};

/**
 * The associated data: the header, where the value sits in the stored
 * payload, and what the payload belongs to. The stream's id refuses a copy
 * into another stream, the event's id a copy into another event, the label
 * and the place a copy into another field. A value is opened where it was
 * written, before the upcasters run, so an upcaster still moves a field.
 */
export const associatedDataOf = (
	value: {
		readonly keyId: string;
		readonly version: number;
		readonly labelSegment: string;
		readonly erasedSegment: string;
	},
	at: ReadonlyArray<string | number>,
	context: PayloadContext,
): Uint8Array =>
	encoder.encode(
		JSON.stringify([
			FORMAT,
			ALGORITHM,
			value.keyId,
			value.version,
			value.labelSegment,
			value.erasedSegment,
			at,
			...(context.kind === "event"
				? ["event", context.aggregateType, context.aggregateId, context.eventId]
				: [
						"snapshot",
						context.aggregateType,
						context.aggregateId,
						context.version,
					]),
		]),
	);

export const jsonBytes = (json: Schema.Json): Uint8Array =>
	encoder.encode(JSON.stringify(json));

export const bytesJson = (bytes: Uint8Array): Schema.Json =>
	JSON.parse(decoder.decode(bytes)) as Schema.Json;
