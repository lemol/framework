/**
 * Bytes to text and back, and random ones, with what every runtime has:
 * `TextEncoder`, `btoa`, `atob` and `crypto.getRandomValues`. Node's `Buffer`
 * does all of this and a browser does not have it.
 */

const encoder = new TextEncoder();

export const utf8Bytes = (text: string): Uint8Array => encoder.encode(text);

export const concatBytes = (parts: ReadonlyArray<Uint8Array>): Uint8Array => {
	const out = new Uint8Array(
		parts.reduce((total, part) => total + part.byteLength, 0),
	);

	let offset = 0;

	for (const part of parts) {
		out.set(part, offset);
		offset += part.byteLength;
	}

	return out;
};

const HEX = Array.from({ length: 256 }, (_, byte) =>
	byte.toString(16).padStart(2, "0"),
);

/** Lowercase, two characters a byte. */
export const hexOfBytes = (bytes: Uint8Array): string => {
	let hex = "";

	for (const byte of bytes) {
		hex += HEX[byte];
	}

	return hex;
};

const nibbleOf = (code: number): number => {
	if (code >= 48 && code <= 57) return code - 48;

	if (code >= 97 && code <= 102) return code - 87;

	if (code >= 65 && code <= 70) return code - 55;

	return -1;
};

/**
 * Reads pairs of hex digits and stops at the first that is not one, as
 * `Buffer.from(text, "hex")` does.
 */
export const bytesOfHex = (hex: string): Uint8Array => {
	const out = new Uint8Array(hex.length >> 1);

	let length = 0;

	while (length < out.length) {
		const high = nibbleOf(hex.charCodeAt(length * 2));
		const low = nibbleOf(hex.charCodeAt(length * 2 + 1));

		if (high < 0 || low < 0) break;

		out[length] = (high << 4) | low;
		length += 1;
	}

	return out.subarray(0, length);
};

/** Chunked: `String.fromCharCode` takes only so many arguments. */
const binaryOf = (bytes: Uint8Array): string => {
	let binary = "";

	for (let offset = 0; offset < bytes.length; offset += 0x8000) {
		binary += String.fromCharCode(...bytes.subarray(offset, offset + 0x8000));
	}

	return binary;
};

export const base64OfBytes = (bytes: Uint8Array): string =>
	btoa(binaryOf(bytes));

/** The URL alphabet, without padding. */
export const base64UrlOfBytes = (bytes: Uint8Array): string =>
	base64OfBytes(bytes)
		.replaceAll("+", "-")
		.replaceAll("/", "_")
		.replace(/=+$/, "");

/**
 * Reads either alphabet, padded or not, and passes over what belongs to
 * neither, as `Buffer.from(text, "base64")` does: a key pasted with a line
 * break in it is still the key, and one that is not base64 at all comes out
 * the wrong length for whoever asked.
 */
export const bytesOfBase64 = (text: string): Uint8Array => {
	const clean = text
		.replaceAll("-", "+")
		.replaceAll("_", "/")
		.replace(/[^A-Za-z0-9+/]/g, "");

	// A lone trailing character carries less than a byte.
	const whole = clean.length % 4 === 1 ? clean.slice(0, -1) : clean;
	const binary = atob(whole + "=".repeat((4 - (whole.length % 4)) % 4));
	const out = new Uint8Array(binary.length);

	for (let index = 0; index < binary.length; index += 1) {
		out[index] = binary.charCodeAt(index);
	}

	return out;
};

export const randomBytes = (length: number): Uint8Array =>
	crypto.getRandomValues(new Uint8Array(length));

/**
 * A version 4 UUID. `crypto.randomUUID` exists only where a page is served
 * securely, so one served over plain HTTP makes its own from random bytes.
 */
export const randomUuid = (): string => {
	if (typeof crypto.randomUUID === "function") return crypto.randomUUID();

	const bytes = randomBytes(16);

	bytes[6] = (bytes[6]! & 0x0f) | 0x40;
	bytes[8] = (bytes[8]! & 0x3f) | 0x80;

	const hex = hexOfBytes(bytes);

	return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
};
