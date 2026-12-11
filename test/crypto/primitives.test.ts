import { describe, expect, it } from "bun:test";
import { generateKeyPairSync } from "node:crypto";
import {
	base64OfBytes,
	base64UrlOfBytes,
	bytesOfBase64,
	bytesOfHex,
	concatBytes,
	hexOfBytes,
	randomBytes,
	randomUuid,
	utf8Bytes,
} from "../../src/crypto/bytes";
import { primitives as noble } from "../../src/crypto/noble";
import { primitives as node } from "../../src/crypto/node";
import type { Primitives } from "../../src/crypto/types";

const both: ReadonlyArray<readonly [string, Primitives]> = [
	[node.name, node],
	[noble.name, noble],
];

/** Each implementation writing for the other, and for itself. */
const pairs = both.flatMap(([writes, writer]) =>
	both.map(([reads, reader]) => [writes, reads, writer, reader] as const),
);

const caught = (run: () => unknown): unknown => {
	try {
		run();
	} catch (error) {
		return error;
	}

	return undefined;
};

/** An Ed25519 private key in PKCS8, as RFC 8410 lays it out. */
const pkcs8Of = (seed: Uint8Array): string =>
	`-----BEGIN PRIVATE KEY-----\n${base64OfBytes(
		concatBytes([bytesOfHex("302e020100300506032b657004220420"), seed]),
	)}\n-----END PRIVATE KEY-----\n`;

describe.each(both)("the cryptography over %s", (_name, primitives) => {
	it("hashes with SHA-256", () => {
		expect(hexOfBytes(primitives.sha256(utf8Bytes("abc")))).toBe(
			"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
		);
		expect(hexOfBytes(primitives.sha256(new Uint8Array()))).toBe(
			"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		);
	});

	it("authenticates with HMAC-SHA-256, as RFC 4231 has it", () => {
		expect(
			hexOfBytes(
				primitives.hmacSha256(
					bytesOfHex("0b".repeat(20)),
					utf8Bytes("Hi There"),
				),
			),
		).toBe("b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7");
		// A key longer than a block is hashed first.
		expect(
			hexOfBytes(
				primitives.hmacSha256(
					bytesOfHex("aa".repeat(131)),
					utf8Bytes("Test Using Larger Than Block-Size Key - Hash Key First"),
				),
			),
		).toBe("60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54");
	});

	it("signs with Ed25519, as RFC 8032 has it", () => {
		const signer = primitives.ed25519Signer(
			pkcs8Of(
				bytesOfHex(
					"9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60",
				),
			),
		);

		const signature = signer.sign(new Uint8Array());

		expect(hexOfBytes(signature)).toBe(
			"e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b",
		);
		expect(signer.verify(new Uint8Array(), signature)).toBe(true);
		expect(signer.verify(utf8Bytes("other"), signature)).toBe(false);
	});

	it("refuses what is not an Ed25519 key, and answers false to what is not a signature", () => {
		const { privateKey, publicKey } = primitives.ed25519KeyPair();
		const verifier = primitives.ed25519Verifier(publicKey);

		expect(caught(() => primitives.ed25519Signer("not a key"))).toBeDefined();
		expect(caught(() => primitives.ed25519Signer(publicKey))).toBeDefined();
		expect(caught(() => primitives.ed25519Verifier("not a key"))).toBeDefined();
		expect(verifier.verify(utf8Bytes("message"), new Uint8Array(64))).toBe(
			false,
		);
		expect(verifier.verify(utf8Bytes("message"), new Uint8Array(3))).toBe(
			false,
		);
		// A private key answers for its public half.
		expect(
			primitives
				.ed25519Verifier(privateKey)
				.verify(
					utf8Bytes("message"),
					primitives.ed25519Signer(privateKey).sign(utf8Bytes("message")),
				),
		).toBe(true);
	});

	it("refuses a key that is not 32 bytes, and sealed bytes shorter than a tag", () => {
		const nonce = randomBytes(12);
		const none = new Uint8Array();

		expect(
			caught(() =>
				primitives.aes256GcmSeal(randomBytes(16), nonce, none, none),
			),
		).toBeDefined();
		expect(
			caught(() =>
				primitives.aes256GcmOpen(
					randomBytes(32),
					nonce,
					new Uint8Array(15),
					none,
				),
			),
		).toBeDefined();
	});

	it("compares in full, and never equates different lengths", () => {
		expect(primitives.equal(utf8Bytes("same"), utf8Bytes("same"))).toBe(true);
		expect(primitives.equal(utf8Bytes("same"), utf8Bytes("sane"))).toBe(false);
		expect(primitives.equal(utf8Bytes("same"), utf8Bytes("sam"))).toBe(false);
		expect(primitives.equal(new Uint8Array(), new Uint8Array())).toBe(true);
	});
});

describe.each(pairs)(
	"what %s writes, read by %s",
	(_writes, _reads, writer, reader) => {
		it("hashes and authenticates alike", () => {
			for (const length of [0, 1, 55, 56, 64, 65, 1000]) {
				const data = randomBytes(length);
				const key = randomBytes(length + 1);

				expect(hexOfBytes(reader.sha256(data))).toBe(
					hexOfBytes(writer.sha256(data)),
				);
				expect(hexOfBytes(reader.hmacSha256(key, data))).toBe(
					hexOfBytes(writer.hmacSha256(key, data)),
				);
			}
		});

		it("opens what was sealed, and nothing that was altered", () => {
			const key = randomBytes(32);
			const nonce = randomBytes(12);
			const data = utf8Bytes("row-1:v1");

			for (const length of [0, 1, 16, 17, 1000]) {
				const plaintext = randomBytes(length);
				const sealed = writer.aes256GcmSeal(key, nonce, plaintext, data);
				const altered = new Uint8Array(sealed);

				altered[altered.length - 1] = altered[altered.length - 1]! ^ 1;

				expect(sealed).toHaveLength(length + 16);
				expect(hexOfBytes(reader.aes256GcmOpen(key, nonce, sealed, data))).toBe(
					hexOfBytes(plaintext),
				);
				expect(
					caught(() => reader.aes256GcmOpen(key, nonce, altered, data)),
				).toBeDefined();
				expect(
					caught(() =>
						reader.aes256GcmOpen(key, nonce, sealed, utf8Bytes("row-2:v1")),
					),
				).toBeDefined();
				expect(
					caught(() =>
						reader.aes256GcmOpen(randomBytes(32), nonce, sealed, data),
					),
				).toBeDefined();
			}
		});

		it("seals to the same bytes under the same nonce", () => {
			const key = randomBytes(32);
			const nonce = randomBytes(12);
			const plaintext = utf8Bytes("Ada Lovelace");
			const data = utf8Bytes("customer:cus-1");

			expect(
				hexOfBytes(reader.aes256GcmSeal(key, nonce, plaintext, data)),
			).toBe(hexOfBytes(writer.aes256GcmSeal(key, nonce, plaintext, data)));
		});

		it("checks the signatures of a key pair the other made", () => {
			const { privateKey, publicKey } = writer.ed25519KeyPair();
			const message = utf8Bytes("lemol:seal-sig:v1:{}");
			const signature = writer.ed25519Signer(privateKey).sign(message);
			const altered = new Uint8Array(signature);

			altered[0] = altered[0]! ^ 1;

			expect(privateKey).toMatch(
				/^-----BEGIN PRIVATE KEY-----\n[A-Za-z0-9+/]{64}\n-----END PRIVATE KEY-----\n$/,
			);
			expect(publicKey).toMatch(
				/^-----BEGIN PUBLIC KEY-----\n[A-Za-z0-9+/]{59}=\n-----END PUBLIC KEY-----\n$/,
			);
			expect(signature).toHaveLength(64);
			// Ed25519 is deterministic: the same key signs to the same bytes.
			expect(hexOfBytes(reader.ed25519Signer(privateKey).sign(message))).toBe(
				hexOfBytes(signature),
			);
			expect(reader.ed25519Verifier(publicKey).verify(message, signature)).toBe(
				true,
			);
			expect(
				reader.ed25519Verifier(utf8Bytes(publicKey)).verify(message, signature),
			).toBe(true);
			expect(reader.ed25519Signer(privateKey).verify(message, signature)).toBe(
				true,
			);
			expect(reader.ed25519Verifier(publicKey).verify(message, altered)).toBe(
				false,
			);
			expect(
				reader
					.ed25519Verifier(reader.ed25519KeyPair().publicKey)
					.verify(message, signature),
			).toBe(false);
		});
	},
);

describe("the cryptography in JavaScript alone", () => {
	it("reads a PKCS8 key that carries its public half", () => {
		const { privateKey, publicKey } = node.ed25519KeyPair();
		const seed = bytesOfBase64(privateKey.split("\n")[1] ?? "").subarray(16);

		const raw = bytesOfBase64(publicKey.split("\n")[1] ?? "").subarray(12);

		const second = `-----BEGIN PRIVATE KEY-----\n${base64OfBytes(
			concatBytes([
				bytesOfHex("3051020101300506032b657004220420"),
				seed,
				bytesOfHex("812100"),
				raw,
			]),
		)}\n-----END PRIVATE KEY-----\n`;

		const message = utf8Bytes("message");

		expect(
			node
				.ed25519Verifier(publicKey)
				.verify(message, noble.ed25519Signer(second).sign(message)),
		).toBe(true);
	});

	it("is refused a key of another kind, as node:crypto is made to refuse it", () => {
		const { privateKey, publicKey } = generateKeyPairSync("ec", {
			namedCurve: "prime256v1",
			privateKeyEncoding: { type: "pkcs8", format: "pem" },
			publicKeyEncoding: { type: "spki", format: "pem" },
		});

		for (const [, primitives] of both) {
			expect(caught(() => primitives.ed25519Signer(privateKey))).toBeDefined();
			expect(caught(() => primitives.ed25519Verifier(publicKey))).toBeDefined();
		}
	});
});

describe("bytes, without Buffer", () => {
	const samples = [0, 1, 2, 3, 4, 31, 32, 33, 255, 256, 70_000].map((length) =>
		randomBytes(Math.min(length, 65_536)),
	);

	it("writes hex and base64 as Buffer does", () => {
		for (const bytes of [...samples, Uint8Array.from([0xfb, 0xff, 0xfe])]) {
			const buffer = Buffer.from(bytes);

			expect(hexOfBytes(bytes)).toBe(buffer.toString("hex"));
			expect(base64OfBytes(bytes)).toBe(buffer.toString("base64"));
			expect(base64UrlOfBytes(bytes)).toBe(buffer.toString("base64url"));
		}
	});

	it("reads hex and base64 as Buffer does, sloppy text included", () => {
		for (const bytes of samples) {
			const buffer = Buffer.from(bytes);

			expect(hexOfBytes(bytesOfHex(buffer.toString("hex")))).toBe(
				buffer.toString("hex"),
			);
			expect(hexOfBytes(bytesOfHex(buffer.toString("hex").toUpperCase()))).toBe(
				buffer.toString("hex"),
			);
			expect(hexOfBytes(bytesOfBase64(buffer.toString("base64")))).toBe(
				buffer.toString("hex"),
			);
			expect(hexOfBytes(bytesOfBase64(buffer.toString("base64url")))).toBe(
				buffer.toString("hex"),
			);
		}

		for (const text of [
			"",
			"QQ",
			"QQ==",
			"QUI=",
			"QUJD",
			"QUJDRA",
			"QUJD\nREVG\n",
			" QUJD REVG ",
			"QUJDR",
			"-_-_",
			"+/+/",
		]) {
			expect(hexOfBytes(bytesOfBase64(text))).toBe(
				Buffer.from(text, "base64").toString("hex"),
			);
		}

		for (const text of ["", "0", "0g", "00ff", "00fz11", "ABCDEF", "abc"]) {
			expect(hexOfBytes(bytesOfHex(text))).toBe(
				Buffer.from(text, "hex").toString("hex"),
			);
		}
	});

	it("joins, encodes and draws at random", () => {
		expect(
			hexOfBytes(
				concatBytes([utf8Bytes("a"), new Uint8Array(), utf8Bytes("é")]),
			),
		).toBe("61c3a9");
		expect(randomBytes(32)).toHaveLength(32);
		expect(hexOfBytes(randomBytes(32))).not.toBe(hexOfBytes(randomBytes(32)));
		expect(randomUuid()).toMatch(
			/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/,
		);
	});

	it("makes a UUID of its own where the platform offers none", () => {
		const offered = crypto.randomUUID;

		try {
			Object.defineProperty(crypto, "randomUUID", {
				value: undefined,
				configurable: true,
				writable: true,
			});

			const made = new Set(Array.from({ length: 50 }, () => randomUuid()));

			expect(made.size).toBe(50);

			for (const uuid of made) {
				expect(uuid).toMatch(
					/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/,
				);
			}
		} finally {
			Object.defineProperty(crypto, "randomUUID", {
				value: offered,
				configurable: true,
				writable: true,
			});
		}
	});
});
