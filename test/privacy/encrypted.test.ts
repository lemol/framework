import { describe, expect, it } from "bun:test";
import * as nodeCrypto from "node:crypto";
import {
	type DecodedPayload,
	type EventPayloadContext,
	type PayloadTransform,
	PersonalDeclarationError,
	type SnapshotPayloadContext,
	type StoredEvent,
	isForgotten,
	on,
	personal,
	projectionSourceSync,
	readablePayload,
} from "@lemol/framework/core";
import {
	type EncryptedOptions,
	type FieldCipher,
	type SubjectKey,
	SubjectKeys,
	SyncSubjectKeys,
	defaultFieldCipher,
	encrypted,
	layerMemorySubjectKeyStore,
	layerSubjectKeys,
	nodeFieldCipher,
	protectedValuePrefix,
	webCryptoFieldCipher,
} from "@lemol/framework/privacy";
import { Effect, Layer, Result, Schema } from "effect";
import { primitives } from "#crypto";
import {
	CustomerEventCodec,
	CustomerEventV2Codec,
	CustomerState,
	customerSource,
	customerUpcastersV2,
	registered,
} from "../support/customer";
import { wrapLayer } from "../support/subject-keys-suite";

const keysLayer = () =>
	layerSubjectKeys({ cacheFor: "1 hour" }).pipe(
		Layer.provideMerge(Layer.merge(wrapLayer, layerMemorySubjectKeyStore())),
	);

const run = <A, E>(effect: Effect.Effect<A, E, SubjectKeys>): Promise<A> =>
	Effect.runPromise(Effect.provide(effect, keysLayer()));

const target = {
	...customerSource,
	snapshots: CustomerState,
};

const bound = (options?: EncryptedOptions) => encrypted(options).bind(target);

const syncBound = () => encrypted().bind(target);

const transformOf = (options?: EncryptedOptions) => bound(options).transform;

const eventContext = (
	aggregateId: string,
	eventId: string,
	eventType = "CustomerRegistered",
): EventPayloadContext => ({
	kind: "event",
	aggregateType: "Customer",
	aggregateId,
	eventType,
	schemaVersion: 1,
	eventId,
});

const snapshotContext = (
	aggregateId: string,
	version: number,
): SnapshotPayloadContext => ({
	kind: "snapshot",
	aggregateType: "Customer",
	aggregateId,
	schemaVersion: 1,
	version,
});

const encodeEvent = (event: Parameters<typeof registered>) =>
	Schema.encodeSync(CustomerEventCodec)(registered(...event));

const sealed = (
	transform: PayloadTransform,
	json: Schema.Json,
	context: EventPayloadContext | SnapshotPayloadContext,
) =>
	Effect.map(transform.encode(json, context), (out) => {
		if (isForgotten(out)) throw new Error("forgotten");

		return out as Record<string, Schema.Json>;
	});

const readable = (decoded: DecodedPayload) => {
	const out = readablePayload(decoded);

	if (out === undefined) throw new Error("forgotten");

	return out;
};

const failureOf = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
	Effect.map(Effect.result(effect), (result) =>
		Result.isFailure(result)
			? ((result.failure as { readonly _tag?: string })._tag ?? "failure")
			: "success",
	);

describe("encrypted()", () => {
	it("stores each declared field as a string that describes itself, and nothing else", async () => {
		const out = await run(
			Effect.gen(function* () {
				const transform = yield* transformOf();
				const json = encodeEvent(["cus-1", "Alice", "alice@example.com"]);

				return yield* sealed(transform, json, eventContext("cus-1", "e-1"));
			}),
		);

		expect(out._tag).toBe("CustomerRegistered");
		expect(out.id).toBe("cus-1");
		expect(JSON.stringify(out)).not.toContain("Alice");
		expect(JSON.stringify(out)).not.toContain("alice@example.com");
		expect(JSON.stringify(out)).not.toContain("2026-01-02");

		for (const field of ["name", "email", "since"]) {
			const value = out[field] as string;
			const segments = value.split(".");

			expect(value.startsWith(protectedValuePrefix)).toBe(true);
			expect(segments).toHaveLength(8);
			expect(segments.slice(0, 2)).toEqual(["pd1", "A256GCM"]);
			expect(segments[2]).toMatch(/^[A-Za-z0-9_-]+$/);
			expect(segments[3]).toBe("1");
			expect(Buffer.from(segments[6]!, "base64url")).toHaveLength(12);
		}

		// The label and the erased value are in the clear; the Date's erased
		// value is its JSON.
		const since = (out.since as string).split(".");

		expect(Buffer.from(since[4]!, "base64url").toString()).toBe("registeredAt");
		expect(JSON.parse(Buffer.from(since[5]!, "base64url").toString())).toBe(
			"1970-01-01T00:00:00.000Z",
		);
	});

	it("reads back what it wrote, with nothing erased", async () => {
		const out = await run(
			Effect.gen(function* () {
				const transform = yield* transformOf();
				const json = encodeEvent(["cus-1", "Alice", "alice@example.com"]);
				const context = eventContext("cus-1", "e-1");
				const stored = yield* sealed(transform, json, context);

				return {
					json,
					read: readable(yield* transform.decode(stored, context)),
				};
			}),
		);

		expect(out.read).toEqual({ payload: out.json, erased: [] });
	});

	it("reads a destroyed subject's fields as their erased values, and says which", async () => {
		const out = await run(
			Effect.gen(function* () {
				const keys = yield* SubjectKeys;
				const transform = yield* transformOf();
				const context = eventContext("cus-1", "e-1");
				const stored = yield* sealed(
					transform,
					encodeEvent(["cus-1", "Alice", "alice@example.com"]),
					context,
				);

				yield* keys.destroy("cus-1");

				return readable(yield* transform.decode(stored, context));
			}),
		);

		expect(out.payload).toEqual({
			_tag: "CustomerRegistered",
			id: "cus-1",
			name: "",
			email: "erased@invalid.example",
			since: "1970-01-01T00:00:00.000Z",
		});
		expect([...out.erased].toSorted()).toEqual([
			"email",
			"name",
			"registeredAt",
		]);
	});

	it("reads one subject's fields when another subject of the same event is forgotten", async () => {
		const out = await run(
			Effect.gen(function* () {
				const keys = yield* SubjectKeys;
				const transform = yield* transformOf();
				const context = eventContext("cus-1", "e-2", "CustomerReferred");
				const json: Schema.Json = {
					_tag: "CustomerReferred",
					id: "cus-1",
					referrerId: "cus-9",
					note: "met at the fair",
					referrerName: "Zed",
					comment: "plain",
				};

				const stored = yield* sealed(transform, json, context);

				yield* keys.destroy("cus-9");

				return {
					stored,
					read: readable(yield* transform.decode(stored, context)),
				};
			}),
		);

		expect(out.stored.comment).toBe("plain");
		expect(out.stored.referrerId).toBe("cus-9");
		expect(out.read).toEqual({
			payload: {
				_tag: "CustomerReferred",
				id: "cus-1",
				referrerId: "cus-9",
				note: "met at the fair",
				referrerName: "",
				comment: "plain",
			},
			erased: ["referrerName"],
		});
	});

	it("refuses an event that writes a forgotten subject's field", async () => {
		const out = await run(
			Effect.gen(function* () {
				const keys = yield* SubjectKeys;
				const transform = yield* transformOf();

				yield* keys.destroy("cus-1");

				return yield* transform.encode(
					encodeEvent(["cus-1", "Alice", "alice@example.com"]),
					eventContext("cus-1", "e-1"),
				);
			}),
		);

		expect(isForgotten(out)).toBe(true);
	});

	it("passes an event with no declared field through without a key", async () => {
		const out = await run(
			Effect.gen(function* () {
				const keys = yield* SubjectKeys;
				const transform = yield* transformOf();

				yield* keys.destroy("cus-1");

				const json: Schema.Json = { _tag: "CustomerDeactivated", id: "cus-1" };
				const context = eventContext("cus-1", "e-3", "CustomerDeactivated");

				return {
					stored: yield* transform.encode(json, context),
					read: yield* transform.decode(json, context),
				};
			}),
		);

		expect(out).toEqual({
			stored: { _tag: "CustomerDeactivated", id: "cus-1" },
			read: { _tag: "CustomerDeactivated", id: "cus-1" },
		});
	});

	it("fails, and does not erase, a value moved to another event, field or aggregate", async () => {
		const out = await run(
			Effect.gen(function* () {
				const transform = yield* transformOf();
				const context = eventContext("cus-1", "e-1");
				const stored = yield* sealed(
					transform,
					encodeEvent(["cus-1", "Alice", "alice@example.com"]),
					context,
				);

				const other = yield* sealed(
					transform,
					encodeEvent(["cus-2", "Bob", "bob@example.com"]),
					eventContext("cus-2", "e-9"),
				);

				return {
					event: yield* failureOf(
						transform.decode(stored, eventContext("cus-1", "e-2")),
					),
					aggregate: yield* failureOf(
						transform.decode(stored, eventContext("cus-2", "e-1")),
					),
					field: yield* failureOf(
						transform.decode({ ...stored, name: stored.email! }, context),
					),
					stream: yield* failureOf(
						transform.decode(
							{ ...stored, name: other.name! },
							eventContext("cus-1", "e-1"),
						),
					),
					tampered: yield* failureOf(
						transform.decode(
							{
								...stored,
								name: `${(stored.name as string).slice(0, -2)}AA`,
							},
							context,
						),
					),
					malformed: yield* failureOf(
						transform.decode(
							{ ...stored, name: `${protectedValuePrefix}nope` },
							context,
						),
					),
				};
			}),
		);

		expect(out).toEqual({
			event: "SerializationError",
			aggregate: "SerializationError",
			field: "SerializationError",
			stream: "SerializationError",
			tampered: "SerializationError",
			malformed: "SerializationError",
		});
	});

	it("refuses to write a string in an undeclared field that reads as a protected value", async () => {
		const out = await run(
			Effect.gen(function* () {
				const transform = yield* transformOf();

				return yield* failureOf(
					transform.encode(
						{
							_tag: "CustomerReferred",
							id: "cus-1",
							referrerId: "cus-9",
							note: "n",
							referrerName: "Zed",
							comment: `${protectedValuePrefix}k.1.x.x.x.x`,
						},
						eventContext("cus-1", "e-1", "CustomerReferred"),
					),
				);
			}),
		);

		expect(out).toBe("SerializationError");
	});

	it("reads a field an upcaster renamed: reading needs no schema", async () => {
		const out = await run(
			Effect.gen(function* () {
				const v1 = yield* transformOf();
				const v2 = yield* encrypted().bind({
					...customerSource,
					events: CustomerEventV2Codec,
				}).transform;

				const context = eventContext("cus-1", "e-4", "EmailChanged");
				const stored = yield* sealed(
					v1,
					{ _tag: "EmailChanged", id: "cus-1", email: "a@example.com" },
					context,
				);

				const read = readable(yield* v2.decode(stored, context));

				return customerUpcastersV2.EmailChanged[1](read.payload);
			}),
		);

		expect(out).toEqual({
			_tag: "EmailChanged",
			id: "cus-1",
			contactEmail: "a@example.com",
		});
	});

	it("opens each key a page names once", async () => {
		const opened: Array<string> = [];

		const out = await run(
			Effect.gen(function* () {
				const keys = yield* SubjectKeys;
				const counting = SubjectKeys.of({
					...keys,
					open: (keyId, version) => {
						opened.push(`${keyId}:${version}`);

						return keys.open(keyId, version);
					},
				});

				const transform = yield* transformOf().pipe(
					Effect.provideService(SubjectKeys, counting),
				);

				const entries = [];

				for (const [index, id] of ["cus-1", "cus-1", "cus-2"].entries()) {
					const context = eventContext(id, `e-${index}`);

					entries.push({
						payload: yield* sealed(
							transform,
							encodeEvent([id, "N", "n@example.com"]),
							context,
						),
						context,
					});
				}

				yield* keys.destroy("cus-2");

				const decoded = yield* transform.decodeMany!(entries);

				return decoded.map((each) => readable(each).erased.length);
			}),
		);

		expect(out).toEqual([0, 0, 3]);
		expect(opened).toHaveLength(2);
		expect(new Set(opened).size).toBe(2);
	});

	it("seals a snapshot's declared fields, and writes a forgotten subject's erased values in the clear", async () => {
		const out = await run(
			Effect.gen(function* () {
				const keys = yield* SubjectKeys;
				const transform = yield* transformOf();
				const state = Schema.encodeSync(CustomerState)({
					id: "cus-1",
					name: "Alice",
					email: "alice@example.com",
					referrerId: "cus-9",
					referrerName: "Zed",
					active: true,
				});

				const before = yield* sealed(
					transform,
					state,
					snapshotContext("cus-1", 3),
				);

				const read = readable(
					yield* transform.decode(before, snapshotContext("cus-1", 3)),
				);

				yield* keys.destroy("cus-1");

				const after = yield* sealed(
					transform,
					state,
					snapshotContext("cus-1", 4),
				);

				return {
					before,
					read,
					after,
					referrer: readable(
						yield* transform.decode(after, snapshotContext("cus-1", 4)),
					),
				};
			}),
		);

		expect(JSON.stringify(out.before)).not.toContain('"Alice"');
		expect(JSON.stringify(out.before)).not.toContain('"Zed"');
		expect(out.read.payload).toEqual({
			id: "cus-1",
			name: "Alice",
			email: "alice@example.com",
			referrerId: "cus-9",
			referrerName: "Zed",
			active: true,
		});

		// The referrer's name stays sealed under the referrer's key.
		expect({ ...out.after, referrerName: "sealed" } as Schema.Json).toEqual({
			id: "cus-1",
			name: "",
			email: "erased@invalid.example",
			referrerId: "cus-9",
			referrerName: "sealed",
			active: true,
		});
		expect(out.after.referrerName).toStartWith(protectedValuePrefix);
		expect(out.referrer).toEqual({
			payload: { ...out.after, referrerName: "Zed" },
			erased: [],
		});
	});

	it("refuses a declaration it cannot address when it is bound", () => {
		const Whole = Schema.toCodecJson(
			personal(Schema.TaggedStruct("Whole", { id: Schema.String }), {
				category: "name",
				erased: { _tag: "Whole", id: "" } as never,
			}),
		);

		expect(() =>
			encrypted().bind({
				aggregateType: "Whole",
				events: Whole,
				subject: "id",
			}),
		).toThrow(PersonalDeclarationError);
	});

	it("refuses a declaration whose place in the stored payload a transformation hides", () => {
		const name = personal(Schema.String, { category: "name", erased: "" });

		const renamed = Schema.TaggedStruct("E", {
			id: Schema.String,
			fullName: name,
		}).pipe(Schema.encodeKeys({ fullName: "full_name" }));

		const inJson = Schema.TaggedStruct("E", {
			id: Schema.String,
			blob: Schema.fromJsonString(Schema.Struct({ n: name })),
		});

		const snapshotRenamed = Schema.Struct({
			fullName: name,
		}).pipe(Schema.encodeKeys({ fullName: "full_name" }));

		const plain = Schema.TaggedStruct("E", { id: Schema.String });

		for (const [events, snapshots] of [
			[renamed, undefined],
			[inJson, undefined],
			[plain, snapshotRenamed],
		] as const) {
			expect(() =>
				encrypted().bind({
					aggregateType: "E",
					events,
					subject: "id",
					...(snapshots === undefined ? {} : { snapshots }),
				}),
			).toThrow(/transformation/);
		}
	});

	it("refuses a projection source that states protect beside payload", () => {
		const payload = {
			decode: (json: Schema.Json) => Effect.succeed(json),
		} as unknown as PayloadTransform;

		expect(() =>
			on({ ...customerSource, protect: encrypted(), payload } as never, {}),
		).toThrow("states both protect and payload");
	});

	it("refuses a synchronous projection over an asynchronous-only cipher", () => {
		expect(() =>
			projectionSourceSync(
				{
					...customerSource,
					protect: encrypted({ cipher: webCryptoFieldCipher() }),
				},
				{
					CustomerRegistered: () => Effect.void,
				},
			),
		).toThrow("without a synchronous face");
	});

	it("reads through the effectful face when the cipher is asynchronous-only, even with synchronous keys in scope", async () => {
		const protection = encrypted({ cipher: webCryptoFieldCipher() });
		const json = encodeEvent(["cus-1", "Alice", "alice@example.com"]);
		const context = eventContext("cus-1", "e-1");
		const seen: Array<string> = [];
		const syncKeys = {
			keyFor: (): SubjectKey => {
				throw new Error("the synchronous face must not run");
			},
			open: (): Uint8Array => {
				throw new Error("the synchronous face must not run");
			},
		};

		await run(
			Effect.gen(function* () {
				const transform = yield* protection.bind({
					aggregateType: "Customer",
					events: CustomerEventCodec,
					subject: "id",
				}).transform;

				const encoded = yield* sealed(transform, json, context);
				const projection = on(
					{ ...customerSource, protect: protection },
					{
						CustomerRegistered: (event) =>
							Effect.sync(() => {
								seen.push(event.name);
							}),
					},
				);

				const stored: StoredEvent = {
					globalSeq: 1,
					eventId: "e-1",
					aggregateType: "Customer",
					aggregateId: "cus-1",
					version: 1,
					eventType: "CustomerRegistered",
					schemaVersion: 1,
					payload: encoded,
					metadata: {},
					occurredAt: new Date("2026-01-02T03:04:05.000Z"),
				};

				return yield* projection
					.apply(stored)
					.pipe(Effect.provideService(SyncSubjectKeys, syncKeys));
			}),
		);

		expect(seen).toEqual(["Alice"]);
	});

	it("seals a declared field whose own value a transformation encodes", async () => {
		const Event = Schema.TaggedStruct("E", {
			id: Schema.String,
			count: personal(Schema.NumberFromString, {
				category: "identifier",
				erased: 0,
			}),
		});

		const out = await run(
			Effect.gen(function* () {
				const transform = yield* encrypted().bind({
					aggregateType: "E",
					events: Event,
					subject: "id",
				}).transform;

				return yield* sealed(
					transform,
					Schema.encodeSync(Event)({ _tag: "E", id: "p-1", count: 42 }),
					{ ...eventContext("p-1", "e-1", "E"), aggregateType: "E" },
				);
			}),
		);

		expect(JSON.stringify(out)).not.toContain('"42"');
		expect((out.count as string).startsWith(protectedValuePrefix)).toBe(true);
	});
});

describe("field ciphers", () => {
	const key = nodeCrypto.randomBytes(32);
	const plaintext = new TextEncoder().encode("hello");
	const ad = new TextEncoder().encode("bound");

	const pairs: ReadonlyArray<readonly [string, FieldCipher, FieldCipher]> = [
		["node to webcrypto", nodeFieldCipher(nodeCrypto), webCryptoFieldCipher()],
		["webcrypto to node", webCryptoFieldCipher(), nodeFieldCipher(nodeCrypto)],
	];

	for (const [name, sealer, opener] of pairs) {
		it(`opens across faces: ${name}`, async () => {
			const opened = await Effect.runPromise(
				Effect.flatMap(sealer.seal(key, plaintext, ad), (sealedBytes) =>
					opener.open(key, sealedBytes, ad),
				),
			);

			expect(new TextDecoder().decode(opened)).toBe("hello");
		});
	}

	it("refuses other associated data on both faces", async () => {
		for (const cipher of [
			nodeFieldCipher(nodeCrypto),
			webCryptoFieldCipher(),
		]) {
			const outcome = await Effect.runPromise(
				failureOf(
					Effect.flatMap(cipher.seal(key, plaintext, ad), (sealedBytes) =>
						cipher.open(key, sealedBytes, new TextEncoder().encode("other")),
					),
				),
			);

			expect(outcome).toBe("FieldCipherError");
		}
	});

	it("is synchronous by default, on the cryptography the package resolved to", () => {
		const cipher = defaultFieldCipher();
		const sealedBytes = cipher.sealSync!(key, plaintext, ad);

		// `node:crypto` here, and `noble` under `bun run test:crypto:pure`.
		expect(cipher.name).toBe(primitives.name);
		expect(sealedBytes.nonce).toHaveLength(12);
		expect(
			new TextDecoder().decode(cipher.openSync!(key, sealedBytes, ad)),
		).toBe("hello");
		expect(webCryptoFieldCipher().sealSync).toBeUndefined();
	});
});

it("offers a synchronous transform with one key open per load", () => {
	const key = new Uint8Array(32);
	let opens = 0;
	const transform = Effect.runSync(
		Effect.provideService(syncBound().syncTransform, SyncSubjectKeys, {
			keyFor: () => ({ keyId: "key", version: 1, key }),
			open: () => {
				opens++;

				return key;
			},
		}),
	);

	const context = eventContext("cus-1", "e-1");
	const json = encodeEvent(["cus-1", "Alice", "alice@example.com"]);
	const encoded = transform.encode(json, context);

	if (isForgotten(encoded)) throw new Error("forgotten");

	const decoded = transform.decodeMany!([
		{ payload: encoded, context },
		{ payload: encoded, context },
	]);

	expect(readable(decoded[0]!).payload).toEqual(json);
	expect(readable(decoded[1]!).payload).toEqual(json);
	expect(opens).toBe(1);
});
