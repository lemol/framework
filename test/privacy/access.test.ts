import { describe, expect, it } from "bun:test";
import {
	type EventPayloadContext,
	isForgotten,
	personal,
	storageError,
} from "@lemol/framework/core";
import {
	AccessSink,
	SubjectKeys,
	accesses,
	encrypted,
	layerAccessLog,
	layerMemoryAccessSink,
	layerMemorySubjectKeyStore,
	layerSubjectKeys,
	withAccess,
} from "@lemol/framework/privacy";
import { Effect, Layer, Schema } from "effect";
import { CustomerEventCodec, customerSource } from "../support/customer";
import { wrapLayer } from "../support/subject-keys-suite";

const layer = () =>
	layerAccessLog({ instance: "node-a" }).pipe(
		Layer.provideMerge(layerMemoryAccessSink()),
		Layer.provideMerge(
			layerSubjectKeys().pipe(
				Layer.provideMerge(
					Layer.merge(wrapLayer, layerMemorySubjectKeyStore()),
				),
			),
		),
	);

// Version 2 renames the referrer's name: the declarations no longer name
// the place a version-1 payload holds it, before its upcaster runs.
const ReferredV2 = Schema.TaggedStruct("CustomerReferred", {
	id: Schema.String,
	referrerId: Schema.String,
	note: personal(Schema.String, { category: "free-text", erased: "" }),
	introducerName: personal(Schema.String, {
		category: "name",
		erased: "",
		subject: "referrerId",
		label: "referrerName",
	}),
	comment: Schema.String,
});

const context: EventPayloadContext = {
	kind: "event",
	aggregateType: "Customer",
	aggregateId: "cus-2",
	eventType: "CustomerReferred",
	schemaVersion: 1,
	eventId: "e-1",
};

describe("the access log", () => {
	it("names the subject whose key opened a field, though an upcaster since moved it", async () => {
		const records = await Effect.runPromise(
			Effect.gen(function* () {
				const v1 = yield* encrypted().bind(customerSource).transform;
				const v2 = yield* encrypted().bind({
					...customerSource,
					events: Schema.toCodecJson(ReferredV2),
				}).transform;

				const payload = yield* v1.encode(
					Schema.encodeSync(CustomerEventCodec)({
						_tag: "CustomerReferred",
						id: "cus-2",
						referrerId: "cus-1",
						note: "met at the conference",
						referrerName: "Ada Lovelace",
						comment: "say hello",
					}),
					context,
				);

				if (isForgotten(payload)) throw new Error("forgotten");

				yield* withAccess(
					{ actor: "dr-7", purpose: "treatment" },
					v2.decode(payload, context),
				);

				return yield* accesses({});
			}).pipe(Effect.provide(layer())),
		);

		expect(records.map((record) => [record.subject, record.what])).toEqual([
			["cus-2", { aggregate: ["Customer", "cus-2"] }],
			["cus-1", { aggregate: ["Customer", "cus-2"] }],
		]);
	});

	it("fails a read whose record cannot be written, and hands nothing back", async () => {
		const failing = layerAccessLog().pipe(
			Layer.provideMerge(
				Layer.succeed(
					AccessSink,
					AccessSink.of({
						append: () =>
							Effect.fail(storageError("the access table is gone", undefined)),
					}),
				),
			),
			Layer.provideMerge(
				layerSubjectKeys().pipe(
					Layer.provideMerge(
						Layer.merge(wrapLayer, layerMemorySubjectKeyStore()),
					),
				),
			),
		);

		const failure = await Effect.runPromise(
			Effect.gen(function* () {
				const transform = yield* encrypted().bind(customerSource).transform;
				const emailChanged = { ...context, eventType: "EmailChanged" };

				const payload = yield* transform.encode(
					Schema.encodeSync(CustomerEventCodec)({
						_tag: "EmailChanged",
						id: "cus-2",
						email: "bob@example.org",
					}),
					emailChanged,
				);

				if (isForgotten(payload)) throw new Error("forgotten");

				return yield* Effect.flip(
					withAccess(
						{ actor: "dr-7", purpose: "treatment" },
						transform.decode(payload, emailChanged),
					),
				);
			}).pipe(Effect.provide(failing)),
		);

		expect(failure._tag).toBe("StorageError");
		expect(failure.message).toBe("the access table is gone");
	});

	it("records nothing for a field whose key is gone: nothing was opened", async () => {
		const records = await Effect.runPromise(
			Effect.gen(function* () {
				const transform = yield* encrypted().bind(customerSource).transform;
				const keys = yield* SubjectKeys;

				const payload = yield* transform.encode(
					Schema.encodeSync(CustomerEventCodec)({
						_tag: "EmailChanged",
						id: "cus-2",
						email: "bob@example.org",
					}),
					{ ...context, eventType: "EmailChanged" },
				);

				if (isForgotten(payload)) throw new Error("forgotten");

				yield* keys.destroy("cus-2");
				yield* withAccess(
					{ actor: "dr-7", purpose: "treatment" },
					transform.decode(payload, { ...context, eventType: "EmailChanged" }),
				);

				return yield* accesses({});
			}).pipe(Effect.provide(layer())),
		);

		expect(records).toEqual([]);
	});
});
