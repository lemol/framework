import { describe, expect, it } from "bun:test";
import { createHmac } from "node:crypto";
import {
	AggregateIdVisibility,
	SpanAttributes,
	aggregateSpanAttributes,
	concurrencyConflict,
	constraintViolation,
	formatFailure,
	layerObservability,
	lifecycleMigrationRequired,
	serializationError,
	storageError,
	streamDeleted,
	subscriptionRemoved,
} from "@lemol/framework/core";
import { Cause, Effect, Redacted, Schema } from "effect";
import {
	ConnectionError,
	ConstraintError,
	SqlError,
	UniqueViolation,
	UnknownError,
} from "effect/sql/SqlError";

describe("formatFailure", () => {
	it("returns Cause.pretty under full (the default)", () => {
		const cause = Cause.die(new Error("no such customer ada@example.org"));

		expect(formatFailure(cause)).toBe(Cause.pretty(cause));
		expect(formatFailure(cause, "full")).toBe(Cause.pretty(cause));
	});

	it("keeps SQLSTATE and constraint name on a Postgres unique violation without its detail", () => {
		const raw = Object.assign(
			new Error(
				'duplicate key value violates unique constraint "customers_email_key"',
			),
			{
				code: "23505",
				constraint: "customers_email_key",
				detail: "Key (email)=(ada@example.org) already exists.",
			},
		);

		const error = new SqlError({
			reason: new UniqueViolation({
				cause: raw,
				message: raw.message,
				operation: "execute",
				constraint: "customers_email_key",
			}),
		});

		const text = formatFailure(Cause.fail(error), "safe");

		expect(text).toBe("SqlError 23505 customers_email_key");
		expect(text).not.toContain("ada@example.org");
	});

	it("keeps SQLSTATE from Bun's errno field on a failed cast without the value", () => {
		const raw = Object.assign(
			new Error('invalid input syntax for type uuid: "ada@example.org"'),
			{ errno: "22P02" },
		);

		const error = new SqlError({
			reason: new UnknownError({
				cause: raw,
				message: raw.message,
				operation: "execute",
			}),
		});

		const text = formatFailure(Cause.fail(error), "safe");

		expect(text).toBe("SqlError 22P02");
		expect(text).not.toContain("ada@example.org");
	});

	it("keeps SQLSTATE and constraint name on a non-unique SQL constraint violation", () => {
		const raw = Object.assign(
			new Error(
				'insert or update on table "orders" violates foreign key constraint "orders_customer_fkey"',
			),
			{
				code: "23503",
				constraint: "orders_customer_fkey",
				detail: "Key (customer_email)=(ada@example.org) is not present.",
			},
		);

		const error = new SqlError({
			reason: new ConstraintError({
				cause: raw,
				message: raw.message,
				operation: "execute",
			}),
		});

		const text = formatFailure(Cause.fail(error), "safe");

		expect(text).toBe("SqlError 23503 orders_customer_fkey");
		expect(text).not.toContain("ada@example.org");
	});

	it("falls back to the SQL reason tag when no SQLSTATE is present", () => {
		const error = new SqlError({
			reason: new ConnectionError({
				cause: new Error("connection refused for ada@example.org"),
				message: "connection refused for ada@example.org",
				operation: "connect",
			}),
		});

		const text = formatFailure(Cause.fail(error), "safe");

		expect(text).toBe("SqlError ConnectionError");
		expect(text).not.toContain("ada@example.org");
	});

	it("keeps code and constraint on ConstraintViolation without raw detail", () => {
		const sqliteErr = Object.assign(
			new Error("UNIQUE constraint failed: customers.email"),
			{ code: "SQLITE_CONSTRAINT_UNIQUE" },
		);

		const text = formatFailure(
			Cause.fail(constraintViolation("customers.email", sqliteErr)),
			"safe",
		);

		expect(text).toBe(
			"ConstraintViolation SQLITE_CONSTRAINT_UNIQUE customers.email",
		);
	});

	it("unwraps StorageError cause safely without keeping driver or user messages", () => {
		const wrapped = storageError(
			"Failed to save for ada@example.org",
			new Error("no such customer ada@example.org"),
		);

		const text = formatFailure(Cause.fail(wrapped), "safe");

		expect(text).toBe("StorageError: Error");
		expect(text).not.toContain("ada@example.org");
	});

	it("omits message on a causeless StorageError under safe", () => {
		const causeless = storageError(
			"Cannot write aggregate ada@example.org from a serializable transaction",
			undefined,
		);

		const text = formatFailure(Cause.fail(causeless), "safe");

		expect(text).toBe("StorageError");
		expect(text).not.toContain("ada@example.org");
	});

	it("keeps framework-authored messages that carry no values", () => {
		expect(
			formatFailure(Cause.fail(lifecycleMigrationRequired()), "safe"),
		).toContain("LifecycleMigrationRequired:");
		expect(
			formatFailure(Cause.fail(subscriptionRemoved("billing")), "safe"),
		).toContain("SubscriptionRemoved:");
	});

	it("omits message on SerializationError under safe", () => {
		const encodeFailure = serializationError(
			"Failed to encode CustomerRegistered for aggregate cus-ada@example.org: Expected string",
			undefined,
		);

		const text = formatFailure(Cause.fail(encodeFailure), "safe");

		expect(text).toBe("SerializationError");
		expect(text).not.toContain("cus-ada@example.org");
	});

	it("omits message on SchemaError under safe", () => {
		const email = Schema.String.pipe(
			Schema.check(
				Schema.makeFilter((value) =>
					value.endsWith("@good.example")
						? undefined
						: `invalid address ${value}`,
				),
			),
		);

		const result = Schema.decodeUnknownExit(email)("ada@example.org");

		expect(result._tag).toBe("Failure");

		if (result._tag === "Failure") {
			const text = formatFailure(result.cause, "safe");

			expect(text).toBe("SchemaError");
			expect(text).not.toContain("ada@example.org");
		}
	});

	it("omits aggregateId from ConcurrencyConflict and StreamDeleted under safe", () => {
		const conflict = formatFailure(
			Cause.fail(concurrencyConflict("ada@example.org", 3, undefined)),
			"safe",
		);

		const deleted = formatFailure(
			Cause.fail(streamDeleted("ada@example.org")),
			"safe",
		);

		expect(conflict).toBe("ConcurrencyConflict: expected version 3");
		expect(conflict).not.toContain("ada@example.org");
		expect(deleted).toBe("StreamDeleted");
		expect(deleted).not.toContain("ada@example.org");
	});

	it("keeps only the tag of an application-declared tagged error under safe", () => {
		class CustomerNotFound extends Schema.TaggedError<CustomerNotFound>()(
			"CustomerNotFound",
			{ message: Schema.String },
		) {}

		const tagged = new CustomerNotFound({
			message: "no such customer ada@example.org",
		});

		const plainTagged = {
			_tag: "DuplicateEmail",
			message: "ada@example.org already registered",
		};

		expect(formatFailure(Cause.fail(tagged), "safe")).toBe("CustomerNotFound");
		expect(formatFailure(Cause.fail(plainTagged), "safe")).toBe(
			"DuplicateEmail",
		);
	});

	it("keeps only the class name of a thrown Error or primitive defect under safe", () => {
		class DomainFailure extends Error {}

		expect(
			formatFailure(
				Cause.die(new Error("no such customer ada@example.org")),
				"safe",
			),
		).toBe("Error");
		expect(
			formatFailure(
				Cause.fail(new TypeError("invalid email ada@example.org")),
				"safe",
			),
		).toBe("TypeError");
		expect(
			formatFailure(Cause.die(new DomainFailure("ada@example.org")), "safe"),
		).toBe("DomainFailure");
		expect(formatFailure(Cause.die("ada@example.org"), "safe")).toBe("string");
	});

	it("supports a custom formatter function", () => {
		const cause = Cause.die(new Error("ada@example.org"));

		expect(formatFailure(cause, () => "custom-redacted")).toBe(
			"custom-redacted",
		);
	});
});

describe("AggregateIdVisibility", () => {
	it("defaults to plain", () => {
		const formatter = Effect.runSync(
			Effect.gen(function* () {
				return yield* AggregateIdVisibility;
			}),
		);

		expect(formatter.mode).toBe("plain");
		expect(formatter.format("ada@example.org")).toBe("ada@example.org");
		expect(
			aggregateSpanAttributes(formatter, "ada@example.org", {
				[SpanAttributes.aggregateType]: "Customer",
			}),
		).toEqual({
			[SpanAttributes.aggregateType]: "Customer",
			[SpanAttributes.aggregateId]: "ada@example.org",
		});
	});

	it("omits aggregate.id under omit", () => {
		const formatter = Effect.runSync(
			Effect.gen(function* () {
				return yield* AggregateIdVisibility;
			}).pipe(Effect.provide(layerObservability({ aggregateId: "omit" }))),
		);

		expect(formatter.mode).toBe("omit");
		expect(formatter.format("ada@example.org")).toBeUndefined();
		expect(
			aggregateSpanAttributes(formatter, "ada@example.org", {
				[SpanAttributes.aggregateType]: "Customer",
			}),
		).toEqual({
			[SpanAttributes.aggregateType]: "Customer",
		});
	});

	it("produces a keyed HMAC-SHA256 digest under hashed", () => {
		const key = "test-observability-key";
		const expected = createHmac("sha256", key)
			.update("ada@example.org")
			.digest("hex");

		const formatter = Effect.runSync(
			Effect.gen(function* () {
				return yield* AggregateIdVisibility;
			}).pipe(
				Effect.provide(
					layerObservability({
						aggregateId: "hashed",
						aggregateIdKey: Redacted.make(key),
					}),
				),
			),
		);

		const hashed = formatter.format("ada@example.org");

		expect(hashed).toBe(expected);
		expect(hashed).not.toContain("ada@example.org");
		expect(formatter.format("ada@example.org")).toBe(hashed);
		expect(formatter.format("grace@example.org")).not.toBe(hashed);
	});

	it("generates a per-layer random key when hashed without an explicit key", () => {
		const layerA = layerObservability({ aggregateId: "hashed" });
		const layerB = layerObservability({ aggregateId: "hashed" });

		const [firstA, secondA] = Effect.runSync(
			Effect.gen(function* () {
				const formatter = yield* AggregateIdVisibility;

				return [
					formatter.format("ada@example.org"),
					formatter.format("ada@example.org"),
				] as const;
			}).pipe(Effect.provide(layerA)),
		);

		const firstB = Effect.runSync(
			Effect.gen(function* () {
				const formatter = yield* AggregateIdVisibility;

				return formatter.format("ada@example.org");
			}).pipe(Effect.provide(layerB)),
		);

		expect(firstA).toBe(secondA);
		expect(firstA).not.toBe(firstB);
		expect(firstA).not.toContain("ada@example.org");
	});
});
