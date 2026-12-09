import { describe, expect, it } from "bun:test";
import { createHmac } from "node:crypto";
import { runInNewContext } from "node:vm";
import {
	SpanAttributes,
	aggregateIdFormatterOf,
	aggregateSpanAttributes,
	bindAggregateIdFormatter,
	concurrencyConflict,
	formatFailure,
	lifecycleMigrationRequired,
	makeAggregateIdFormatter,
	serializationError,
	storageError,
	streamDeleted,
	subscriptionRemoved,
} from "@lemol/framework/core";
import { Cause, Redacted, Schema } from "effect";
import {
	ConnectionError,
	ConstraintError,
	SqlError,
	UniqueViolation,
	UnknownError,
} from "effect/sql/SqlError";

describe("formatFailure", () => {
	it("does not trust application objects with driver or framework fields", () => {
		const email = "ada@example.org";

		for (const fields of [
			{ code: "SQLITE_CONSTRAINT_UNIQUE" },
			{ code: "ERR_SQLITE_ERROR", errcode: 2067 },
			{ code: "SQLITE_CONSTRAINT_UNIQUE", errno: 1811 },
		]) {
			const error = Object.assign(
				new Error(`UNIQUE constraint failed: ${email}`),
				fields,
			);

			expect(formatFailure(Cause.fail(error), "safe")).toBe("Error");
		}

		for (const value of [
			{ _tag: "StorageError", cause: { _tag: email } },
			{ _tag: "ConcurrencyConflict", expectedVersion: 123456789 },
			{ _tag: "ConstraintViolation", constraint: email },
		]) {
			expect(formatFailure(Cause.fail(value), "safe")).toBe(value._tag);
		}
	});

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

		expect(text).toBe("SqlError 23503");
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

	it("never reparses a trigger ABORT message that repeats the unique wording", () => {
		const email = "ada@example.org";
		const bunTrigger = Object.assign(
			new Error(`UNIQUE constraint failed: ${email}`),
			{ code: "SQLITE_CONSTRAINT_TRIGGER", errno: 1811 },
		);

		const nodeTrigger = Object.assign(
			new Error(`UNIQUE constraint failed: ${email}`),
			{ code: "ERR_SQLITE_ERROR", errcode: 1811 },
		);

		for (const trigger of [bunTrigger, nodeTrigger]) {
			const text = formatFailure(
				Cause.fail(storageError("Statement failed", trigger)),
				"safe",
			);

			expect(text).toBe("StorageError: Error");
			expect(text).not.toContain(email);
		}
	});

	it("does not trust a PG-shaped code on a plain error under safe", () => {
		const email = "ada@example.org";
		const plain = Object.assign(
			new Error(
				`UNIQUE constraint failed: customers.email (Key (email)=(${email}) already exists)`,
			),
			{ code: "23505", constraint: "customers_email_key" },
		);

		const text = formatFailure(Cause.fail(plain), "safe");

		expect(text).toBe("Error");
		expect(text).not.toContain(email);
		expect(text).not.toContain("23505");
		expect(text).not.toContain("customers_email_key");
	});

	it("keeps a driver-supplied PG constraint with whitespace and quotes intact", () => {
		const raw = Object.assign(
			new Error(
				'duplicate key value violates unique constraint ""customer table"."customer email""',
			),
			{
				code: "23505",
				constraint: '"customer table"."customer email"',
				detail: 'Key ("customer email")=(ada@example.org) already exists.',
			},
		);

		const error = new SqlError({
			reason: new UniqueViolation({
				cause: raw,
				message: raw.message,
				operation: "execute",
				constraint: '"customer table"."customer email"',
			}),
		});

		const text = formatFailure(Cause.fail(error), "safe");

		expect(text).toContain('"customer table"."customer email"');
		expect(text).not.toContain("ada@example.org");
	});

	it("does not trust a message because of a string _tag", () => {
		const spoofed = {
			_tag: "SqlError",
			reason: {
				_tag: "UniqueViolation",
				constraint: "customers_email_key",
				cause: Object.assign(new Error("boom ada@example.org"), {
					code: "23505",
				}),
			},
		};

		const text = formatFailure(Cause.fail(spoofed), "safe");

		expect(text).toBe("SqlError");
		expect(text).not.toContain("ada@example.org");
		expect(text).not.toContain("customers_email_key");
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

	it("keeps framework states as static diagnostics without their messages", () => {
		expect(
			formatFailure(Cause.fail(lifecycleMigrationRequired()), "safe"),
		).toBe("LifecycleMigrationRequired");
		expect(
			formatFailure(Cause.fail(subscriptionRemoved("billing")), "safe"),
		).toBe("SubscriptionRemoved");
		expect(
			formatFailure(Cause.fail(subscriptionRemoved("ada@example.org")), "safe"),
		).toBe("SubscriptionRemoved");
	});

	it("keeps only the tag of an application object reusing a framework tag", () => {
		const spoofed = {
			_tag: "SubscriptionPaused",
			message: "no such customer ada@example.org",
		};

		const text = formatFailure(Cause.fail(spoofed), "safe");

		expect(text).toBe("SubscriptionPaused");
		expect(text).not.toContain("ada@example.org");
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

describe("aggregate id formatter", () => {
	it("defaults to plain for a store with no policy bound", () => {
		const formatter = aggregateIdFormatterOf({});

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
		const formatter = makeAggregateIdFormatter({ aggregateId: "omit" });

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

		const formatter = makeAggregateIdFormatter({
			aggregateId: "hashed",
			aggregateIdKey: Redacted.make(key),
		});

		const hashed = formatter.format("ada@example.org");

		expect(hashed).toBe(expected);
		expect(hashed).not.toContain("ada@example.org");
		expect(formatter.format("ada@example.org")).toBe(hashed);
		expect(formatter.format("grace@example.org")).not.toBe(hashed);
	});

	it("generates a random key per formatter when hashed without one", () => {
		const a = makeAggregateIdFormatter({ aggregateId: "hashed" });
		const b = makeAggregateIdFormatter({ aggregateId: "hashed" });

		const first = a.format("ada@example.org");

		expect(a.format("ada@example.org")).toBe(first);
		expect(b.format("ada@example.org")).not.toBe(first);
		expect(first).not.toContain("ada@example.org");
	});

	it("copies the key, so a caller that changes its array changes no hash", () => {
		const key = new Uint8Array(32).fill(1);
		const expected = createHmac("sha256", Buffer.from(key))
			.update("ada@example.org")
			.digest("hex");

		const formatter = makeAggregateIdFormatter({
			aggregateId: "hashed",
			aggregateIdKey: key,
		});

		const before = formatter.format("ada@example.org");

		key.fill(7);

		expect(before).toBe(expected);
		expect(formatter.format("ada@example.org")).toBe(before);
	});

	it("copies a Buffer key, whose slice is a view and not a copy", () => {
		const key = Buffer.alloc(32, 1);
		const expected = createHmac("sha256", Buffer.alloc(32, 1))
			.update("ada@example.org")
			.digest("hex");

		const formatter = makeAggregateIdFormatter({
			aggregateId: "hashed",
			aggregateIdKey: key,
		});

		key.fill(7);

		expect(formatter.format("ada@example.org")).toBe(expected);
	});

	it("copies only the view's bytes when the key is a view over a larger buffer", () => {
		const backing = new Uint8Array(64).fill(9);
		const key = new Uint8Array(backing.buffer, 16, 32).fill(1);
		const expected = createHmac("sha256", Buffer.alloc(32, 1))
			.update("ada@example.org")
			.digest("hex");

		const formatter = makeAggregateIdFormatter({
			aggregateId: "hashed",
			aggregateIdKey: key,
		});

		backing.fill(7);

		expect(formatter.format("ada@example.org")).toBe(expected);
	});

	it("hashes with the bytes of a key array from another realm, and copies them", () => {
		const key = runInNewContext("new Uint8Array(32).fill(1)") as Uint8Array;
		const expected = createHmac("sha256", Buffer.alloc(32, 1))
			.update("ada@example.org")
			.digest("hex");

		expect(key instanceof Uint8Array).toBe(false);

		const formatter = makeAggregateIdFormatter({
			aggregateId: "hashed",
			aggregateIdKey: key,
		});

		key.fill(7);

		expect(formatter.format("ada@example.org")).toBe(expected);
	});

	it("binds a formatter to the store it was made for, and to nothing else", () => {
		const hashedStore = {};
		const omittedStore = {};
		const hashed = makeAggregateIdFormatter({ aggregateId: "hashed" });

		expect(bindAggregateIdFormatter(hashedStore, hashed)).toBe(hashedStore);
		bindAggregateIdFormatter(
			omittedStore,
			makeAggregateIdFormatter({ aggregateId: "omit" }),
		);

		expect(aggregateIdFormatterOf(hashedStore)).toBe(hashed);
		expect(aggregateIdFormatterOf(omittedStore).mode).toBe("omit");
		expect(aggregateIdFormatterOf({}).mode).toBe("plain");
		expect(aggregateIdFormatterOf(undefined).mode).toBe("plain");
	});
});
