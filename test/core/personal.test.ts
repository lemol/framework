import { describe, expect, test } from "bun:test";
import { Schema } from "effect";
import { personal } from "../../src/core";

describe("personal declarations", () => {
	test("annotates without changing the codec", () => {
		const field = personal(Schema.String, {
			category: "name",
			erased: "",
		});

		expect(
			Schema.resolveAnnotations(field)?.["@lemol/framework/personal"],
		).toEqual({
			category: "name",
			erased: "",
		});
		expect(Schema.encodeSync(field)("Ada")).toBe("Ada");
		expect(Schema.decodeUnknownSync(field)("Ada")).toBe("Ada");
	});
});

// @ts-expect-error erased must match the field type
personal(Schema.String, { category: "name", erased: 1 });
// @ts-expect-error category must be a known category or an explicitly defined custom category
personal(Schema.String, { category: 123, erased: "" });
