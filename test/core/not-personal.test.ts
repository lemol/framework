import { describe, expect, it } from "bun:test";
import { Schema } from "effect";
import { notPersonal, notPersonalAnnotationKey } from "../../src/core";

describe("notPersonal", () => {
	it("marks an explicit decision without changing the codec", () => {
		const field = notPersonal(Schema.String);

		expect(field.ast.annotations?.[notPersonalAnnotationKey]).toBe(true);
		expect(Schema.decodeUnknownSync(field)("reference")).toBe("reference");
		expect(Schema.encodeSync(field)("reference")).toBe("reference");
	});
});
