import { describe, expect, it } from "bun:test";
import {
	execute,
	layerSqliteProjector,
	makeSqliteEventStoreSchemaSql,
	makeSqliteProjector,
	query,
} from "@lemol/framework/utils-sqlite";

describe("@lemol/framework/utils-sqlite", () => {
	it("exports projectors and statement helpers", () => {
		expect(typeof makeSqliteProjector).toBe("function");
		expect(typeof layerSqliteProjector).toBe("function");
		expect(typeof execute).toBe("function");
		expect(typeof query).toBe("function");
		expect(makeSqliteEventStoreSchemaSql()).toHaveLength(6);
	});
});
