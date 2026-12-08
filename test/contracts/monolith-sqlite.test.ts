import { describe, expect, it } from "bun:test";
import {
	CommandBus,
	makeCommandBusLayer,
} from "@lemol/framework/monolith-sqlite";

describe("@lemol/framework/monolith-sqlite", () => {
	it("exports the command-bus contract", () => {
		expect(typeof CommandBus).toBe("function");
		expect(typeof makeCommandBusLayer).toBe("function");
	});
});
