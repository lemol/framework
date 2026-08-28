import { describe, expect, it } from "bun:test"
import { CommandBus, makeCommandBusLayer } from "@lemol/framework/monolith"

describe("@lemol/framework/monolith", () => {
  it("exports the command-bus contract", () => {
    expect(typeof CommandBus).toBe("function")
    expect(typeof makeCommandBusLayer).toBe("function")
  })
})
