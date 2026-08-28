import { describe, expect, it } from "bun:test"
import {
  concurrencyConflict,
  createDefineWorkflow,
  emptyMetadata,
  eventHandler,
} from "@lemol/framework/core"

describe("@lemol/framework/core", () => {
  it("exports the domain-free core contract", () => {
    expect(emptyMetadata).toEqual({ correlationId: "", causationId: null, actor: null })
    expect(concurrencyConflict("ledger-1", 4, undefined)).toMatchObject({
      _tag: "ConcurrencyConflict",
      aggregateId: "ledger-1",
      expectedVersion: 4,
    })
    expect(typeof createDefineWorkflow).toBe("function")
    expect(typeof eventHandler).toBe("function")
  })
})
