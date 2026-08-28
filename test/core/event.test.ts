import { describe, expect, it } from "bun:test"
import { Effect, Schema } from "effect"
import { eventHandler } from "../../src/core/event"

describe("eventHandler", () => {
  it("should construct an EventHandlerDef with tag, schema and handler", () => {
    const TestEvent = Schema.Struct({ _tag: Schema.Literal("TestEvent") })
    const handler = () => Effect.void
    const def = eventHandler(TestEvent, "TestEvent", handler)

    expect(def.eventTag).toBe("TestEvent")
    expect(def.eventSchema).toBe(TestEvent)
    expect(def.handler).toBe(handler)
  })
})
