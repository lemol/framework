# Inspector

Every fact below is inferred from the request that started this app and from
the framework's own code and documents; none was confirmed in an interview.
Correct what is wrong and remove this note.

## What it is

The viewer for `@lemol/framework/inspect`. It opens a bundle — one system's
description and any number of recordings of it running — and shows what the
system is, what it did, and what it holds about people.

## Who uses it, and when

- A developer building on the framework, at a desk, with the code beside it:
  checking what a command stores, why a dispatch was refused, where a read
  model stands, what a forget erased.
- Someone answering for the system's privacy: which fields are personal, how
  each is protected, how long it is kept, what happened to one subject.
- A reader of the framework's examples, who has never run it, following a
  recording as a guided tour.

## What it makes possible

- **Declared, observed, possible — kept apart.** A solid edge is declared in
  code. An edge with a count was seen in a spec, a recording or an
  exploration, and says which. Nothing is drawn without a source.
- **Privacy is visible.** Whose data a field is, how it is protected, how long
  it is kept, and what state a value is in — clear, sealed, kept apart, erased.
  No other event-sourcing tool shows this.
- **A recording is safe to share.** Declared personal values are masked by
  category unless the recording was exported clear, and then it says so on
  every page.

## Views

From a description: Model, Catalog, Privacy map, Lifecycles, Aggregate
(decision table and phases). From a recording: Log, Conversation, Stream with
its state at every version, Subject, Integrity, Operations.

## Constraints

- Server-rendered pages that work with JavaScript off; scripts enhance.
- Built as static pages, and the same components follow a live endpoint.
- Every diagram has the same facts in a table beside it.
- Never shows an edge, a count or a state the bundle does not hold.
- A masked value is never shown as if it were the value.

## Terms

Use the framework's words: command, event, aggregate, stream, projection (read
model), process, subject, forget, restrict, hold, retention, seal, verify,
archive, tombstone, checkpoint, dispatch, refusal.

## Platform

web

## Stack

Remix 3 components, `@lemol/ui` tokens and components, `ui-sdk-remix`
behaviors, Pele for Mermaid text. Decided in the plan this app implements.
