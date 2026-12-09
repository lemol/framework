import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
	type AppendCondition,
	type EventMetadata,
	type EventQuery,
	type TaggedEvent,
	type TaggedEventStore,
	decide,
	emptyMetadata,
	queryAll,
} from "@lemol/framework/core";
import { Effect, Schema } from "effect";

/**
 * The Dynamic Consistency Boundary specification's scenarios
 * (https://dcb.events/specification/), written against `TaggedEventStore`
 * alone, so that every store that offers one runs the same suite.
 */
export const SpecA = Schema.TaggedStruct("A", { n: Schema.Number });
export const SpecB = Schema.TaggedStruct("B", { n: Schema.Number });
export const SpecC = Schema.TaggedStruct("C", { n: Schema.Number });

export const SpecEvent = Schema.Union([SpecA, SpecB, SpecC]);
export type SpecEvent = Schema.Schema.Type<typeof SpecEvent>;

export const SpecEventCodec: Schema.Codec<SpecEvent, Schema.Json> =
	Schema.toCodecJson(SpecEvent);

export interface TaggedStoreFixture<Position> {
	readonly store: TaggedEventStore<SpecEvent, Position>;
	readonly teardown?: (() => Promise<void>) | undefined;
}

const tagged = (
	type: SpecEvent["_tag"],
	n: number,
	...tags: ReadonlyArray<string>
): TaggedEvent<SpecEvent> => ({ event: { _tag: type, n }, tags });

const A = (n: number, ...tags: ReadonlyArray<string>) =>
	tagged("A", n, ...tags);

const B = (n: number, ...tags: ReadonlyArray<string>) =>
	tagged("B", n, ...tags);

const C = (n: number, ...tags: ReadonlyArray<string>) =>
	tagged("C", n, ...tags);

export function runTaggedStoreSuite<Position>(
	name: string,
	make: () => Promise<TaggedStoreFixture<Position>>,
): void {
	describe(`TaggedEventStore conformance [${name}]`, () => {
		let fixture: TaggedStoreFixture<Position>;

		beforeEach(async () => {
			fixture = await make();
		});

		afterEach(async () => {
			await fixture.teardown?.();
		});

		const run = <A, E>(effect: Effect.Effect<A, E>): Promise<A> =>
			Effect.runPromise(effect);

		const append = (
			events: ReadonlyArray<TaggedEvent<SpecEvent>>,
			condition?: AppendCondition<Position>,
			metadata?: EventMetadata,
		) =>
			run(fixture.store.appendIf(events, condition, metadata ?? emptyMetadata));

		const seqOf = (position: Position): number =>
			typeof position === "number"
				? position
				: (position as { readonly globalSeq: number }).globalSeq;

		/** How an effect ended: `success`, its error's tag, or `defect: <message>`. */
		const outcome = <A, E extends { readonly _tag: string }>(
			effect: Effect.Effect<A, E>,
		) =>
			run(
				effect.pipe(
					Effect.as("success"),
					Effect.catch((error) => Effect.succeed(error._tag)),
					Effect.catchDefect((defect) =>
						Effect.succeed(`defect: ${String(defect)}`),
					),
				),
			);

		const attempt = (
			events: ReadonlyArray<TaggedEvent<SpecEvent>>,
			condition?: AppendCondition<Position>,
		) => outcome(fixture.store.appendIf(events, condition));

		const read = (query: EventQuery, after?: Position) =>
			run(fixture.store.query(query, after));

		/** What a read returned, as `A1 [x, y]`. */
		const shown = async (query: EventQuery, after?: Position) =>
			(await read(query, after)).events.map(
				({ event, tags }) => `${event._tag}${event.n} [${tags.join(", ")}]`,
			);

		describe("reading", () => {
			it("reads nothing from an empty store", async () => {
				expect(await shown(queryAll)).toEqual([]);
			});

			it("reads every event, in the order appended, with its tags", async () => {
				await append([A(1, "x"), B(2)]);
				await append([C(3, "y", "x")]);

				expect(await shown(queryAll)).toEqual(["A1 [x]", "B2 []", "C3 [x, y]"]);
			});

			it("reads by type", async () => {
				await append([A(1, "x"), B(2, "x"), C(3), A(4)]);

				expect(await shown({ items: [{ types: ["A", "C"] }] })).toEqual([
					"A1 [x]",
					"C3 []",
					"A4 []",
				]);
			});

			it("reads by tag, taking only events with every tag of the item", async () => {
				await append([A(1, "x"), A(2, "x", "y"), A(3, "y"), B(4, "y", "x")]);

				expect(await shown({ items: [{ tags: ["x", "y"] }] })).toEqual([
					"A2 [x, y]",
					"B4 [x, y]",
				]);
			});

			it("takes an item's types and tags together", async () => {
				await append([A(1, "x"), B(2, "x"), A(3, "y")]);

				expect(await shown({ items: [{ types: ["A"], tags: ["x"] }] })).toEqual(
					["A1 [x]"],
				);
			});

			it("ORs the items, reading an event two of them take once", async () => {
				await append([A(1, "x"), B(2, "y"), C(3, "z"), A(4, "y")]);

				expect(
					await shown({
						items: [{ types: ["A"] }, { tags: ["y"] }],
					}),
				).toEqual(["A1 [x]", "B2 [y]", "A4 [y]"]);
			});

			it("reads after a position", async () => {
				const [first] = await append([A(1, "x")]);

				await append([A(2, "x"), B(3)]);

				expect(
					await shown({ items: [{ types: ["A"] }] }, first?.position),
				).toEqual(["A2 [x]"]);
			});

			it("returns a position that covers what it read", async () => {
				await append([A(1, "x")]);

				const { position } = await read({ items: [{ tags: ["x"] }] });

				await append([A(2, "x")]);

				expect(await shown({ items: [{ tags: ["x"] }] }, position)).toEqual([
					"A2 [x]",
				]);
			});

			it("reads no tag twice", async () => {
				await append([A(1, "x", "x")]);

				expect(await shown(queryAll)).toEqual(["A1 [x]"]);
			});
		});

		describe("appending", () => {
			it("appends with no condition, at increasing positions", async () => {
				const appended = await append([A(1, "x"), B(2)]);
				const later = await append([C(3)]);

				expect(appended.map(({ event }) => event.n)).toEqual([1, 2]);
				expect(appended.map(({ tags }) => tags)).toEqual([["x"], []]);

				const { events } = await read(queryAll);

				expect(events.map(({ position }) => position)).toEqual([
					...appended.map(({ position }) => position),
					...later.map(({ position }) => position),
				]);
			});

			it("appends nothing for no events, whatever the condition", async () => {
				await append([A(1, "x")]);

				expect(
					await append([], { failIfEventsMatch: { items: [{ tags: ["x"] }] } }),
				).toEqual([]);
			});

			it("returns the stored row with each appended event, in append order", async () => {
				const metadata: EventMetadata = {
					correlationId: "c1",
					causationId: "Inc",
					actor: "tester",
				};

				const input = [A(3, "x"), A(1, "x"), A(2, "x")];
				const appended = await append(input, undefined, metadata);

				expect(appended.map(({ event }) => event)).toEqual(
					input.map(({ event }) => event),
				);
				expect(appended.map(({ tags }) => tags)).toEqual([["x"], ["x"], ["x"]]);

				const positions = appended.map(({ position }) => seqOf(position));

				expect(positions).toEqual([...positions].toSorted((a, b) => a - b));
				expect(new Set(positions).size).toBe(appended.length);

				const seen = new Set<string>();

				for (const [index, item] of appended.entries()) {
					const expected = input[index]?.event as SpecEvent;

					expect(item.stored.globalSeq).toBe(seqOf(item.position));
					expect(item.stored.eventType).toBe(expected._tag);
					expect(item.stored.payload).toEqual({
						_tag: expected._tag,
						n: expected.n,
					});
					expect(item.stored.metadata).toEqual(
						JSON.parse(JSON.stringify(metadata)) as Schema.Json,
					);
					expect(item.stored.version).toBe(1);
					expect(item.stored.aggregateId).toBe(item.stored.eventId);
					expect(item.stored.occurredAt).toBeInstanceOf(Date);

					expect(seen.has(item.stored.eventId)).toBe(false);
					seen.add(item.stored.eventId);
				}

				expect(appended.map(({ stored }) => stored.globalSeq)).toEqual(
					positions,
				);
			});

			it("fails when an event matches the condition and no position is given", async () => {
				await append([A(1, "x")]);

				const exit = await attempt([B(2, "x")], {
					failIfEventsMatch: { items: [{ types: ["A"], tags: ["x"] }] },
				});

				expect(exit).toBe("AppendConditionFailed");
			});

			it("appends when no event matches the condition", async () => {
				await append([A(1, "x"), B(2, "y")]);

				const exit = await attempt([A(3, "y")], {
					failIfEventsMatch: {
						items: [
							{ types: ["A"], tags: ["y"] },
							{ types: ["C"], tags: ["x"] },
						],
					},
				});

				expect(exit).toBe("success");
			});

			it("does not count an event with only some of an item's tags", async () => {
				await append([A(1, "x")]);

				const exit = await attempt([A(2, "x", "y")], {
					failIfEventsMatch: { items: [{ tags: ["x", "y"] }] },
				});

				expect(exit).toBe("success");
			});

			it("fails when a matching event lies after the position", async () => {
				const [first] = await append([A(1, "x")]);

				await append([A(2, "x")]);

				const exit = await attempt([B(3, "x")], {
					failIfEventsMatch: { items: [{ tags: ["x"] }] },
					after: first?.position,
				});

				expect(exit).toBe("AppendConditionFailed");
			});

			it("appends when every matching event lies at or before the position", async () => {
				await append([A(1, "x")]);

				const [second] = await append([A(2, "x"), B(3, "y")]);

				const exit = await attempt([B(4, "x")], {
					failIfEventsMatch: { items: [{ types: ["A"], tags: ["x"] }] },
					after: second?.position,
				});

				expect(exit).toBe("success");
			});

			it("writes none of the events when the condition fails", async () => {
				await append([A(1, "x")]);

				const exit = await attempt([B(2, "y"), C(3, "z")], {
					failIfEventsMatch: { items: [{ tags: ["x"] }] },
				});

				expect(exit).toBe("AppendConditionFailed");
				expect(await shown(queryAll)).toEqual(["A1 [x]"]);
			});

			it("refuses a condition with an item that names no tag, writing nothing", async () => {
				const exit = await attempt([A(1, "x")], {
					failIfEventsMatch: { items: [{ tags: ["x"] }, { types: ["A"] }] },
				});

				expect(exit).toMatch(/^defect: .*item 2/);
				expect(await shown(queryAll)).toEqual([]);
			});
		});

		describe("deciding", () => {
			// Seats on a course, counted from the events of the course.
			const course = (id: string): EventQuery => ({
				items: [{ types: ["A", "B"], tags: [`course:${id}`] }],
			});

			const seats = {
				query: course("c1"),
				initial: { seats: 0, taken: 0 },
				evolve: (state: { seats: number; taken: number }, event: SpecEvent) =>
					event._tag === "A"
						? { ...state, seats: event.n }
						: { ...state, taken: state.taken + 1 },
			};

			const join = (student: string) =>
				Effect.fnUntraced(function* (state: { seats: number; taken: number }) {
					if (state.taken >= state.seats) {
						return yield* Effect.fail({ _tag: "CourseFull" as const });
					}

					return [B(1, "course:c1", `student:${student}`)];
				});

			it("folds the state from the query and appends what was decided", async () => {
				await append([A(2, "course:c1"), A(9, "course:c2")]);
				await run(decide(fixture.store, seats, join("s1")));

				const appended = await run(decide(fixture.store, seats, join("s2")));

				expect(appended.map(({ tags }) => tags)).toEqual([
					["course:c1", "student:s2"],
				]);

				expect(await outcome(decide(fixture.store, seats, join("s3")))).toBe(
					"CourseFull",
				);
			});

			it("fails when the query's events change between the read and the append", async () => {
				await append([A(1, "course:c1")]);

				// Someone else takes the last seat while this decision is made.
				const racing = (state: { seats: number; taken: number }) =>
					Effect.andThen(
						fixture.store.appendIf([B(1, "course:c1", "student:s9")]),
						join("s1")(state),
					);

				expect(await outcome(decide(fixture.store, seats, racing))).toBe(
					"AppendConditionFailed",
				);
			});

			it("appends nothing when the decision is to do nothing", async () => {
				const nothing = await run(
					decide(fixture.store, seats, () => Effect.succeed([])),
				);

				expect(nothing).toEqual([]);
				expect(await shown(queryAll)).toEqual([]);
			});
		});
	});
}
