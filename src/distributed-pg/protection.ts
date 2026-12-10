import {
	type DataError,
	type PayloadContext,
	type Protection,
	type SubjectForgotten,
	declaredPersonalFields,
	isAggregateSubject,
	isForgotten,
	readablePayload,
	readingAs,
	subjectForgotten,
} from "@lemol/framework/core";
import {
	KeptValues,
	isKeptApartProtection,
	messageOwner,
} from "@lemol/framework/privacy";
import { Effect, Predicate, type Schema } from "effect";

/**
 * A message's declared fields, protected the way an event's are: sealed by
 * the protection before the message is stored, opened before it is
 * delivered. The payload context names the queue as the aggregate type and
 * the message's id as both its aggregate and its event, so a sealed value
 * cannot be moved to another message.
 *
 * @module distributed-pg/protection
 */

/** The part of a stored message the declarations are about, and where it goes. */
export interface MessagePart {
	readonly schema: Schema.Top;
	readonly read: (message: Schema.Json) => Schema.Json;
	readonly write: (message: Schema.Json, part: Schema.Json) => Schema.Json;
}

export const wholeMessage = (schema: Schema.Top): MessagePart => ({
	schema,
	read: (message) => message,
	write: (_message, part) => part,
});

export interface SealedMessage {
	readonly element: Schema.Json;
	/** Whose declared data the message holds, for the subject index. */
	readonly subjects: ReadonlyArray<string>;
}

export interface OpenedMessage {
	/** The message in the clear, or with erased values where a key is gone. */
	readonly payload: Schema.Json | undefined;
	/** Whether a subject of the message is forgotten. */
	readonly forgotten: boolean;
}

export interface MessageSealer {
	readonly remove: (id: string) => Effect.Effect<void, DataError>;
	readonly seal: (
		message: Schema.Json,
		id: string,
	) => Effect.Effect<SealedMessage, DataError>;
	readonly open: (
		element: Schema.Json,
		id: string,
	) => Effect.Effect<OpenedMessage, DataError>;
}

/** What a message of a forgotten subject answers: it is not delivered. */
export const messageForgotten = (
	queue: string,
	id: string,
): SubjectForgotten => ({
	...subjectForgotten(queue, id, id),
	message: `Message ${id} of ${queue} belongs to a forgotten subject`,
});

const tagOf = (part: Schema.Json): string | undefined => {
	const tag = Predicate.isObject(part)
		? (part as { readonly _tag?: unknown })._tag
		: undefined;

	return typeof tag === "string" ? tag : undefined;
};

/**
 * Binds `protect` to a queue's messages, refusing what it cannot stand
 * behind: a declared field whose subject is not a field of the message — a
 * message has no aggregate to fall back on.
 */
export const bindMessageProtection = <R>(
	queue: string,
	protect: Protection<R>,
	part: MessagePart,
): Effect.Effect<MessageSealer, never, R> =>
	Effect.suspend(() => {
		const fields = declaredPersonalFields(part.schema, {});

		for (const field of fields) {
			if (isAggregateSubject(field.subject)) {
				throw new Error(
					`${queue}: the declared field "${field.path}" of "${field.event}" names the aggregate as its subject, and a message has none: name the field that holds the subject's id`,
				);
			}
		}

		const bound = protect.bind({ aggregateType: queue, events: part.schema });

		const contextOf = (payload: Schema.Json, id: string): PayloadContext => ({
			kind: "event",
			aggregateType: queue,
			aggregateId: id,
			eventType: tagOf(payload) ?? queue,
			schemaVersion: 1,
			eventId: isKeptApartProtection(protect) ? messageOwner(queue, id) : id,
		});

		const subjectsOf = (payload: Schema.Json): ReadonlyArray<string> => {
			const tag = tagOf(payload);
			const subjects = new Set<string>();

			for (const field of fields) {
				if (tag !== undefined && field.event !== tag) continue;

				const subject = Predicate.isObject(payload)
					? (payload as Record<string, unknown>)[field.subject as string]
					: undefined;

				if (typeof subject === "string" && subject !== "") {
					subjects.add(subject);
				}
			}

			return [...subjects];
		};

		return Effect.gen(function* () {
			const transform = yield* bound.transform;
			const values = isKeptApartProtection(protect)
				? yield* Effect.serviceOption(KeptValues)
				: undefined;

			return {
				remove: (id) =>
					values !== undefined && values._tag === "Some"
						? values.value.replace(messageOwner(queue, id), [])
						: Effect.void,
				seal: (message, id) =>
					Effect.gen(function* () {
						const payload = part.read(message);
						const encoded = yield* transform.encode(
							payload,
							contextOf(payload, id),
						);

						if (isForgotten(encoded)) {
							return yield* Effect.fail(messageForgotten(queue, id));
						}

						return {
							element: part.write(message, encoded),
							subjects: subjectsOf(payload),
						};
					}),
				// Opened for delivery: the system reading on behalf of the
				// command, as a dispatch does.
				open: (element, id) =>
					Effect.gen(function* () {
						const payload = part.read(element);
						const decoded = yield* readingAs("dispatch")(
							transform.decode(payload, contextOf(payload, id)),
						);

						const readable = readablePayload(decoded);

						if (readable === undefined) {
							return { payload: undefined, forgotten: true };
						}

						return {
							payload: part.write(element, readable.payload),
							forgotten: readable.erased.length > 0,
						};
					}),
			} satisfies MessageSealer;
		});
	});
