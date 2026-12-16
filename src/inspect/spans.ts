import { SpanAttributes, Spans } from "@lemol/framework/core";
import { Cause, Exit, Layer, Predicate, Tracer } from "effect";
import type { RecordedSpan } from "./contract";
import { tagOf } from "./decisions";
import type { RecordableDispatch } from "./recording";

/** Collects the framework's spans as a run makes them. */
export interface SpanRecorder {
	/** Installs the tracer: provide it to whatever is to be recorded. */
	readonly layer: Layer.Layer<never>;
	/** Every span that has ended, in the order it started. */
	readonly spans: () => ReadonlyArray<RecordedSpan>;
	/**
	 * Each root dispatch as an entry: accepted, or refused with its error's
	 * tag — the one thing a recording holds that the log cannot, since a
	 * refusal stores nothing.
	 */
	readonly dispatches: () => ReadonlyArray<RecordableDispatch>;
	readonly clear: () => void;
}

type Scalar = string | number | boolean | null;

const scalar = (value: unknown): Scalar =>
	value === null ||
	Predicate.isString(value) ||
	Predicate.isBoolean(value) ||
	(Predicate.isNumber(value) && Number.isFinite(value))
		? (value as Scalar)
		: String(value);

const millis = (nanos: bigint): number => Number(nanos / 1000n) / 1000;

const parentOf = (span: Tracer.NativeSpan): Tracer.AnySpan | undefined =>
	span.parent._tag === "Some" ? span.parent.value : undefined;

const hasDispatchAbove = (span: Tracer.NativeSpan): boolean => {
	let current = parentOf(span);

	while (current?._tag === "Span") {
		if (current.name === Spans.dispatch) return true;

		current = current.parent._tag === "Some" ? current.parent.value : undefined;
	}

	return false;
};

/**
 * A tracer that keeps every span it is asked for, to be read afterwards. The
 * framework's stores already name their spans the same on every store
 * (`Spans`), so this needs no instrumentation of its own: provide its layer
 * and run.
 */
export const makeSpanRecorder = (): SpanRecorder => {
	const started: Array<Tracer.NativeSpan> = [];

	const layer = Layer.succeed(
		Tracer.Tracer,
		Tracer.make({
			span: (options) => {
				const span = new Tracer.NativeSpan(options);

				started.push(span);

				return span;
			},
		}),
	);

	const ended = () =>
		started.flatMap((span) =>
			span.status._tag === "Ended" ? [{ span, status: span.status }] : [],
		);

	const spans = (): ReadonlyArray<RecordedSpan> => {
		const all = ended();
		const origin = all[0]?.status.startTime ?? 0n;

		return all.map(({ span, status }) => {
			const parent = parentOf(span);

			return {
				kind: "span",
				id: span.spanId,
				...(parent !== undefined ? { parent: parent.spanId } : {}),
				trace: span.traceId,
				name: span.name,
				at: new Date(millis(status.startTime)).toISOString(),
				start: millis(status.startTime - origin),
				durationMs: millis(status.endTime - status.startTime),
				status: Exit.isSuccess(status.exit) ? "ok" : "error",
				attributes: Object.fromEntries(
					[...span.attributes].map(([key, value]) => [key, scalar(value)]),
				),
			};
		});
	};

	const dispatches = (): ReadonlyArray<RecordableDispatch> =>
		ended()
			.filter(
				({ span }) => span.name === Spans.dispatch && !hasDispatchAbove(span),
			)
			.map(({ span, status }): RecordableDispatch => {
				const command = String(
					span.attributes.get(SpanAttributes.command) ?? "command",
				);

				const correlationId = span.attributes.get(SpanAttributes.correlationId);

				const base = {
					kind: "dispatch" as const,
					id: span.spanId,
					at: new Date(millis(status.startTime)).toISOString(),
					command,
					...(Predicate.isString(correlationId) ? { correlationId } : {}),
					durationMs: millis(status.endTime - status.startTime),
				};

				if (Exit.isSuccess(status.exit)) {
					const stored = span.attributes.get(SpanAttributes.eventCount);

					return {
						...base,
						outcome: { status: "accepted", events: [] },
						...(Predicate.isNumber(stored) ? { stored } : {}),
					};
				}

				const error = Cause.squash(status.exit.cause);

				const message =
					Predicate.isObject(error) && Predicate.isString(error.message)
						? error.message
						: undefined;

				return {
					...base,
					outcome: {
						status: "refused",
						error: tagOf(error, "failed"),
						...(message !== undefined ? { message } : {}),
					},
				};
			});

	return {
		layer,
		spans,
		dispatches,
		clear: () => {
			started.length = 0;
		},
	};
};
