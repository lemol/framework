import { Callout } from "@lemol/ui/remix";
import type { RemixNode } from "remix/component";
import type { LoadedSystem } from "../../data.ts";
import type {
	ActionDescription,
	ActionForm,
	ActionOutcome,
	FieldDescription,
} from "../../inspect.ts";
import { to } from "../../links.ts";
import { chip, empty, payload } from "../kit.tsx";

/** What a form was sent and what came back, to draw where it was asked. */
export interface Asked {
	readonly action: string;
	/** The form's `_tag`, when the action has one form per tagged member. */
	readonly type?: string | undefined;
	/** The values as they were typed, to leave in the form. */
	readonly values: Readonly<Record<string, string>>;
	readonly outcome: ActionOutcome | { readonly status: "unreachable" };
}

/** A form the fields cannot draw: a nested or repeated value is typed as JSON. */
export const needsJson = (form: ActionForm): boolean =>
	form.fields.some(
		(field) => field.path.includes(".") || field.path.includes("["),
	);

/**
 * How a field is typed into a form, from its type as the description writes
 * it. What is neither text nor a number is typed as JSON, one field at a
 * time: a struct, a list, a union of structs.
 */
export const kindOf = (
	type: string,
): "text" | "number" | "boolean" | "json" => {
	if (type === "boolean") return "boolean";

	const parts = type.split(" | ");

	if (
		parts.every((part) => part === "number" || /^-?\d+(\.\d+)?$/.test(part))
	) {
		return "number";
	}

	return parts.some(
		(part) => part === "string" || part === "bigint" || part.startsWith('"'),
	)
		? "text"
		: "json";
};

/** The choices of a field whose type is a union of string literals. */
const choices = (type: string): ReadonlyArray<string> | undefined => {
	const parts = type.split(" | ");

	return parts.length > 1 &&
		parts.every((part) => part.startsWith('"') && part.endsWith('"'))
		? parts.map((part) => part.slice(1, -1))
		: undefined;
};

const control = (
	id: string,
	field: FieldDescription,
	value: string | undefined,
): RemixNode => {
	const options = choices(field.type);

	if (options !== undefined) {
		return (
			<select id={id} name={field.path} required={!field.optional}>
				{options.map((option) => (
					<option key={option} value={option} selected={option === value}>
						{option}
					</option>
				))}
			</select>
		);
	}

	if (field.type === "boolean") {
		return (
			<input
				id={id}
				name={field.path}
				type="checkbox"
				checked={value === "on"}
			/>
		);
	}

	const kind = kindOf(field.type);

	if (kind === "number") {
		return (
			<input
				id={id}
				name={field.path}
				type="number"
				step="any"
				required={!field.optional}
				autocomplete="off"
				value={value ?? ""}
			/>
		);
	}

	// A `bigint` is typed as its digits: a number input would round it.
	return (
		<>
			<input
				id={id}
				name={field.path}
				type="text"
				inputMode={field.type === "bigint" ? "numeric" : undefined}
				pattern={field.type === "bigint" ? "-?[0-9]+" : undefined}
				required={!field.optional}
				autocomplete="off"
				spellcheck={false}
				placeholder={kind === "json" ? "as JSON" : undefined}
				value={value ?? ""}
			/>
			{/* Shown once the reader has left the field wrong, and said in
			    words: a red edge alone tells nobody what to type. */}
			<span class="error-msg">
				{field.type === "bigint"
					? "Error: enter a whole number, in digits only."
					: kind === "json"
						? "Error: this is needed, as JSON."
						: "Error: this is needed."}
			</span>
		</>
	);
};

/** A string that is several lines is text to read, not a value on a line. */
const blocks = (result: unknown): ReadonlyArray<readonly [string, string]> =>
	typeof result === "object" && result !== null
		? Object.entries(result).flatMap(([key, value]) =>
				typeof value === "string" && value.includes("\n")
					? [[key, value] as const]
					: [],
			)
		: [];

const without = (result: unknown, keys: ReadonlyArray<string>): unknown =>
	typeof result === "object" && result !== null && !Array.isArray(result)
		? Object.fromEntries(
				Object.entries(result).filter(([key]) => !keys.includes(key)),
			)
		: result;

const answer = (system: LoadedSystem, asked: Asked): RemixNode => {
	const { outcome } = asked;

	if (outcome.status === "unreachable") {
		return (
			<div class="act-answer" role="status">
				{chip("warning", "unreachable")}
				<span>The system did not answer. Nothing is known of the action.</span>
			</div>
		);
	}

	if (outcome.status === "invalid") {
		return (
			<div class="act-answer" role="status">
				{chip("warning", "not sent")}
				<span>The input is not what the action asks for.</span>
				<pre class="payload">{outcome.message}</pre>
			</div>
		);
	}

	if (outcome.status === "refused") {
		return (
			<div class="act-answer" role="status">
				{chip("refusal", outcome.error)}
				<span>
					{outcome.dryRun
						? "It would be refused. Nothing was stored."
						: "Refused. Nothing was stored."}
				</span>
				{outcome.message === undefined ? null : (
					<pre class="payload">{outcome.message}</pre>
				)}
			</div>
		);
	}

	const texts = blocks(outcome.result);

	const rest = without(
		outcome.result,
		texts.map(([key]) => key),
	);

	return (
		<div class="act-answer" role="status">
			{chip("success", outcome.dryRun ? "would be done" : "done")}
			<span>
				{outcome.dryRun ? (
					"Nothing was stored."
				) : system.recordings[0] === undefined ? null : (
					<a href={to.log(system.slug, system.recordings[0].slug)}>
						See the log
					</a>
				)}
			</span>
			{rest === null ||
			(typeof rest === "object" && Object.keys(rest).length === 0)
				? null
				: payload(rest)}
			{texts.map(([key, text]) => (
				<figure class="act-text" key={key}>
					<figcaption>{key}</figcaption>
					<pre class="payload">{text}</pre>
				</figure>
			))}
		</div>
	);
};

const formOf = (
	system: LoadedSystem,
	action: ActionDescription,
	form: ActionForm,
	asked: Asked | undefined,
): RemixNode => {
	const mine =
		asked !== undefined &&
		asked.action === action.name &&
		asked.type === form.type
			? asked
			: undefined;

	const key = `${action.name}-${form.type ?? "it"}`;
	const json = needsJson(form);

	return (
		<li class="sheet act-card" id={key} key={key}>
			{/* The answer comes back as this page: the fragment brings the
			    reader to the card that asked. */}
			<form
				method="post"
				action={`${to.actRun(system.slug, action.name)}#${key}`}
			>
				{form.type === undefined ? null : (
					<>
						<input type="hidden" name="_type" value={form.type} />
						<p class="act-type">{chip("command", form.type)}</p>
					</>
				)}
				{json ? (
					<p class="field">
						<label for={`${key}-json`}>Input, as JSON</label>
						<textarea
							id={`${key}-json`}
							name="_json"
							rows={6}
							spellcheck={false}
							required
							value={mine?.values._json ?? ""}
						/>
						<span class="hint">
							{form.fields
								.map((field) => `${field.path}: ${field.type}`)
								.join(", ")}
						</span>
					</p>
				) : (
					form.fields.map((field) => (
						<p
							class={field.type === "boolean" ? "field is-check" : "field"}
							key={field.path}
						>
							<label for={`${key}-${field.path}`}>
								{field.path}
								<span class="hint">
									{field.type}
									{field.optional ? ", optional" : ""}
								</span>
							</label>
							{control(`${key}-${field.path}`, field, mine?.values[field.path])}
						</p>
					))
				)}
				<p class="act-buttons">
					<button class="btn" type="submit">
						{form.type === undefined ? action.label : `Dispatch ${form.type}`}
					</button>
					{action.dryRun ? (
						<button class="btn is-quiet" type="submit" name="_dry" value="1">
							Try, storing nothing
						</button>
					) : null}
				</p>
			</form>
			{mine === undefined ? null : answer(system, mine)}
		</li>
	);
};

/** What a running system lets an inspector do, each as a form of its fields. */
export const actPage = (system: LoadedSystem, asked?: Asked): RemixNode => {
	const actions = system.live?.actions ?? [];

	if (actions.length === 0) {
		return empty(
			"Nothing to do here",
			"This system offers no actions: it is read, and that is all.",
		);
	}

	return (
		<>
			<Callout
				tone="warning"
				title="These act on the system that is running"
				description="Each is an effect the system's own code wrote and runs through its own services. What is stored stays stored: offer them over a store that is thrown away."
			/>
			{actions.map((action) => (
				<section key={action.name}>
					<div class="sec-head">
						<h2>{action.label}</h2>
						<p>
							{action.about ?? ""}{" "}
							{action.changes ? null : chip("plain", "stores nothing")}
						</p>
					</div>
					<ul class="cards act-cards">
						{action.forms.map((form) => formOf(system, action, form, asked))}
					</ul>
				</section>
			))}
		</>
	);
};
