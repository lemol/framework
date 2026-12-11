import { Effect, Result, Schema, SchemaAST } from "effect";
import type { Tagged } from "./event";
import type { Policy, PolicyFinding } from "./policy";
import type { EventSource } from "./projection";
import {
	type CategoryRetentionRules,
	type RetentionRule,
	RetentionRuleError,
	resolveRetentionRule,
	validateCategoryRetentionRules,
	validateSourceRetention,
} from "./retention";

export const personalAnnotationKey = "@lemol/framework/core/personal" as const;
export const notPersonalAnnotationKey =
	"@lemol/framework/core/not-personal" as const;

export const knownPersonalCategories = [
	"name",
	"contact",
	"address",
	"identifier",
	"financial",
	"health",
	"biometric",
	"location",
	"free-text",
	"card-number",
] as const;

export type KnownPersonalCategory = (typeof knownPersonalCategories)[number];

/** Built-in GDPR Art. 9 special categories. */
export const specialPersonalCategories = ["health", "biometric"] as const;

export type SpecialPersonalCategory =
	(typeof specialPersonalCategories)[number];

/** A custom application-defined category, explicitly classified as special or not. */
export interface CustomPersonalCategory {
	readonly name: string;
	readonly special: boolean;
}

/** A known category or a named, explicitly classified application category. */
export type PersonalCategory = KnownPersonalCategory | CustomPersonalCategory;

/** Normalized category name and GDPR Art. 9 special-category classification. */
export interface ClassifiedPersonalCategory {
	readonly name: string;
	readonly special: boolean;
}

/** Marks a personal field or source as belonging to the aggregate itself. */
export interface AggregateSubject {
	readonly _tag: "Aggregate";
}

/** Explicit subject value meaning the aggregate itself, distinct from any field name. */
export const aggregateSubject: AggregateSubject = Object.freeze({
	_tag: "Aggregate",
});

/**
 * Either the name of a field on the same event holding the subject's id, or
 * the aggregate itself. The id it resolves to is stored in the clear for
 * good — in the subject index, the `SubjectForgotten` marker's stream and the
 * erasure ledger — so it must be opaque: a generated id, never an email
 * address or a name.
 */
export type PersonalSubject = string | AggregateSubject;

export interface PersonalOptions<A> {
	readonly category: PersonalCategory;
	readonly subject?: PersonalSubject | undefined;
	readonly erased: A;
	readonly label?: string | undefined;
}

const knownCategorySet: ReadonlySet<string> = new Set(knownPersonalCategories);

const specialCategorySet: ReadonlySet<string> = new Set(
	specialPersonalCategories,
);

/** Whether a subject refers to the aggregate itself rather than a field name. */
export const isAggregateSubject = (
	subject: PersonalSubject,
): subject is AggregateSubject =>
	typeof subject !== "string" && subject._tag === "Aggregate";

/** Classify a category into its name and whether it is GDPR Art. 9 special. */
export const classifyPersonalCategory = (
	category: PersonalCategory,
): ClassifiedPersonalCategory => {
	if (typeof category === "string") {
		return {
			name: category,
			special: specialCategorySet.has(category),
		};
	}

	if (knownCategorySet.has(category.name)) {
		return {
			name: category.name,
			special: specialCategorySet.has(category.name),
		};
	}

	return {
		name: category.name,
		special: category.special,
	};
};

/** Whether a category is a GDPR Art. 9 special category. */
export const isSpecialPersonalCategory = (
	category: PersonalCategory,
): boolean => classifyPersonalCategory(category).special;

/** Resolve a declaration's label, defaulting to the field's name when omitted. */
export const resolvePersonalLabel = (
	options: Pick<PersonalOptions<unknown>, "label">,
	fieldName: string,
): string => options.label ?? fieldName;

declare module "effect/Schema" {
	namespace Annotations {
		interface Annotations {
			readonly "@lemol/framework/core/not-personal"?: true | undefined;
			readonly "@lemol/framework/core/personal"?:
				| PersonalOptions<unknown>
				| undefined;
		}
	}
}

/** Record an explicit decision that a field is not personal data. */
export const notPersonal = <S extends Schema.Top>(schema: S): S["Rebuild"] =>
	schema.annotate({ [notPersonalAnnotationKey]: true });

type RejectBuiltInCustomCategory<C extends PersonalCategory> = C extends {
	readonly name: KnownPersonalCategory;
}
	? never
	: C;

/** Declare personal data without changing the schema's encoding. */
export function personal<
	S extends Schema.Top,
	const C extends PersonalCategory = PersonalCategory,
>(
	schema: S,
	options: PersonalOptions<S["Type"]> & {
		readonly category: C & RejectBuiltInCustomCategory<C>;
	},
): S["Rebuild"] {
	if (
		typeof options.category === "object" &&
		options.category !== null &&
		knownCategorySet.has(options.category.name)
	) {
		throw new RangeError(
			`Personal category "${options.category.name}" is a built-in category; pass "${options.category.name}" directly instead of a custom category object`,
		);
	}

	const category: PersonalCategory =
		typeof options.category === "string"
			? options.category
			: Object.freeze({
					name: options.category.name,
					special: options.category.special,
				});

	const annotation: PersonalOptions<S["Type"]> = Object.freeze({
		category,
		erased: options.erased,
		...(options.subject !== undefined
			? {
					subject: isAggregateSubject(options.subject)
						? aggregateSubject
						: options.subject,
				}
			: {}),
		...(options.label !== undefined ? { label: options.label } : {}),
	});

	return schema.annotate({ [personalAnnotationKey]: annotation });
}

/** One declared personal field found by walking a codec. */
export interface PersonalField {
	readonly event: string;
	readonly path: string;
	readonly category: string;
	readonly special: boolean;
	readonly subject: PersonalSubject;
	readonly erased: unknown;
	readonly label: string;
}

/**
 * A declared field with the schema it was declared on, as a protection reads
 * it: the schema encodes the field's erased value the way the codec encodes
 * the field.
 */
export interface DeclaredPersonalField extends PersonalField {
	readonly schema: Schema.Top;
	/**
	 * The path of the nearest node above the field whose encoding transforms
	 * it — a key rename, a value stored as a JSON string — when there is one.
	 * The field's path then names its place in the decoded value only, not in
	 * the encoded one.
	 */
	readonly transformedAt: string | undefined;
}

/** What personalFields needs from a source: the subject it states. */
export interface PersonalFieldsOptions {
	readonly subject?: PersonalSubject | undefined;
}

/**
 * What the walker refuses, naming the event and the field path. A source
 * states its subject once; a field states its own only when it is about
 * someone else.
 */
export class PersonalDeclarationError extends Error {
	readonly _tag = "PersonalDeclarationError" as const;
	readonly event: string;
	readonly path: string;

	constructor(event: string, path: string, reason: string) {
		super(
			`invalid personal data declaration for event "${event}" at "${path}": ${reason}`,
		);

		this.name = "PersonalDeclarationError";
		this.event = event;
		this.path = path;
	}
}

interface WalkState {
	readonly event: string;
	readonly hasEvent: boolean;
	readonly eventFields: ReadonlySet<string>;
	readonly sourceSubject: PersonalSubject | undefined;
	readonly inDeclared: boolean;
	readonly outerPath: string;
	readonly transformedAt: string | undefined;
	readonly ancestors: Set<SchemaAST.AST>;
}

const checkAnnotationsOf = (
	check: unknown,
): Record<string, unknown> | undefined =>
	(check as { annotations?: unknown } | undefined)?.annotations as
		| Record<string, unknown>
		| undefined;

/**
 * Read an annotation wherever effect puts it: on the node, on the last check,
 * buried in an earlier check, and on the key.
 */
const readAnnotation = <A>(ast: SchemaAST.AST, key: string): A | undefined => {
	const fromCheck = SchemaAST.resolveAt<A>(key)(ast);

	if (fromCheck !== undefined) return fromCheck;

	if (ast.checks !== undefined) {
		for (let index = ast.checks.length - 1; index >= 0; index--) {
			const buried = checkAnnotationsOf(ast.checks[index])?.[key];

			if (buried !== undefined) return buried as A;
		}
	}

	const direct = (ast.annotations as Record<string, unknown> | undefined)?.[
		key
	];

	if (direct !== undefined) return direct as A;

	const keyed = ast.context?.annotations as unknown as
		| Record<string, unknown>
		| undefined;

	return keyed?.[key] as A | undefined;
};

const readDeclaration = (
	ast: SchemaAST.AST,
): PersonalOptions<unknown> | undefined =>
	readAnnotation<PersonalOptions<unknown>>(ast, personalAnnotationKey);

const literalTagOf = (ast: SchemaAST.AST): string | undefined => {
	if (ast._tag !== "Objects") return undefined;

	const tag = ast.propertySignatures.find((each) => each.name === "_tag");

	if (tag?.type._tag === "Literal" && typeof tag.type.literal === "string") {
		return tag.type.literal;
	}

	return undefined;
};

const topLevelFieldSetOf = (ast: SchemaAST.AST): ReadonlySet<string> => {
	if (ast._tag !== "Objects") return new Set();

	const names = ast.propertySignatures.map((each) => each.name);

	return new Set(
		names.filter((name): name is string => typeof name === "string"),
	);
};

const identifierOf = (ast: SchemaAST.AST): string =>
	SchemaAST.resolveIdentifier(ast) ?? "";

/** Escape a single segment so dotted keys never collide with nesting. */
const escapeSegment = (name: string): string =>
	name.replace(/\\/g, "\\\\").replace(/\./g, "\\.");

const joinPath = (path: string, name: string): string =>
	path === "" ? escapeSegment(name) : `${path}.${escapeSegment(name)}`;

/** Array elements share their field's path with an explicit marker. */
const arrayElementPath = (path: string): string => `${path}[]`;

/** Resolve suspended schemas, stopping on a self-referential cycle. */
const peekSuspend = (ast: SchemaAST.AST): SchemaAST.AST => {
	const resolving = new Set<SchemaAST.AST>();
	let current = ast;

	while (current._tag === "Suspend" && !resolving.has(current)) {
		resolving.add(current);
		current = current.thunk();
	}

	return current;
};

const declarationBeneath = (
	ast: SchemaAST.AST,
	ancestors: Set<SchemaAST.AST> = new Set(),
): boolean => {
	if (readDeclaration(ast) !== undefined) return true;

	switch (ast._tag) {
		case "Objects": {
			return (
				ast.propertySignatures.some((each) =>
					declarationBeneath(each.type, ancestors),
				) ||
				ast.indexSignatures.some(
					(each) =>
						declarationBeneath(each.type, ancestors) ||
						declarationBeneath(each.parameter, ancestors),
				)
			);
		}

		case "Arrays": {
			return (
				ast.elements.some((each) => declarationBeneath(each, ancestors)) ||
				ast.rest.some((each) => declarationBeneath(each, ancestors))
			);
		}

		case "Union": {
			return ast.types.some((each) => declarationBeneath(each, ancestors));
		}

		case "Suspend": {
			if (ancestors.has(ast)) return false;

			ancestors.add(ast);

			try {
				return declarationBeneath(ast.thunk(), ancestors);
			} finally {
				ancestors.delete(ast);
			}
		}

		case "Declaration": {
			return ast.typeParameters.some((each) =>
				declarationBeneath(each, ancestors),
			);
		}

		default: {
			return false;
		}
	}
};

const collectField = (
	ast: SchemaAST.AST,
	path: string,
	leaf: string,
	declaration: PersonalOptions<unknown>,
	state: WalkState,
	fields: Array<DeclaredPersonalField>,
): void => {
	const subject = declaration.subject ?? state.sourceSubject;

	if (subject === undefined) {
		throw new PersonalDeclarationError(
			state.event,
			path,
			"declared personal field names no subject and its source states none",
		);
	}

	if (!isAggregateSubject(subject) && !state.eventFields.has(subject)) {
		throw new PersonalDeclarationError(
			state.event,
			path,
			`declared subject "${subject}" names no field of the event`,
		);
	}

	const fieldSchema = Schema.make(SchemaAST.toType(ast)) as Schema.Codec<
		unknown,
		unknown
	>;

	const accepted = (() => {
		try {
			return Schema.decodeUnknownResult(fieldSchema)(declaration.erased);
		} catch {
			throw new PersonalDeclarationError(
				state.event,
				path,
				"declared erased value cannot be validated against the field schema",
			);
		}
	})();

	if (Result.isFailure(accepted)) {
		throw new PersonalDeclarationError(
			state.event,
			path,
			"declared erased value is rejected by the field schema",
		);
	}

	const classified = classifyPersonalCategory(declaration.category);

	fields.push({
		event: state.event,
		path,
		category: classified.name,
		special: classified.special,
		subject,
		erased: declaration.erased,
		label: resolvePersonalLabel(declaration, path === "" ? state.event : leaf),
		schema: Schema.make(ast),
		transformedAt: state.transformedAt,
	});
};

const walkChildren = (
	ast: SchemaAST.AST,
	path: string,
	leaf: string,
	state: WalkState,
	fields: Array<DeclaredPersonalField>,
): void => {
	switch (ast._tag) {
		case "Objects": {
			for (const signature of ast.propertySignatures) {
				const name = String(signature.name);
				const resolved = peekSuspend(signature.type);
				const tag = literalTagOf(resolved);
				const childState =
					tag !== undefined && !state.hasEvent
						? {
								...state,
								event: tag,
								hasEvent: true,
								eventFields: topLevelFieldSetOf(resolved),
							}
						: state;

				walkNode(
					signature.type,
					joinPath(path, name),
					name,
					childState,
					fields,
				);
			}

			for (const signature of ast.indexSignatures) {
				if (
					!declarationBeneath(signature.type) &&
					!declarationBeneath(signature.parameter)
				) {
					continue;
				}

				if (state.inDeclared) {
					throw new PersonalDeclarationError(
						state.event,
						path,
						`declared personal field is nested inside the declared container at "${state.outerPath}"`,
					);
				}

				throw new PersonalDeclarationError(
					state.event,
					path,
					"declared personal data inside a record cannot be addressed; declare the record itself",
				);
			}

			return;
		}

		case "Arrays": {
			ast.elements.forEach((element, index) => {
				walkNode(
					element,
					joinPath(path, String(index)),
					String(index),
					state,
					fields,
				);
			});

			for (const rest of ast.rest) {
				walkNode(rest, arrayElementPath(path), leaf, state, fields);
			}

			return;
		}

		case "Union": {
			for (const member of ast.types) {
				if (member._tag === "Undefined") {
					if (!declarationBeneath(member)) continue;

					walkNode(member, path, leaf, state, fields);

					continue;
				}

				const resolved = peekSuspend(member);
				const tag = literalTagOf(resolved);
				const childState =
					tag !== undefined && !state.hasEvent
						? {
								...state,
								event: tag,
								hasEvent: true,
								eventFields: topLevelFieldSetOf(resolved),
							}
						: state;

				walkNode(member, path, leaf, childState, fields);
			}

			return;
		}

		case "Suspend": {
			if (state.ancestors.has(ast)) {
				if (!declarationBeneath(ast.thunk())) return;

				throw new PersonalDeclarationError(
					state.event,
					path,
					"declared personal data inside a recursive schema cannot be addressed at a fixed path; declare a non-recursive field",
				);
			}

			state.ancestors.add(ast);

			try {
				walkNode(ast.thunk(), path, leaf, state, fields);
			} finally {
				state.ancestors.delete(ast);
			}

			return;
		}

		case "Declaration": {
			for (const parameter of ast.typeParameters) {
				if (!declarationBeneath(parameter)) continue;

				if (state.inDeclared) {
					throw new PersonalDeclarationError(
						state.event,
						path,
						`declared personal field is nested inside the declared container at "${state.outerPath}"`,
					);
				}

				throw new PersonalDeclarationError(
					state.event,
					path,
					"declared personal data inside an opaque schema cannot be addressed; declare the field itself",
				);
			}

			return;
		}

		default: {
			return;
		}
	}
};

const walkNode = (
	ast: SchemaAST.AST,
	path: string,
	leaf: string,
	state: WalkState,
	fields: Array<DeclaredPersonalField>,
): void => {
	const declaration = readDeclaration(ast);

	if (declaration === undefined) {
		const childState =
			ast.encoding !== undefined && state.transformedAt === undefined
				? { ...state, transformedAt: path }
				: state;

		walkChildren(ast, path, leaf, childState, fields);

		return;
	}

	if (state.inDeclared) {
		throw new PersonalDeclarationError(
			state.event,
			path,
			`declared personal field is nested inside the declared container at "${state.outerPath}"`,
		);
	}

	collectField(ast, path, leaf, declaration, state, fields);
	walkChildren(
		ast,
		path,
		leaf,
		{
			...state,
			inDeclared: true,
			outerPath: path,
		},
		fields,
	);
};

/**
 * Walk a codec and answer every declared personal field: event type, path,
 * category, special or not, subject, erased value, and label.
 *
 * The walk passes through structs, unions of tagged structs, arrays,
 * optional fields, nested structs, suspended schemas, and transformations,
 * reading the declaration wherever effect puts it: on the node, on the last
 * check, on the key, and on the type side of a transformation. A declared
 * container — an array, a record, or a nested struct — is one value and is
 * reported whole at its own path. Array element declarations report the
 * field's path with a `[]` marker, and dots in property names are escaped
 * so paths never collide. Declarations inside records, opaque schemas, or
 * recursive cycles cannot be addressed at a fixed path and are refused;
 * declare the container, or a non-recursive field.
 *
 * The source states its subject once through `options.subject`; a field
 * states its own only when it is about someone else. Every refusal names
 * the event type and the field path.
 */
export const personalFields = (
	codec: Schema.Top,
	options?: PersonalFieldsOptions | undefined,
): ReadonlyArray<PersonalField> =>
	declaredPersonalFields(codec, options).map(
		({ schema: _schema, transformedAt: _transformedAt, ...field }) => field,
	);

// What a codec declares does not change, and a store asks for it with every
// event it writes or tells: each codec is walked once per subject. A walk
// that refuses a declaration is not kept, so it refuses again.
const walked = new WeakMap<
	SchemaAST.AST,
	Map<PersonalSubject | undefined, ReadonlyArray<DeclaredPersonalField>>
>();

/** `personalFields`, with the schema each field was declared on. */
export const declaredPersonalFields = (
	codec: Schema.Top,
	options?: PersonalFieldsOptions | undefined,
): ReadonlyArray<DeclaredPersonalField> => {
	const known = walked.get(codec.ast)?.get(options?.subject);

	if (known !== undefined) return known;

	const fields = walkDeclared(codec, options);
	const bySubject = walked.get(codec.ast) ?? new Map();

	bySubject.set(options?.subject, fields);
	walked.set(codec.ast, bySubject);

	return fields;
};

const walkDeclared = (
	codec: Schema.Top,
	options?: PersonalFieldsOptions | undefined,
): ReadonlyArray<DeclaredPersonalField> => {
	const fields: Array<DeclaredPersonalField> = [];
	const root = codec.ast;
	const resolved = peekSuspend(root);
	const tag = literalTagOf(resolved);

	const state: WalkState = {
		event: tag ?? identifierOf(resolved),
		hasEvent: tag !== undefined,
		eventFields: topLevelFieldSetOf(resolved),
		sourceSubject: options?.subject,
		inDeclared: false,
		outerPath: "",
		transformedAt: undefined,
		ancestors: new Set<SchemaAST.AST>(),
	};

	walkNode(root, "", "", state, fields);

	return fields;
};

/** A field that could hold free text or an identifier and states no decision. */
export interface UndeclaredField {
	readonly event: string;
	readonly path: string;
}

const jsonRepresentations: ReadonlySet<string> = new Set([
	"effect/schema/Json",
	"effect/schema/MutableJson",
]);

const isUnknownJson = (ast: SchemaAST.AST): boolean => {
	if (ast._tag !== "Declaration") return false;

	const representation = (
		ast.annotations as { representation?: { id?: unknown } } | undefined
	)?.representation;

	return (
		typeof representation?.id === "string" &&
		jsonRepresentations.has(representation.id)
	);
};

interface UndeclaredState {
	readonly event: string;
	readonly hasEvent: boolean;
	readonly ancestors: Set<SchemaAST.AST>;
}

const undeclaredTagOf = (
	ast: SchemaAST.AST,
	seen = new Set<SchemaAST.AST>(),
): string | undefined => {
	if (seen.has(ast)) return undefined;

	seen.add(ast);

	if (ast._tag === "Suspend") return undeclaredTagOf(ast.thunk(), seen);

	if (ast._tag === "Declaration") {
		for (const parameter of ast.typeParameters) {
			const tag = undeclaredTagOf(parameter, seen);

			if (tag !== undefined) return tag;
		}
	}

	return literalTagOf(ast);
};

const eventStateOf = (
	ast: SchemaAST.AST,
	state: UndeclaredState,
): UndeclaredState => {
	if (state.hasEvent) return state;

	const tag = undeclaredTagOf(ast);

	return tag === undefined ? state : { ...state, event: tag, hasEvent: true };
};

/**
 * A segment of an undeclared field's path: escaped as `joinPath` escapes it,
 * and an opening bracket escaped as well, so a property named `tags[]` is
 * `tags\[]` and never the elements of `tags`. An empty name is `\""`.
 * Ordinary names read the same as in `personalFields`.
 */
const joinUndeclaredPath = (path: string, name: string): string => {
	const segment =
		name === "" ? '\\""' : escapeSegment(name).replace(/\[/g, "\\[");

	return path === "" ? segment : `${path}.${segment}`;
};

const walkUndeclared = (
	ast: SchemaAST.AST,
	path: string,
	state: UndeclaredState,
	found: Array<UndeclaredField>,
): void => {
	if (
		readDeclaration(ast) !== undefined ||
		readAnnotation<true>(ast, notPersonalAnnotationKey) !== undefined ||
		state.ancestors.has(ast)
	) {
		return;
	}

	const report = (): void => {
		found.push({ event: state.event, path });
	};

	state.ancestors.add(ast);

	try {
		switch (ast._tag) {
			case "String":
			case "TemplateLiteral":
			case "Unknown":
			case "Any":
			case "ObjectKeyword": {
				report();

				return;
			}

			case "Declaration": {
				if (isUnknownJson(ast)) {
					report();

					return;
				}

				for (const parameter of ast.typeParameters) {
					walkUndeclared(
						parameter,
						path,
						eventStateOf(parameter, state),
						found,
					);
				}

				return;
			}

			case "Objects": {
				if (ast.indexSignatures.length > 0) {
					report();
				}

				for (const signature of ast.propertySignatures) {
					walkUndeclared(
						signature.type,
						joinUndeclaredPath(path, String(signature.name)),
						eventStateOf(signature.type, state),
						found,
					);
				}

				return;
			}

			case "Arrays": {
				ast.elements.forEach((element, index) => {
					walkUndeclared(
						element,
						joinUndeclaredPath(path, String(index)),
						state,
						found,
					);
				});

				for (const rest of ast.rest) {
					walkUndeclared(rest, arrayElementPath(path), state, found);
				}

				return;
			}

			case "Union": {
				for (const member of ast.types) {
					walkUndeclared(member, path, eventStateOf(member, state), found);
				}

				return;
			}

			case "Suspend": {
				walkUndeclared(ast.thunk(), path, state, found);

				return;
			}

			default: {
				return;
			}
		}
	} finally {
		state.ancestors.delete(ast);
	}
};

/**
 * Walk a codec and answer every field that could hold free text or an
 * identifier — a string, a record, unknown JSON — and is declared neither
 * `personal(…)` nor `notPersonal(…)`. A declaration on a node covers
 * everything beneath it. The walk passes through what `personalFields`
 * passes through and names paths as it does, except that a literal `[` in a
 * property name is escaped so it cannot read as an array step (`"tags[]"`
 * is `tags\[]`, the elements of `tags` are `tags[]`), and an empty name
 * is `\""` instead of the root `""`; a field is reported
 * once, at the first path that reaches it, and a recursive schema is not
 * followed back into itself.
 */
export const undeclaredFields = (
	codec: Schema.Top,
): ReadonlyArray<UndeclaredField> => {
	const found: Array<UndeclaredField> = [];
	const resolved = peekSuspend(codec.ast);
	const tag = undeclaredTagOf(resolved);

	walkUndeclared(
		codec.ast,
		"",
		{
			event: tag ?? identifierOf(resolved),
			hasEvent: tag !== undefined,
			ancestors: new Set<SchemaAST.AST>(),
		},
		found,
	);

	const seen = new Set<string>();

	return found.filter((field) => {
		const key = JSON.stringify([field.event, field.path]);

		if (seen.has(key)) return false;

		seen.add(key);

		return true;
	});
};

/** A source whose personal data is described: an event source plus the subject it states once. */
export interface PersonalDataSource<
	Event extends Tagged,
> extends EventSource<Event> {
	readonly subject?: PersonalSubject | undefined;
	readonly snapshots?: { readonly codec: Schema.Top } | undefined;
}

/** One row of the record of processing: what a system holds, and whose it is. */
export interface PersonalDataEntry {
	readonly schema?: "snapshot" | undefined;
	readonly source: string;
	readonly event: string;
	readonly path: string;
	readonly category: string;
	readonly special: boolean;
	readonly subject: PersonalSubject;
	readonly retention?: RetentionRule | undefined;
	/**
	 * Given a policy: the protection the source is wired with, by name —
	 * `encrypted`, `kept-apart`, one of the application's own, `unnamed`
	 * for a transform or protection given no name, or `none`.
	 */
	readonly protection?: string | undefined;
	/** Given a policy: `met` when no check finds anything at this field. */
	readonly status?: "met" | "unmet" | undefined;
	/** Given a policy: what every check, the policy's own rules included, finds at this field. */
	readonly findings?: ReadonlyArray<PolicyFinding> | undefined;
}

/** Optional system-wide retention rules keyed by personal data category. */
export interface DescribePersonalDataOptions {
	readonly retention?: CategoryRetentionRules | undefined;
	/** Report each field's protection and its status against this policy. */
	readonly policy?: Policy | undefined;
}

const eventFieldsByTag = (
	codec: Schema.Top,
): ReadonlyMap<string, ReadonlySet<string>> => {
	const fields = new Map<string, ReadonlySet<string>>();
	const root = peekSuspend(codec.ast);

	if (root._tag === "Union") {
		for (const member of root.types) {
			const resolved = peekSuspend(member);
			const tag = literalTagOf(resolved);

			if (tag !== undefined) fields.set(tag, topLevelFieldSetOf(resolved));
		}

		return fields;
	}

	const tag = literalTagOf(root);

	if (tag !== undefined) {
		fields.set(tag, topLevelFieldSetOf(root));

		return fields;
	}

	if (root._tag === "Objects") fields.set("", topLevelFieldSetOf(root));

	return fields;
};

/**
 * Refuses a source that states its subject as a field's name when an event
 * declaring personal fields has no such field, naming the event and the
 * first declared path in it.
 */
export const checkSourceSubject = (
	source: PersonalDataSource<any>,
	fields: ReadonlyArray<PersonalField>,
): void => {
	if (typeof source.subject !== "string") return;

	const byTag = eventFieldsByTag(source.events);

	for (const event of new Set(fields.map((field) => field.event))) {
		const names = byTag.get(event);

		if (names !== undefined && !names.has(source.subject)) {
			const path = fields.find((field) => field.event === event)?.path ?? "";

			throw new PersonalDeclarationError(
				event,
				path,
				`declared source subject "${source.subject}" names no field of the event`,
			);
		}
	}
};

const unretainedWarnings = (
	sources: ReadonlyArray<PersonalDataSource<any>>,
	options?: DescribePersonalDataOptions | undefined,
): ReadonlyArray<string> => {
	validateCategoryRetentionRules(options?.retention);

	const warnings: Array<string> = [];

	for (const source of sources) {
		validateSourceRetention(source.retention);

		const fields = declaredPersonalFields(source.events, {
			subject: source.subject,
		});

		if (fields.length === 0) continue;

		const uncovered = new Set<string>();

		for (const field of fields) {
			const rule = resolveRetentionRule(
				source.retention,
				field.category,
				options?.retention,
			);

			if (rule === undefined) uncovered.add(field.category);
		}

		if (uncovered.size === 0) continue;

		const categories = [...uncovered].toSorted();

		const detail =
			source.retention === undefined && options?.retention === undefined
				? "has no retention rule"
				: `has no retention rule for categories: ${categories.join(", ")}`;

		warnings.push(
			`${source.aggregateType} declares personal fields and ${detail}`,
		);
	}

	return warnings;
};

/**
 * Logs one warning at start for each source that declares personal fields
 * without a retention rule covering them. Sources with no declared personal
 * fields are ignored. Fails with `RetentionRuleError` or
 * `PersonalDeclarationError` when a rule or declaration is refused.
 */
export const warnUnretainedSources = Effect.fnUntraced(function* (
	sources: ReadonlyArray<PersonalDataSource<any>>,
	options?: DescribePersonalDataOptions | undefined,
): Effect.fn.Return<void, RetentionRuleError | PersonalDeclarationError> {
	const warnings = yield* Effect.try({
		try: () => unretainedWarnings(sources, options),
		catch: (error): RetentionRuleError | PersonalDeclarationError => {
			if (
				error instanceof RetentionRuleError ||
				error instanceof PersonalDeclarationError
			) {
				return error;
			}

			throw error;
		},
	});

	for (const warning of warnings) {
		yield* Effect.logWarning(warning);
	}
});
