import { Result, Schema, SchemaAST } from "effect";

export const personalAnnotationKey = "@lemol/framework/core/personal" as const;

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

/** Either the name of a field on the same event holding the subject's id, or the aggregate itself. */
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
			readonly "@lemol/framework/core/personal"?:
				| PersonalOptions<unknown>
				| undefined;
		}
	}
}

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
	readonly eventFields: ReadonlyArray<string>;
	readonly sourceSubject: PersonalSubject | undefined;
	readonly inDeclared: boolean;
	readonly outerPath: string;
	readonly seen: Set<SchemaAST.AST>;
}

const checkAnnotationsOf = (
	check: unknown,
): Record<string, PersonalOptions<unknown> | undefined> | undefined =>
	(check as { annotations?: unknown } | undefined)?.annotations as
		| Record<string, PersonalOptions<unknown> | undefined>
		| undefined;

const readDeclaration = (
	ast: SchemaAST.AST,
): PersonalOptions<unknown> | undefined => {
	const fromCheck = SchemaAST.resolveAt<PersonalOptions<unknown>>(
		personalAnnotationKey,
	)(ast);

	if (fromCheck !== undefined) return fromCheck;

	if (ast.checks !== undefined) {
		for (let index = ast.checks.length - 1; index >= 0; index--) {
			const buried = checkAnnotationsOf(ast.checks[index])?.[
				personalAnnotationKey
			];

			if (buried !== undefined) return buried;
		}
	}

	const direct = ast.annotations?.[personalAnnotationKey];

	if (direct !== undefined) return direct;

	const keyed = ast.context?.annotations as unknown as
		| Record<string, PersonalOptions<unknown> | undefined>
		| undefined;

	return keyed?.[personalAnnotationKey];
};

const literalTagOf = (ast: SchemaAST.AST): string | undefined => {
	if (ast._tag !== "Objects") return undefined;

	const tag = ast.propertySignatures.find((each) => each.name === "_tag");

	if (tag?.type._tag === "Literal" && typeof tag.type.literal === "string") {
		return tag.type.literal;
	}

	return undefined;
};

const topLevelFieldsOf = (ast: SchemaAST.AST): ReadonlyArray<string> => {
	if (ast._tag !== "Objects") return [];

	return ast.propertySignatures.map((each) => String(each.name));
};

const identifierOf = (ast: SchemaAST.AST): string =>
	SchemaAST.resolveIdentifier(ast) ?? "";

const joinPath = (path: string, name: string): string =>
	path === "" ? name : `${path}.${name}`;

const lastSegmentOf = (path: string): string =>
	path.slice(path.lastIndexOf(".") + 1);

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
	seen: Set<SchemaAST.AST>,
): boolean => {
	if (readDeclaration(ast) !== undefined) return true;

	switch (ast._tag) {
		case "Objects": {
			return (
				ast.propertySignatures.some((each) =>
					declarationBeneath(each.type, seen),
				) ||
				ast.indexSignatures.some((each) => declarationBeneath(each.type, seen))
			);
		}

		case "Arrays": {
			return (
				ast.elements.some((each) => declarationBeneath(each, seen)) ||
				ast.rest.some((each) => declarationBeneath(each, seen))
			);
		}

		case "Union": {
			return ast.types.some((each) => declarationBeneath(each, seen));
		}

		case "Suspend": {
			if (seen.has(ast)) return false;

			seen.add(ast);

			return declarationBeneath(ast.thunk(), seen);
		}

		case "Declaration": {
			return ast.typeParameters.some((each) => declarationBeneath(each, seen));
		}

		default: {
			return false;
		}
	}
};

const collectField = (
	ast: SchemaAST.AST,
	path: string,
	declaration: PersonalOptions<unknown>,
	state: WalkState,
	fields: Array<PersonalField>,
): void => {
	const subject = declaration.subject ?? state.sourceSubject;

	if (subject === undefined) {
		throw new PersonalDeclarationError(
			state.event,
			path,
			"declared personal field names no subject and its source states none",
		);
	}

	if (!isAggregateSubject(subject) && !state.eventFields.includes(subject)) {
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

	const accepted = Schema.decodeUnknownResult(fieldSchema)(declaration.erased);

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
		label: resolvePersonalLabel(
			declaration,
			path === "" ? state.event : lastSegmentOf(path),
		),
	});
};

const walkChildren = (
	ast: SchemaAST.AST,
	path: string,
	state: WalkState,
	fields: Array<PersonalField>,
): void => {
	switch (ast._tag) {
		case "Objects": {
			for (const signature of ast.propertySignatures) {
				walkNode(
					signature.type,
					joinPath(path, String(signature.name)),
					state,
					fields,
				);
			}

			for (const signature of ast.indexSignatures) {
				if (!declarationBeneath(signature.type, state.seen)) continue;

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
				walkNode(element, joinPath(path, String(index)), state, fields);
			});

			for (const rest of ast.rest) {
				walkNode(rest, path, state, fields);
			}

			return;
		}

		case "Union": {
			for (const member of ast.types) {
				if (member._tag === "Undefined") continue;

				const resolved = peekSuspend(member);
				const tag = literalTagOf(resolved);

				const adopts = tag !== undefined && state.event === "";

				walkNode(
					member,
					path,
					{
						...state,
						event: adopts && tag !== undefined ? tag : state.event,
						eventFields: adopts
							? topLevelFieldsOf(resolved)
							: state.eventFields,
					},
					fields,
				);
			}

			return;
		}

		case "Suspend": {
			if (state.seen.has(ast)) return;

			state.seen.add(ast);
			walkNode(ast.thunk(), path, state, fields);

			return;
		}

		case "Declaration": {
			for (const parameter of ast.typeParameters) {
				if (!declarationBeneath(parameter, state.seen)) continue;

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
	state: WalkState,
	fields: Array<PersonalField>,
): void => {
	const declaration = readDeclaration(ast);

	if (declaration === undefined) {
		walkChildren(ast, path, state, fields);

		return;
	}

	if (state.inDeclared) {
		throw new PersonalDeclarationError(
			state.event,
			path,
			`declared personal field is nested inside the declared container at "${state.outerPath}"`,
		);
	}

	collectField(ast, path, declaration, state, fields);
	walkChildren(
		ast,
		path,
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
 * reported whole at its own path. Declarations inside records or opaque
 * schemas cannot be addressed and are refused; declare the container.
 *
 * The source states its subject once through `options.subject`; a field
 * states its own only when it is about someone else. Every refusal names
 * the event type and the field path.
 */
export const personalFields = (
	codec: Schema.Top,
	options?: PersonalFieldsOptions | undefined,
): ReadonlyArray<PersonalField> => {
	const fields: Array<PersonalField> = [];
	const root = peekSuspend(codec.ast);

	const state: WalkState = {
		event: literalTagOf(root) ?? identifierOf(root),
		eventFields: topLevelFieldsOf(root),
		sourceSubject: options?.subject,
		inDeclared: false,
		outerPath: "",
		seen: new Set<SchemaAST.AST>(),
	};

	walkNode(root, "", state, fields);

	return fields;
};
