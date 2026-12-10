import {
	type PersonalSubject,
	isAggregateSubject,
	notPersonalAnnotationKey,
	personalFields,
} from "@lemol/framework/core";
import { type Schema, SchemaAST } from "effect";
import type { FieldDescription } from "./contract";

/** How deep a schema is flattened before a field is written as `{…}`. */
const MAX_DEPTH = 6;

const peel = (ast: SchemaAST.AST): SchemaAST.AST => {
	const seen = new Set<SchemaAST.AST>();
	let current = ast;

	while (current._tag === "Suspend" && !seen.has(current)) {
		seen.add(current);
		current = current.thunk();
	}

	return current;
};

const tagOf = (ast: SchemaAST.AST): string | undefined => {
	if (ast._tag !== "Objects") return undefined;

	const tag = ast.propertySignatures.find((each) => each.name === "_tag");

	return tag?.type._tag === "Literal" && typeof tag.type.literal === "string"
		? tag.type.literal
		: undefined;
};

const literalText = (literal: unknown): string =>
	typeof literal === "bigint" ? `${literal}n` : JSON.stringify(literal);

const unique = (values: ReadonlyArray<string>): ReadonlyArray<string> => [
	...new Set(values),
];

/** A type as TypeScript would write it, short enough for one table cell. */
export const typeText = (input: SchemaAST.AST, depth = 0): string => {
	const ast = peel(input);

	if (depth > 3) return "…";

	switch (ast._tag) {
		case "String":
		case "TemplateLiteral":
			return "string";
		case "Number":
			return "number";
		case "Boolean":
			return "boolean";
		case "BigInt":
			return "bigint";
		case "Null":
			return "null";
		case "Undefined":
			return "undefined";
		case "Void":
			return "void";
		case "Never":
			return "never";
		case "Any":
			return "any";
		case "Unknown":
			return "unknown";
		case "ObjectKeyword":
			return "object";
		case "Symbol":
		case "UniqueSymbol":
			return "symbol";
		case "Enum":
			return "enum";
		case "Literal":
			return literalText(ast.literal);
		case "Union":
			return unique(ast.types.map((each) => typeText(each, depth + 1))).join(
				" | ",
			);
		case "Arrays": {
			if (ast.elements.length === 0 && ast.rest.length === 1) {
				const element = typeText(ast.rest[0]!, depth + 1);

				return element.includes(" ") ? `Array<${element}>` : `${element}[]`;
			}

			return `[${[...ast.elements, ...ast.rest].map((each) => typeText(each, depth + 1)).join(", ")}]`;
		}
		case "Objects": {
			if (
				ast.propertySignatures.length === 0 &&
				ast.indexSignatures.length > 0
			) {
				return `Record<string, ${typeText(ast.indexSignatures[0]!.type, depth + 1)}>`;
			}

			return tagOf(ast) ?? "{…}";
		}
		case "Declaration":
			return SchemaAST.resolveIdentifier(ast) ?? "unknown";
		default:
			return "unknown";
	}
};

const annotationOf = (ast: SchemaAST.AST, key: string): unknown => {
	const resolved = SchemaAST.resolveAt<unknown>(key)(ast);

	if (resolved !== undefined) return resolved;

	const direct = (ast.annotations as Record<string, unknown> | undefined)?.[
		key
	];

	if (direct !== undefined) return direct;

	return (
		ast.context?.annotations as unknown as Record<string, unknown> | undefined
	)?.[key];
};

const escapeSegment = (name: string): string =>
	name.replace(/\\/g, "\\\\").replace(/\./g, "\\.");

const joinPath = (path: string, name: string): string =>
	path === "" ? escapeSegment(name) : `${path}.${escapeSegment(name)}`;

const walk = (
	input: SchemaAST.AST,
	path: string,
	optional: boolean,
	depth: number,
	ancestors: ReadonlySet<SchemaAST.AST>,
	stops: ReadonlySet<string>,
	found: Array<FieldDescription>,
): void => {
	const ast = peel(input);
	const notPersonal = annotationOf(input, notPersonalAnnotationKey) === true;

	const leaf = (): void => {
		found.push({
			path,
			type: typeText(ast),
			optional,
			...(notPersonal ? { notPersonal: true } : {}),
		});
	};

	if (depth >= MAX_DEPTH || ancestors.has(ast) || stops.has(path)) {
		leaf();

		return;
	}

	const below = new Set(ancestors).add(ast);

	if (ast._tag === "Objects" && ast.propertySignatures.length > 0) {
		for (const property of ast.propertySignatures) {
			if (typeof property.name !== "string" || property.name === "_tag") {
				continue;
			}

			walk(
				property.type,
				joinPath(path, property.name),
				SchemaAST.isOptional(property.type),
				depth + 1,
				below,
				stops,
				found,
			);
		}

		return;
	}

	if (
		ast._tag === "Arrays" &&
		ast.elements.length === 0 &&
		ast.rest.length === 1
	) {
		const element = peel(ast.rest[0]!);

		if (element._tag === "Objects" && element.propertySignatures.length > 0) {
			walk(element, `${path}[]`, optional, depth + 1, below, stops, found);

			return;
		}
	}

	leaf();
};

/**
 * The leaves of one struct, without its `_tag`. A path in `stops` is a leaf
 * whatever it holds: a field declared personal as a whole is one row.
 */
export const fieldsOf = (
	ast: SchemaAST.AST,
	stops: ReadonlySet<string> = new Set(),
): ReadonlyArray<FieldDescription> => {
	const found: Array<FieldDescription> = [];

	walk(ast, "", false, 0, new Set(), stops, found);

	return found.filter((field) => field.path !== "");
};

/** Each tagged member of a codec, by its tag: an event source's events. */
export const membersOf = (
	codec: Schema.Top,
): ReadonlyArray<{ readonly type: string; readonly ast: SchemaAST.AST }> => {
	const root = peel(codec.ast);
	const members = root._tag === "Union" ? root.types.map(peel) : [root];

	return members.flatMap((member) => {
		const type = tagOf(member);

		return type === undefined ? [] : [{ type, ast: member }];
	});
};

/** The subject as the contract writes it: a field's name, or `"aggregate"`. */
export const subjectText = (subject: PersonalSubject): string =>
	isAggregateSubject(subject) ? "aggregate" : subject;

/**
 * An event source's events with their fields, the declared personal ones
 * marked as `personalFields` reads them.
 */
export const describeEvents = (
	codec: Schema.Top,
	subject: PersonalSubject | undefined,
): ReadonlyArray<{
	readonly type: string;
	readonly fields: ReadonlyArray<FieldDescription>;
}> => {
	const personal = new Map(
		personalFields(codec, { subject }).map((field) => [
			`${field.event}\u0000${field.path}`,
			field,
		]),
	);

	const stops = (event: string): ReadonlySet<string> =>
		new Set(
			[...personal.values()]
				.filter((field) => field.event === event)
				.map((field) => field.path),
		);

	return membersOf(codec).map((member) => ({
		type: member.type,
		fields: fieldsOf(member.ast, stops(member.type)).map((field) => {
			const declared = personal.get(`${member.type}\u0000${field.path}`);

			return declared === undefined
				? field
				: {
						...field,
						personal: {
							category: declared.category,
							special: declared.special,
							subject: subjectText(declared.subject),
						},
					};
		}),
	}));
};
