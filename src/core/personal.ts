import type { Schema } from "effect";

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
