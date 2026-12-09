import type { Schema } from "effect";

/** A known category or a named, explicitly classified application category. */
export type PersonalCategory =
	| "name"
	| "contact"
	| "address"
	| "identifier"
	| "financial"
	| "health"
	| "biometric"
	| "location"
	| "free-text"
	| "card-number"
	| { readonly name: string; readonly special: boolean };

export interface PersonalOptions<A> {
	readonly category: PersonalCategory;
	readonly subject?: string | undefined;
	readonly erased: A;
	readonly label?: string | undefined;
}

declare module "effect/Schema" {
	namespace Annotations {
		interface Annotations {
			readonly "@lemol/framework/personal"?:
				| PersonalOptions<unknown>
				| undefined;
		}
	}
}

/** Declare personal data without changing the schema's encoding. */
export function personal<S extends Schema.Top>(
	schema: S,
	options: PersonalOptions<S["Type"]>,
): S["Rebuild"] {
	return schema.annotate({ "@lemol/framework/personal": options });
}
