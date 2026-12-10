import {
	type EventMetadata,
	type PersonalDataSource,
	personal,
} from "@lemol/framework/core";
import { Schema } from "effect";

/**
 * A customer whose name and email are declared, and a referral that names a
 * second subject: the domain the encryption suites share.
 */
export const CustomerRegistered = Schema.TaggedStruct("CustomerRegistered", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", erased: "" }),
	email: personal(Schema.String, {
		category: "contact",
		erased: "erased@invalid.example",
	}),
	since: personal(Schema.Date, {
		category: "identifier",
		erased: new Date(0),
		label: "registeredAt",
	}),
});

export const EmailChanged = Schema.TaggedStruct("EmailChanged", {
	id: Schema.String,
	email: personal(Schema.String, {
		category: "contact",
		erased: "erased@invalid.example",
	}),
});

/** Names two subjects: the customer, and whoever referred them. */
export const CustomerReferred = Schema.TaggedStruct("CustomerReferred", {
	id: Schema.String,
	referrerId: Schema.String,
	note: personal(Schema.String, { category: "free-text", erased: "" }),
	referrerName: personal(Schema.String, {
		category: "name",
		erased: "",
		subject: "referrerId",
	}),
	comment: Schema.String,
});

export const CustomerDeactivated = Schema.TaggedStruct("CustomerDeactivated", {
	id: Schema.String,
});

export const CustomerEvent = Schema.Union([
	CustomerRegistered,
	EmailChanged,
	CustomerReferred,
	CustomerDeactivated,
]);

export type CustomerEvent = Schema.Schema.Type<typeof CustomerEvent>;

export const CustomerEventCodec: Schema.Codec<CustomerEvent, Schema.Json> =
	Schema.toCodecJson(CustomerEvent);

export interface Customer {
	readonly id: string;
	readonly name: string;
	readonly email: string;
	readonly referrerId?: string | undefined;
	/** The referrer's own data: sealed under their key, not the customer's. */
	readonly referrerName?: string | undefined;
	readonly active: boolean;
}

export const CustomerState: Schema.Codec<Customer, Schema.Json> =
	Schema.toCodecJson(
		Schema.Struct({
			id: Schema.String,
			name: personal(Schema.String, { category: "name", erased: "" }),
			email: personal(Schema.String, {
				category: "contact",
				erased: "erased@invalid.example",
			}),
			referrerId: Schema.optional(Schema.String),
			referrerName: Schema.optional(
				personal(Schema.String, {
					category: "name",
					erased: "",
					subject: "referrerId",
				}),
			),
			active: Schema.Boolean,
		}),
	);

export const initialCustomer = (id: string): Customer => ({
	id,
	name: "",
	email: "",
	active: false,
});

export const evolveCustomer = (
	state: Customer,
	event: CustomerEvent,
): Customer => {
	switch (event._tag) {
		case "CustomerRegistered":
			return { ...state, name: event.name, email: event.email, active: true };
		case "EmailChanged":
			return { ...state, email: event.email };
		case "CustomerReferred":
			return {
				...state,
				referrerId: event.referrerId,
				referrerName: event.referrerName,
			};
		case "CustomerDeactivated":
			return { ...state, active: false };
	}
};

export const customerSource = {
	aggregateType: "Customer",
	events: CustomerEventCodec,
	schemaVersion: 1,
	subject: "id",
} as const satisfies PersonalDataSource<CustomerEvent>;

export const registered = (
	id: string,
	name: string,
	email: string,
): CustomerEvent => ({
	_tag: "CustomerRegistered",
	id,
	name,
	email,
	since: new Date("2026-01-02T03:04:05.000Z"),
});

export const metadata: EventMetadata = {
	correlationId: "corr-1",
	causationId: "cause-1",
	actor: null,
};

/**
 * Version 2 renames `email` to `contactEmail`; an upcaster moves it. The
 * label stays `email`, so a value written at version 1 still reads.
 */
export const EmailChangedV2 = Schema.TaggedStruct("EmailChanged", {
	id: Schema.String,
	contactEmail: personal(Schema.String, {
		category: "contact",
		erased: "erased@invalid.example",
		label: "email",
	}),
});

export const CustomerEventV2 = Schema.Union([
	CustomerRegistered,
	EmailChangedV2,
	CustomerReferred,
	CustomerDeactivated,
]);

export type CustomerEventV2 = Schema.Schema.Type<typeof CustomerEventV2>;

export const CustomerEventV2Codec: Schema.Codec<CustomerEventV2, Schema.Json> =
	Schema.toCodecJson(CustomerEventV2);

const unchanged = { 1: (payload: Schema.Json): Schema.Json => payload };

export const customerUpcastersV2 = {
	CustomerRegistered: unchanged,
	CustomerReferred: unchanged,
	CustomerDeactivated: unchanged,
	EmailChanged: {
		1: (payload: Schema.Json): Schema.Json => {
			const { email, ...rest } = payload as {
				readonly email: Schema.Json;
			} & Record<string, Schema.Json>;

			return { ...rest, contactEmail: email };
		},
	},
};

/**
 * The customer's events as an app wrote them before it declared anything:
 * the same shapes, with no field marked personal. A node still running it
 * writes in the clear and indexes nothing.
 */
export const CustomerEventUndeclared = Schema.Union([
	Schema.TaggedStruct("CustomerRegistered", {
		id: Schema.String,
		name: Schema.String,
		email: Schema.String,
		since: Schema.Date,
	}),
	Schema.TaggedStruct("EmailChanged", {
		id: Schema.String,
		email: Schema.String,
	}),
	Schema.TaggedStruct("CustomerReferred", {
		id: Schema.String,
		referrerId: Schema.String,
		note: Schema.String,
		referrerName: Schema.String,
		comment: Schema.String,
	}),
	CustomerDeactivated,
]);

export const CustomerEventUndeclaredCodec: Schema.Codec<
	CustomerEvent,
	Schema.Json
> = Schema.toCodecJson(CustomerEventUndeclared) as never;
