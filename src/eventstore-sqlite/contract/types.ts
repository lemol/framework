import type { SqliteAsyncDatabase } from "../index";

export interface EventStoreContractFixture {
	readonly db: SqliteAsyncDatabase;
	readonly teardown?: () => Promise<void> | void;
}

export type EventStoreDriverFactory = () =>
	| Promise<EventStoreContractFixture>
	| EventStoreContractFixture;
