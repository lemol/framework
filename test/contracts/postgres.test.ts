import { describe, expect, it } from "bun:test";
import {
	PgScheduledQueue,
	installPgQueues,
	installPgScheduledQueue,
	layerCommandWorkers,
	layerPartitionedProjector,
	layerPgQueues,
	layerPgScheduledCleanup,
	layerPgScheduledQueue,
	layerProcessManager,
	makeCommandQueue,
	makeOutbox,
	makePartitionedProjector,
	makePgScheduledTableSql,
	makeProcessManager,
	react,
	scheduledTableName,
} from "@lemol/framework/distributed-pg";
import {
	EventNotifications,
	installPgEventStore,
	layerPgDriver,
	makePgCheckpoints,
	makePgDriverClient,
	makePgEventStoreReader,
	makePgEventStoreSchemaSql,
	makePgRepository,
	startPosition,
	transactional,
} from "@lemol/framework/eventstore-pg";
import {
	layerPg as layerBunSql,
	makeBunSqlDriver,
} from "@lemol/framework/eventstore-pg/bun-sql";
import {
	layerEventNotifications,
	layerPg as layerEffectPg,
} from "@lemol/framework/eventstore-pg/effect-pg";
import {
	PgCommandBus,
	installPgCommandBus,
	layerPgIdempotencyCleanup,
	makePgCommandBusLayer,
	prunePgIdempotencyKeys,
} from "@lemol/framework/monolith-pg";
import {
	installPgSubscriptions,
	layerPgProjector,
	layerPgSubscription,
	makePgProjector,
	makePgSubscription,
	partitionName,
} from "@lemol/framework/utils-pg";

describe("@lemol/framework/eventstore-pg", () => {
	it("exports the store, its schema and the notification listener", () => {
		expect(typeof makePgRepository).toBe("function");
		expect(typeof makePgEventStoreReader).toBe("function");
		expect(typeof makePgCheckpoints).toBe("function");
		expect(typeof installPgEventStore).toBe("function");
		expect(typeof transactional).toBe("function");
		expect(EventNotifications).toBeDefined();
		expect(typeof layerPgDriver).toBe("function");
		expect(typeof makePgDriverClient).toBe("function");
		expect(startPosition).toEqual({ transactionId: 0n, globalSeq: 0 });
		expect(makePgEventStoreSchemaSql().join("\n")).toContain("CREATE TABLE");
	});
});

describe("@lemol/framework/eventstore-pg drivers", () => {
	it("export the same entry point from each driver's module", () => {
		expect(typeof layerEffectPg).toBe("function");
		expect(typeof layerEventNotifications).toBe("function");
		expect(typeof layerBunSql).toBe("function");
		expect(typeof makeBunSqlDriver).toBe("function");
	});
});

describe("@lemol/framework/monolith-pg", () => {
	it("exports the command bus and its housekeeping", () => {
		expect(typeof PgCommandBus).toBe("function");
		expect(typeof makePgCommandBusLayer).toBe("function");
		expect(typeof installPgCommandBus).toBe("function");
		expect(typeof layerPgIdempotencyCleanup).toBe("function");
		expect(typeof prunePgIdempotencyKeys).toBe("function");
	});
});

describe("@lemol/framework/utils-pg", () => {
	it("exports subscriptions and projectors", () => {
		expect(typeof makePgSubscription).toBe("function");
		expect(typeof layerPgSubscription).toBe("function");
		expect(typeof makePgProjector).toBe("function");
		expect(typeof layerPgProjector).toBe("function");
		expect(typeof installPgSubscriptions).toBe("function");
		expect(partitionName("orders", 2, 8)).toBe("orders#2/8");
	});
});

describe("@lemol/framework/distributed-pg", () => {
	it("exports queues, process managers and partitions", () => {
		expect(typeof installPgQueues).toBe("function");
		expect(typeof installPgScheduledQueue).toBe("function");
		expect(typeof layerPgQueues).toBe("function");
		expect(typeof layerPgScheduledQueue).toBe("function");
		expect(typeof layerPgScheduledCleanup).toBe("function");
		expect(PgScheduledQueue).toBeDefined();
		expect(scheduledTableName()).toBe("effect_queue_scheduled");
		expect(makePgScheduledTableSql().join("\n")).toContain("CREATE TABLE");
		expect(typeof makeOutbox).toBe("function");
		expect(typeof makeCommandQueue).toBe("function");
		expect(typeof layerCommandWorkers).toBe("function");
		expect(typeof react).toBe("function");
		expect(typeof makeProcessManager).toBe("function");
		expect(typeof layerProcessManager).toBe("function");
		expect(typeof makePartitionedProjector).toBe("function");
		expect(typeof layerPartitionedProjector).toBe("function");
	});
});
