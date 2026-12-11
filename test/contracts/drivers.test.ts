import { describe, expect, it } from "bun:test";
import {
	installD1EventStore,
	layerD1,
	makeD1Database,
	makeD1EventStoreSchemaSql,
	makeD1LifecycleMigrationSql,
} from "@lemol/framework/eventstore-d1";
import {
	installDurableObjectEventStore,
	layerDurableObject,
	makeDurableObjectAsyncDatabase,
	makeDurableObjectDatabase,
	makeDurableObjectEventStoreSchemaSql,
} from "@lemol/framework/eventstore-do";
import {
	AsyncSQLiteEventStoreReader,
	AsyncSQLiteProjectionCheckpoints,
	sqliteUniqueViolation,
	uniqueConstraintOf,
} from "@lemol/framework/eventstore-sqlite";
import * as bunSqlite from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import * as nodeSqlite from "@lemol/framework/eventstore-sqlite/node-sqlite";
import * as sqlJs from "@lemol/framework/eventstore-sqlite/sql-js";
import {
	layerSqliteBatchProjector,
	makeSqliteBatchProjector,
} from "@lemol/framework/utils-sqlite";

describe("@lemol/framework/eventstore-sqlite drivers", () => {
	it("export the same entry point from each driver's module", () => {
		expect(typeof bunSqlite.layerSqlite).toBe("function");
		expect(typeof nodeSqlite.layerSqlite).toBe("function");
		expect(typeof nodeSqlite.makeNodeSqliteDatabase).toBe("function");
		expect(typeof nodeSqlite.makeNodeSqliteAsyncDatabase).toBe("function");
		expect(typeof nodeSqlite.initNodeSqliteDb).toBe("function");
		expect(typeof sqlJs.layerSqlite).toBe("function");
		expect(typeof sqlJs.makeSqlJsDatabase).toBe("function");
		expect(typeof sqlJs.makeSqlJsAsyncDatabase).toBe("function");
		expect(typeof sqlJs.initSqlJsDb).toBe("function");
	});

	it("export what a driver and an asynchronous database need", () => {
		expect(typeof AsyncSQLiteEventStoreReader).toBe("function");
		expect(typeof AsyncSQLiteProjectionCheckpoints).toBe("function");
		expect(uniqueConstraintOf(sqliteUniqueViolation("t.a", null))).toBe("t.a");
		expect(typeof makeSqliteBatchProjector).toBe("function");
		expect(typeof layerSqliteBatchProjector).toBe("function");
	});
});

describe("@lemol/framework/eventstore-d1", () => {
	it("exports the D1 driver and its schema", () => {
		expect(typeof makeD1Database).toBe("function");
		expect(typeof layerD1).toBe("function");
		expect(typeof installD1EventStore).toBe("function");
		expect(makeD1EventStoreSchemaSql()).toHaveLength(5);
		expect(makeD1LifecycleMigrationSql("audit")).toHaveLength(3);
		expect(makeD1LifecycleMigrationSql("audit")[0]).toContain(
			"ALTER TABLE audit",
		);
	});
});

describe("@lemol/framework/eventstore-do", () => {
	it("exports the Durable Object driver and its schema", () => {
		expect(typeof makeDurableObjectDatabase).toBe("function");
		expect(typeof makeDurableObjectAsyncDatabase).toBe("function");
		expect(typeof layerDurableObject).toBe("function");
		expect(typeof installDurableObjectEventStore).toBe("function");
		expect(makeDurableObjectEventStoreSchemaSql()).toHaveLength(6);
	});
});
