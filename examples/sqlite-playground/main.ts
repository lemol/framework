/**
 * A playground: a system in memory that an inspector may act on.
 *
 *   bun examples/sqlite-playground/main.ts
 *   INSPECT_SERVE=4701 bun examples/sqlite-playground/main.ts
 *
 * Shows: `inspectHandler` given actions — dispatch a command or ask what it
 * would decide, step a read model that lags, archive and tombstone a stream,
 * seal the log, change an event behind it and have the verifier find it,
 * export what was done to one account as a given/when/then spec, and, over
 * customers whose names are sealed, restrict, hold, correct and forget, or
 * send the clock ahead until the retention sweep finds them due. A read
 * model can be stepped one event at a time, and the whole store forked: a
 * second one beside it, to take another path from a position. Each action
 * is an effect this file wrote over the application's own bus, repository,
 * sealer and verifier: the handler adds no way in of its own.
 *
 * Actions are for a store like this one, in memory and thrown away. With
 * `INSPECT_SERVE` set to a port it stays up, for a viewer to act on:
 *
 *   INSPECT_LIVE=http://localhost:4701/_inspect,http://localhost:4701/_fork bun --cwd apps/inspector dev
 */
import { randomBytes } from "node:crypto";
import {
	CommandBus,
	checkPolicy,
	definePolicy,
	defineProjection,
	on,
	personal,
} from "@lemol/framework/core";
import {
	SQLiteEventStoreReader,
	type SQLiteRepository,
	SqliteDatabase,
	makeEventSubjectsTableSql,
	makeSQLiteRepository,
} from "@lemol/framework/eventstore-sqlite";
import { layerSqlite as layerBunSqlite } from "@lemol/framework/eventstore-sqlite/bun-sqlite";
import { layerSqlite as layerNodeSqlite } from "@lemol/framework/eventstore-sqlite/node-sqlite";
import {
	type ActionOutcome,
	type RecordedIntegrity,
	type Recording,
	type SpecStep,
	decodeActionOutcome,
	decodeActions,
	defineAction,
	defineSimpleAction,
	dispatchAction,
	inspectHandler,
	makeSpanRecorder,
	recordVerification,
	recordedEvents,
	toSpecText,
} from "@lemol/framework/inspect";
import { exportRecording } from "@lemol/framework/inspect-sqlite";
import {
	makeSqliteIntegritySchemaSql,
	makeSqliteLogSealer,
	verifySqliteLog,
} from "@lemol/framework/integrity-sqlite";
import { makeCommandBusLayer } from "@lemol/framework/monolith-sqlite";
import {
	encrypted,
	keptApart,
	layerLocalKeyWrap,
} from "@lemol/framework/privacy";
import {
	installSqliteErasure,
	installSqliteKeptValues,
	installSqliteSubjectKeys,
	layerSqliteKeptValues,
	layerSqliteSubjectKeys,
	makeSqliteErasure,
	makeSqliteSubjectIndex,
} from "@lemol/framework/privacy-sqlite";
import { specify } from "@lemol/framework/testing";
import {
	execute,
	makeSqliteEventStoreSchemaSql,
	makeSqliteProjector,
} from "@lemol/framework/utils-sqlite";
import {
	Clock,
	Config,
	Context,
	Effect,
	Layer,
	ManagedRuntime,
	Redacted,
	Schema,
} from "effect";
import { BALANCES_TABLE_SQL, balances } from "../bank/balances-sqlite";
import {
	type Account,
	AccountCommand,
	type AccountError,
	type AccountEvent,
	accountRepositoryConfig,
	accountSource,
	accountWorkflows,
	decideAccount,
	say,
} from "../bank/domain";
import { accountModel, describeBank } from "../bank/inspect";

const layerSqlite =
	process.env.SQLITE_DRIVER === "node" ? layerNodeSqlite : layerBunSqlite;

// A second read model, caught up when asked: something to be behind.
const turnover = defineProjection({
	name: "account_turnover",
	on: [
		on(accountSource, {
			Deposited: (event) =>
				execute(
					`INSERT INTO account_turnover (id, moved) VALUES (?, ?)
					 ON CONFLICT (id) DO UPDATE SET moved = moved + excluded.moved`,
					event.id,
					event.amount,
				),
			Withdrawn: (event) =>
				execute(
					`INSERT INTO account_turnover (id, moved) VALUES (?, ?)
					 ON CONFLICT (id) DO UPDATE SET moved = moved + excluded.moved`,
					event.id,
					event.amount,
				),
		}),
	],
	forget: (subject) =>
		execute("DELETE FROM account_turnover WHERE id = ?", subject),
	reset: execute("DELETE FROM account_turnover"),
});

/** A store in memory, a new one each time it is asked for. */
const makeDatabase = () =>
	layerSqlite({
		dbPath: ":memory:",
		schemaStatements: [
			...makeSqliteEventStoreSchemaSql(),
			...makeSqliteIntegritySchemaSql(),
			makeEventSubjectsTableSql(),
			BALANCES_TABLE_SQL,
			"CREATE TABLE IF NOT EXISTS account_turnover (id TEXT PRIMARY KEY, moved INTEGER NOT NULL)",
		],
	});

type Row = Record<string, unknown>;

/** What a read model is rebuilt from the log into, and how far each one got. */
const REBUILT = new Set([
	"projection_checkpoints",
	"balances",
	"account_turnover",
	"events_subjects_coverage",
]);

/**
 * What a fork is filled with. Whole, it is every table as it stands. Cut at
 * a position before the tip, it is the log up to there and the rows that
 * tell of those events; the read models are left to be rebuilt and the
 * seals to begin anew. What is not the log's — keys, holds, the erasure
 * ledger, tombstones — has no position, and is carried as it stands now: a
 * key destroyed since stays destroyed.
 */
const copyOf = (db: SqliteDatabase, position: number | undefined) => {
	const tip = Number(
		(
			db.get("SELECT COALESCE(MAX(global_seq), 0) AS tip FROM events") as {
				tip: number | bigint;
			}
		).tip,
	);

	const cut =
		position !== undefined && position < tip
			? Math.max(0, Math.floor(position))
			: undefined;

	const tables = (
		db.all(
			"SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
		) as Array<{ name: string }>
	).map((table) => table.name);

	const kept: Array<readonly [string, ReadonlyArray<Row>]> = [];
	const eventIds = new Set<unknown>();

	for (const table of [
		"events",
		...tables.filter((each) => each !== "events"),
	]) {
		let rows = db.all(`SELECT * FROM "${table}"`) as Array<Row>;

		if (cut !== undefined) {
			if (REBUILT.has(table) || /_seals$|_seal_entries$|_hashes$/.test(table)) {
				continue;
			}

			const first = rows[0];

			if (first !== undefined && "global_seq" in first) {
				rows = rows.filter((row) => Number(row.global_seq) <= cut);
			} else if (first !== undefined && "event_id" in first) {
				rows = rows.filter((row) => eventIds.has(row.event_id));
			}
		}

		if (table === "events") {
			for (const row of rows) eventIds.add(row.event_id);
		}

		kept.push([table, rows]);
	}

	return {
		cut,
		events: eventIds.size,
		fill: (target: SqliteDatabase) => {
			for (const [table, rows] of kept) {
				for (const row of rows) {
					const columns = Object.keys(row);

					target.run(
						`INSERT OR REPLACE INTO "${table}" (${columns.map((column) => `"${column}"`).join(", ")}) VALUES (${columns.map(() => "?").join(", ")})`,
						...Object.values(row),
					);
				}
			}
		},
	};
};

type AccountRepository = SQLiteRepository<string, Account, AccountEvent>;

const AccountRepository = Context.Service<AccountRepository>(
	"examples/AccountRepository",
);

const Repository = Layer.effect(
	AccountRepository,
	makeSQLiteRepository({ ...accountRepositoryConfig, tableName: "events" }),
);

// Beside the accounts, customers: their names declared personal and sealed
// under a key of their own, so that one of them can be forgotten.
const CustomerRegistered = Schema.TaggedStruct("CustomerRegistered", {
	id: Schema.String,
	name: personal(Schema.String, { category: "name", erased: "" }),
});

type CustomerRegistered = typeof CustomerRegistered.Type;

const customerSource = {
	aggregateType: "Customer",
	events: Schema.toCodecJson(CustomerRegistered),
	schemaVersion: 1,
	subject: "id",
	protect: encrypted(),
	// The period is the example's, not advice.
	retention: {
		after: "5 years",
		from: { event: "CustomerRegistered" },
		then: "forget-subject",
	},
} as const;

// A customer's address is kept another way: apart from the log, in a row
// of its own that the event points at. Such a value can be corrected where
// it lies; a sealed one cannot.
const ContactAdded = Schema.TaggedStruct("ContactAdded", {
	id: Schema.String,
	email: personal(Schema.String, { category: "contact", erased: "" }),
});

type ContactAdded = typeof ContactAdded.Type;

const contactSource = {
	aggregateType: "Contact",
	events: Schema.toCodecJson(ContactAdded),
	schemaVersion: 1,
	subject: "id",
	protect: keptApart(),
	retention: {
		after: "5 years",
		from: { event: "ContactAdded" },
		then: "forget-subject",
	},
} as const;

const privateSources = [customerSource, contactSource] as const;

// Checked before anything is stored: the policy says how each category is
// protected, and the source that declares one has to keep it so.
Effect.runSync(
	checkPolicy(
		definePolicy({
			categories: {
				name: { protection: "encrypted" },
				contact: { protection: "kept-apart" },
			},
		}),
		{ sources: privateSources },
	),
);

type ContactRepository = SQLiteRepository<
	string,
	{ readonly email: string },
	ContactAdded
>;

const ContactRepository = Context.Service<ContactRepository>(
	"examples/ContactRepository",
);

const Contacts = Layer.effect(
	ContactRepository,
	makeSQLiteRepository({
		...contactSource,
		tableName: "events",
		initial: () => ({ email: "" }),
		evolve: (_state, event: ContactAdded) => ({ email: event.email }),
	}),
);

type CustomerRepository = SQLiteRepository<
	string,
	{ readonly name: string },
	CustomerRegistered
>;

const CustomerRepository = Context.Service<CustomerRepository>(
	"examples/CustomerRepository",
);

const Customers = Layer.effect(
	CustomerRepository,
	makeSQLiteRepository({
		...customerSource,
		tableName: "events",
		initial: () => ({ name: "" }),
		evolve: (_state, event: CustomerRegistered) => ({ name: event.name }),
	}),
);

const Keys = layerSqliteSubjectKeys().pipe(
	Layer.provide(
		layerLocalKeyWrap(
			Config.succeed(Redacted.make(randomBytes(32).toString("base64"))),
			"master",
		).pipe(Layer.orDie),
	),
);

const Bus = CommandBus<AccountCommand, AccountError>();

const BusLive = Layer.unwrap(
	Effect.gen(function* () {
		const projector = yield* makeSqliteProjector(balances);

		return makeCommandBusLayer<
			AccountCommand,
			AccountError,
			AccountRepository | SqliteDatabase
		>({
			workflows: accountWorkflows(AccountRepository),
			transactionalListeners: [projector.inline],
		});
	}),
);

const machine = Effect.runSync(Clock.clockWith(Effect.succeed));

/** What a playground is to whoever serves it. */
interface Playground {
	readonly name: string;
	readonly inspect: (request: Request) => Promise<Response>;
	readonly dispose: () => Promise<void>;
}

/** What a fork starts from. */
interface Seed {
	readonly ahead: number;
	readonly fill: (target: SqliteDatabase) => void;
	/** Set when the log was cut: the read models are made again from it. */
	readonly rebuild: boolean;
	readonly journal: ReadonlyArray<readonly [string, Array<SpecStep>]>;
}

// The one fork there is at a time: a new one takes the place of the last.
let fork: Playground | undefined;

/**
 * A store of its own and everything over it: the bus, the repositories, the
 * erasure, a clock and the actions. The playground is one; a fork is another.
 */
const makePlayground = async (options: {
	readonly name: string;
	readonly title: string;
	readonly basePath: string;
	readonly seed?: Seed | undefined;
}): Promise<Playground> => {
	const recorder = makeSpanRecorder();

	// A clock that can be sent ahead: the machine's, plus however far it was
	// moved. Retention reads this one, so years can pass in a click.
	let ahead = options.seed?.ahead ?? 0;

	const nowMillis = () => machine.currentTimeMillisUnsafe() + ahead;
	const nowNanos = () =>
		machine.currentTimeNanosUnsafe() + BigInt(ahead) * 1_000_000n;

	const movedClock: Clock.Clock = {
		currentTimeMillisUnsafe: nowMillis,
		currentTimeMillis: Effect.sync(nowMillis),
		currentTimeNanosUnsafe: nowNanos,
		currentTimeNanos: Effect.sync(nowNanos),
		monotonicTimeNanosUnsafe: () => machine.monotonicTimeNanosUnsafe(),
		monotonicTimeNanos: machine.monotonicTimeNanos,
		sleep: (duration) => machine.sleep(duration),
	};

	const app = ManagedRuntime.make(
		BusLive.pipe(
			Layer.provideMerge(Repository),
			Layer.provideMerge(Customers),
			Layer.provideMerge(Contacts),
			Layer.provideMerge(layerSqliteKeptValues()),
			Layer.provideMerge(Keys),
			Layer.provideMerge(makeDatabase()),
			Layer.provideMerge(recorder.layer),
			Layer.provideMerge(Layer.succeed(Clock.Clock, movedClock)),
		),
	);

	await app.runPromise(
		Effect.gen(function* () {
			yield* installSqliteSubjectKeys();
			yield* installSqliteKeptValues();
			yield* installSqliteErasure({ sources: privateSources });
		}),
	);

	const seed = options.seed;

	if (seed !== undefined) {
		await app.runPromise(
			Effect.gen(function* () {
				seed.fill(yield* Effect.service(SqliteDatabase));

				if (seed.rebuild) {
					const projector = yield* makeSqliteProjector(balances);

					yield* projector.rebuild;
				}
			}),
		);
	}

	// Built once, as an application would: the same service its own code calls.
	const erasure = await app.runPromise(
		makeSqliteErasure({ sources: privateSources }),
	);

	const by = { actor: "playground" };
	const Subject = Schema.Struct({
		subject: Schema.String,
		reason: Schema.String,
	});

	/** The account a command decides over: the one it names, or the one it takes from. */
	const accountOf = (command: AccountCommand): string =>
		command._tag === "Transfer" ? command.from : command.id;

	const decodeEvent = Schema.decodeUnknownSync(accountSource.events);

	/** One account's events as the model reads them, from the log. */
	const historyOf = (id: string) =>
		Effect.gen(function* () {
			const db = yield* Effect.service(SqliteDatabase);
			const log = yield* Effect.fromResult(
				new SQLiteEventStoreReader(db).readAll(0),
			);

			return log
				.filter(
					(event) =>
						event.aggregateType === "Account" && event.aggregateId === id,
				)
				.map((event) => decodeEvent(event.payload));
		});

	// What was asked of each account, kept to be written out as a spec: a
	// playground's own notes, in memory like the rest of it.
	const journal = new Map<string, Array<SpecStep>>(seed?.journal ?? []);
	const verifications: Array<RecordedIntegrity> = [];

	const note = (id: string, step: SpecStep) => {
		journal.set(id, [...(journal.get(id) ?? []), step]);
	};

	const dispatch = (command: AccountCommand) =>
		Effect.gen(function* () {
			const bus = yield* Effect.service(Bus);
			const id = accountOf(command);
			const given = yield* historyOf(id);

			yield* bus.dispatch(command).pipe(
				Effect.tapError((error) =>
					Effect.sync(() => {
						note(id, { given, when: command, then: { error } });
					}),
				),
			);

			const after = yield* historyOf(id);

			note(id, {
				given,
				when: command,
				then: { events: after.slice(given.length) },
			});

			return { accepted: true, stored: after.length - given.length };
		});

	// What the rules would decide, over the account as it now stands. Nothing
	// is stored: this loads, decides and answers.
	const tryCommand = (command: AccountCommand) =>
		Effect.gen(function* () {
			const repository = yield* Effect.service(AccountRepository);

			const loaded = yield* Effect.fromResult(
				repository.load(accountOf(command)),
			);

			const events = yield* Effect.fromResult(
				decideAccount(loaded.state, command),
			);

			return { wouldStore: events };
		});

	const shared = {
		dispatch: dispatchAction({
			commands: AccountCommand,
			dispatch,
			tryCommand,
		}),
		"catch-up": defineSimpleAction({
			label: "Catch a read model up",
			about:
				"account_turnover is not written with the dispatch: it reads the log when asked to.",
			run: Effect.gen(function* () {
				const projector = yield* makeSqliteProjector(turnover);

				return { handled: yield* projector.catchUp };
			}),
		}),
		step: defineSimpleAction({
			label: "Step a read model one event",
			about:
				"account_turnover takes the next entry of the log and stops: one transaction, one event.",
			run: Effect.gen(function* () {
				const projector = yield* makeSqliteProjector(turnover);
				const stepped = yield* projector.step(1);

				return { stepped, position: yield* projector.position };
			}),
		}),
		archive: defineAction({
			label: "Archive an account",
			about:
				"Its events stay in the log and leave every rebuild and subscription.",
			input: Schema.Struct({ id: Schema.String }),
			run: ({ id }) =>
				Effect.gen(function* () {
					const repository = yield* Effect.service(AccountRepository);

					return yield* Effect.fromResult(repository.archive(id));
				}),
		}),
		tombstone: defineAction({
			label: "Tombstone an account",
			about: "Its stream is deleted for good, and its id refused from then on.",
			input: Schema.Struct({ id: Schema.String }),
			run: ({ id }) =>
				Effect.gen(function* () {
					const repository = yield* Effect.service(AccountRepository);

					return yield* Effect.fromResult(repository.tombstone(id));
				}),
		}),
		seal: defineSimpleAction({
			label: "Seal the log",
			about: "One seal over everything written since the last.",
			run: Effect.gen(function* () {
				const sealer = yield* makeSqliteLogSealer({ every: 4 });
				const seals = yield* sealer.sealNow;

				return { seals: seals.length };
			}),
		}),
		tamper: defineAction({
			label: "Change an event behind the log",
			about:
				"By SQL, as someone with the database's password could: the amount of the event at a position.",
			input: Schema.Struct({ position: Schema.Number, amount: Schema.Number }),
			run: ({ position, amount }) =>
				execute(
					"UPDATE events SET payload = json_set(payload, '$.amount', ?) WHERE global_seq = ? AND json_extract(payload, '$.amount') IS NOT NULL",
					String(amount),
					position,
				).pipe(Effect.as({ changed: position })),
		}),
		verify: defineSimpleAction({
			label: "Verify the log",
			about:
				"Hashes every sealed event again and says where it stops agreeing.",
			changes: false,
			run: Effect.gen(function* () {
				const report = yield* verifySqliteLog();

				verifications.push(recordVerification(report));

				return report.status === "sound"
					? { status: report.status }
					: { status: report.status, kind: report.kind, detail: report.detail };
			}),
		}),
		register: defineAction({
			label: "Register a customer",
			about:
				"Their name is declared personal and stored sealed under their own key.",
			input: Schema.Struct({ id: Schema.String, name: Schema.String }),
			run: ({ id, name }) =>
				Effect.gen(function* () {
					const customers = yield* Effect.service(CustomerRepository);
					const loaded = yield* Effect.fromResult(customers.load(id));

					yield* Effect.fromResult(
						customers.save(
							id,
							loaded.version,
							[{ _tag: "CustomerRegistered", id, name }],
							{
								correlationId: `register:${id}`,
								causationId: "playground",
								actor: by.actor,
							},
						),
					);

					return { registered: id };
				}),
		}),
		restrict: defineAction({
			label: "Restrict a subject",
			about:
				"Their data stays and is no longer processed, until the restriction is lifted.",
			input: Subject,
			run: ({ subject, reason }) =>
				erasure.restrict(subject, { reason, ...by }),
		}),
		lift: defineAction({
			label: "Lift a restriction",
			input: Subject,
			run: ({ subject, reason }) =>
				erasure.liftRestriction(subject, { reason, ...by }),
		}),
		hold: defineAction({
			label: "Place a legal hold",
			about:
				"While it stands, a request to forget the subject is refused and recorded.",
			input: Subject,
			run: ({ subject, reason }) =>
				erasure.placeHold({ subject }, { reason, ...by }),
		}),
		release: defineAction({
			label: "Release a legal hold",
			input: Subject,
			run: ({ subject, reason }) =>
				erasure.releaseHold({ subject }, { reason, ...by }),
		}),
		contact: defineAction({
			label: "Add a customer's address",
			about:
				"Declared personal and kept apart: the log holds a pointer, the value lies in a row of its own.",
			input: Schema.Struct({ id: Schema.String, email: Schema.String }),
			run: ({ id, email }) =>
				Effect.gen(function* () {
					const contacts = yield* Effect.service(ContactRepository);
					const loaded = yield* Effect.fromResult(contacts.load(id));

					yield* Effect.fromResult(
						contacts.save(
							id,
							loaded.version,
							[{ _tag: "ContactAdded", id, email }],
							{
								correlationId: `contact:${id}`,
								causationId: "playground",
								actor: by.actor,
							},
						),
					);

					return { added: id };
				}),
		}),
		correct: defineAction({
			label: "Correct a subject's address",
			about:
				"Replaces the value where it is kept apart, and records that it was corrected. A sealed value, like a name here, cannot be corrected in place.",
			input: Schema.Struct({
				subject: Schema.String,
				email: Schema.String,
				reason: Schema.String,
			}),
			run: ({ subject, email, reason }) =>
				erasure.correct(subject, {
					category: "contact",
					value: email,
					reason,
					...by,
				}),
		}),
		held: defineAction({
			label: "Say what is held about a subject",
			about:
				"Which events tell of them and which of their fields each carries. The values stay where they are: an export in the clear is the application's own to give.",
			changes: false,
			input: Schema.Struct({ subject: Schema.String }),
			run: ({ subject }) =>
				Effect.gen(function* () {
					const index = yield* makeSqliteSubjectIndex({
						sources: privateSources,
					});

					const report = yield* index.exportSubject(subject);

					return {
						subject,
						stands: yield* erasure.subjectStatus(subject),
						events: report.events.map((event) => ({
							type: event.type,
							at: event.at,
							aggregate: event.aggregate,
							fields: Object.keys(event.data ?? {}),
						})),
					};
				}),
		}),
		forget: defineAction({
			label: "Forget a subject",
			about:
				"Destroys their key: every sealed value of theirs reads as erased from then on. Tried first, it says how they stand and changes nothing.",
			input: Subject,
			run: ({ subject, reason }) => erasure.forget(subject, { reason, ...by }),
			dryRun: ({ subject }) =>
				Effect.gen(function* () {
					return { stands: yield* erasure.subjectStatus(subject) };
				}),
		}),
		forgotten: defineAction({
			label: "Check a subject is forgotten",
			about: "Looks for what is left of them in every place the erasure knows.",
			changes: false,
			input: Schema.Struct({ subject: Schema.String }),
			run: ({ subject }) =>
				Effect.gen(function* () {
					const verified = yield* erasure.verifyForgotten(subject);

					return {
						stands: yield* erasure.subjectStatus(subject),
						remaining: verified.remaining.length,
					};
				}),
		}),
		advance: defineAction({
			label: "Move the clock ahead",
			about:
				"Retention is judged at the clock's now. A customer's name is kept five years from their registration.",
			input: Schema.Struct({ days: Schema.Number }),
			run: ({ days }) =>
				Effect.sync(() => {
					ahead += Math.max(0, Math.round(days)) * 86_400_000;

					return { now: new Date(nowMillis()).toISOString() };
				}),
		}),
		sweep: defineSimpleAction({
			label: "Sweep what retention has made due",
			about:
				"Forgets each subject whose period has run out. Tried first, it lists what is due and changes nothing.",
			run: erasure.sweepRetention(),
			dryRun: erasure.retentionDue(),
		}),
		spec: defineAction({
			label: "Export an account's path as a spec",
			about:
				"Every command this playground was asked to dispatch for the account, as given/when/then.",
			changes: false,
			input: Schema.Struct({ id: Schema.String }),
			run: ({ id }) =>
				Effect.succeed({
					steps: (journal.get(id) ?? []).length,
					spec: toSpecText(journal.get(id) ?? [], { subject: "account" }),
				}),
		}),
	};

	// Only the playground itself forks: a fork is where another path is taken.
	const actions =
		seed !== undefined
			? shared
			: {
					...shared,
					fork: defineAction({
						label: "Fork the store",
						about:
							"A second store, served beside this one as playground-fork. Whole, it is every table as it stands. Cut at an earlier position, it is the log up to there, its read models rebuilt and its seals begun anew; keys, holds and the erasure ledger have no position and are carried as they stand now.",
						input: Schema.Struct({ position: Schema.optional(Schema.Number) }),
						run: ({ position }) =>
							Effect.gen(function* () {
								const copy = copyOf(
									yield* Effect.service(SqliteDatabase),
									position,
								);

								const next = yield* Effect.promise(() =>
									makePlayground({
										name: "playground-fork",
										title:
											copy.cut === undefined
												? "The bank, forked whole"
												: `The bank, forked at ${copy.cut}`,
										basePath: "/_fork",
										seed: {
											ahead,
											fill: copy.fill,
											rebuild: copy.cut !== undefined,
											journal: copy.cut === undefined ? [...journal] : [],
										},
									}),
								);

								const last = fork;

								fork = next;

								if (last !== undefined) {
									yield* Effect.promise(() => last.dispose());
								}

								return {
									forked: next.name,
									events: copy.events,
									...(copy.cut === undefined ? {} : { cutAt: copy.cut }),
								};
							}),
					}),
				};

	const inspect = inspectHandler(
		{
			description: describeBank({
				name: options.name,
				sources: privateSources,
				projections: [
					{ projection: balances, runs: "inline" },
					{ projection: turnover, runs: "checkpoint" },
				],
			}),
			recording: Effect.suspend(() =>
				exportRecording({
					system: options.name,
					title: options.title,
					sources: [accountSource, ...privateSources],
					models: { Account: accountModel },
					consumers: { account_turnover: "projection" },
					dispatches: recorder.dispatches(),
					integrity: verifications,
				}),
			),
		},
		app,
		{ basePath: options.basePath, actions },
	);

	return { name: options.name, inspect, dispose: () => app.dispose() };
};

const playground = await makePlayground({
	name: "playground",
	title: "The bank, to play with",
	basePath: "/_inspect",
});

const tell = (line: string) => Effect.runPromise(say(line));

const port = Number(process.env.INSPECT_SERVE) || 0;

const server = Bun.serve({
	port,
	// Whoever reaches this may ask for every action: it listens on this
	// machine only.
	hostname: "127.0.0.1",
	fetch: (request) => {
		const route = new URL(request.url).pathname;

		if (route.startsWith("/_inspect/")) return playground.inspect(request);

		// Where the fork answers, once there is one.
		if (route.startsWith("/_fork/") && fork !== undefined) {
			return fork.inspect(request);
		}

		return new Response("the application's own routes", { status: 404 });
	},
});

const at = (path: string, base = "/_inspect") =>
	`http://127.0.0.1:${server.port}${base}${path}`;

const ask = async (
	name: string,
	body: object = {},
	base = "/_inspect",
): Promise<ActionOutcome> =>
	decodeActionOutcome(
		await (
			await fetch(at(`/actions/${name}`, base), {
				method: "POST",
				headers: { "content-type": "application/json" },
				body: JSON.stringify(body),
			})
		).json(),
	);

const resultOf = (outcome: ActionOutcome) =>
	outcome.status === "done" ? (outcome.result as Record<string, unknown>) : {};

const recordingNow = async (base = "/_inspect") =>
	(await (await fetch(at("/recording", base))).json()) as Recording;

await tell(`1. What may be done here, asked of ${at("/actions")}`);

const offered = decodeActions(await (await fetch(at("/actions"))).json());

await tell(`    ${offered.actions.map((each) => each.name).join(", ")}`);

await tell("2. Commands, through the application's own bus");

const open = (id: string, owner: string) =>
	ask("dispatch", { input: { _tag: "OpenAccount", id, owner } });

await open("alice", "Alice");
await open("bob", "Bob");
await ask("dispatch", {
	input: { _tag: "Deposit", id: "alice", amount: "100" },
});

const refused = await ask("dispatch", {
	input: { _tag: "Withdraw", id: "bob", amount: "500" },
});

await tell(
	`    a withdrawal bob cannot cover: ${refused.status === "refused" ? refused.error : refused.status}`,
);

await tell("3. What a command would decide, storing nothing");

const tried = await ask("dispatch", {
	input: { _tag: "Withdraw", id: "alice", amount: "30" },
	dryRun: true,
});

const eventsBefore = recordedEvents(await recordingNow()).length;

await tell(
	`    would store ${JSON.stringify(resultOf(tried).wouldStore)}; the log still holds ${eventsBefore} events`,
);

await tell("4. A read model that lags, caught up when asked");

const behind = (await recordingNow()).entries.find(
	(entry) => entry.kind === "consumer" && entry.name === "account_turnover",
);

const caught = await ask("catch-up");

const caughtUp = (await recordingNow()).entries.find(
	(entry) => entry.kind === "consumer" && entry.name === "account_turnover",
);

await tell(
	`    account_turnover handled ${String(resultOf(caught).handled)}: at ${behind?.kind === "consumer" ? behind.position : "no checkpoint"}, then at ${caughtUp?.kind === "consumer" ? caughtUp.position : "?"}`,
);

await tell("5. Sealed, changed behind the log, and found");

const sealed = await ask("seal");
const soundFirst = await ask("verify");

await ask("tamper", { input: { position: 3, amount: 100000 } });

const broken = await ask("verify");

await tell(
	`    ${String(resultOf(sealed).seals)} seal; verified ${String(resultOf(soundFirst).status)}, then ${String(resultOf(broken).status)}: ${String(resultOf(broken).kind)}`,
);

await tell("6. The path taken, as a spec that holds");

const exported = await ask("spec", { input: { id: "bob" } });
const spec = String(resultOf(exported).spec);

await tell(
	spec
		.split("\n")
		.map((line) => `    ${line}`)
		.join("\n"),
);

await tell("7. A customer held, then forgotten: sealed, refused, erased");

await ask("register", { input: { id: "cus-1", name: "Ada Achterberg" } });

const person = { subject: "cus-1", reason: "playing" };

await ask("hold", { input: person });

const whileHeld = await ask("forget", { input: person });
const wouldForget = await ask("forget", { input: person, dryRun: true });

await ask("release", { input: person });

const forgot = await ask("forget", { input: person });
const gone = await ask("forgotten", { input: { subject: "cus-1" } });

await tell(
	`    held: ${whileHeld.status === "refused" ? whileHeld.error : whileHeld.status}; tried: stands ${String(resultOf(wouldForget).stands)}; released and forgotten: ${forgot.status}, ${String(resultOf(gone).stands)}, ${String(resultOf(gone).remaining)} left`,
);

await tell("8. Five years pass: nothing due, then due, then swept");

await ask("register", { input: { id: "cus-2", name: "Grace Brewster" } });

const dueNow = await ask("sweep", { dryRun: true });

await ask("advance", { input: { days: 2000 } });

const dueLater = await ask("sweep", { dryRun: true });
const swept = await ask("sweep", {});
const sweptAway = await ask("forgotten", { input: { subject: "cus-2" } });

const listed = (asked: ActionOutcome) =>
	asked.status === "done" && Array.isArray(asked.result)
		? asked.result
				.map((action) => `${String(action.then)} ${String(action.subject)}`)
				.join(",")
		: asked.status;

await tell(
	`    due today: [${listed(dueNow)}]; 2000 days on: [${listed(dueLater)}]; swept: [${listed(swept)}], cus-2 ${String(resultOf(sweptAway).stands)}`,
);

await tell("9. A read model stepped one event at a time");

const turnoverAt = async () => {
	const entry = (await recordingNow()).entries.find(
		(each) => each.kind === "consumer" && each.name === "account_turnover",
	);

	return entry?.kind === "consumer" ? entry.position : -1;
};

const stoodAt = await turnoverAt();

await ask("dispatch", { input: { _tag: "Deposit", id: "bob", amount: "7" } });
await ask("dispatch", { input: { _tag: "Deposit", id: "bob", amount: "8" } });

const stepOne = await ask("step");
const stepTwo = await ask("step");

await tell(
	`    one step: ${String(resultOf(stepOne).stepped)} entry; another: ${String(resultOf(stepTwo).stepped)}; from ${stoodAt} to ${String(resultOf(stepTwo).position)}`,
);

await tell("10. An address corrected, and what is held about its subject");

await ask("register", { input: { id: "cus-3", name: "Mary Shelley" } });
await ask("contact", { input: { id: "cus-3", email: "mary@exampel.test" } });

const corrected = await ask("correct", {
	input: { subject: "cus-3", email: "mary@example.test", reason: "misspelt" },
});

const heldAbout = await ask("held", { input: { subject: "cus-3" } });

await tell(
	`    corrected: ${corrected.status === "refused" ? `${corrected.error} ${corrected.message ?? ""}` : corrected.status}; held: ${JSON.stringify(resultOf(heldAbout).events)}`,
);

await tell("11. Forked at a position, and another path taken from there");

const mainBefore = recordedEvents(await recordingNow()).length;
const forked = await ask("fork", { input: { position: 3 } });
const forkStart = recordedEvents(await recordingNow("/_fork")).length;

// In the fork alice has only her deposit: here she withdraws.
const elsewhere = await ask(
	"dispatch",
	{ input: { _tag: "Withdraw", id: "alice", amount: "30" } },
	"/_fork",
);

const forkAfter = recordedEvents(await recordingNow("/_fork")).length;
const mainAfter = recordedEvents(await recordingNow()).length;
const whole = await ask("fork", { input: {} });

const wholeGone = await ask(
	"forgotten",
	{ input: { subject: "cus-1" } },
	"/_fork",
);

const forkOffers = decodeActions(
	await (await fetch(at("/actions", "/_fork"))).json(),
).actions.map((each) => each.name);

await tell(
	`    cut at 3: ${forkStart} events, then ${forkAfter} after a withdrawal (${elsewhere.status}); the playground still holds ${mainAfter}. Whole: ${String(resultOf(whole).events)} events, cus-1 ${String(resultOf(wholeGone).stands)}`,
);

// The text is code: run against the rules it was taken from, it passes.
const account = specify(
	{ ...accountRepositoryConfig, decide: decideAccount },
	"bob",
);

let holds = true;

try {
	new Function("account", spec)(account);
} catch {
	holds = false;
}

const last = await recordingNow();

const outcome = {
	offered: offered.actions.length,
	refused: refused.status === "refused" ? refused.error : refused.status,
	wouldStore: JSON.stringify(resultOf(tried).wouldStore),
	eventsBefore,
	handled: resultOf(caught).handled,
	seals: resultOf(sealed).seals,
	sound: resultOf(soundFirst).status,
	broken: `${String(resultOf(broken).status)}:${String(resultOf(broken).kind)}`,
	steps: resultOf(exported).steps,
	holds,
	told: last.entries
		.flatMap((entry) =>
			entry.kind === "integrity"
				? [entry.op === "seal" ? "seal" : (entry.result ?? "")]
				: [],
		)
		.join(),
	masked:
		!JSON.stringify(last).includes('"Alice"') &&
		!JSON.stringify(last).includes("Ada Achterberg") &&
		!JSON.stringify(last).includes("Grace Brewster") &&
		!JSON.stringify([last, heldAbout]).includes("Mary Shell") &&
		!JSON.stringify([last, heldAbout]).includes("mary@"),
	stepped: `${String(resultOf(stepOne).stepped)},${String(resultOf(stepTwo).stepped)}`,
	corrected: corrected.status,
	heldFields: JSON.stringify(
		(resultOf(heldAbout).events as Array<{ fields: unknown }> | undefined)?.map(
			(event) => event.fields,
		),
	),
	fork: `${String(resultOf(forked).cutAt)}:${forkStart}:${forkAfter}:${elsewhere.status}:${mainAfter - mainBefore}`,
	whole: `${String(resultOf(whole).events === mainAfter)}:${String(resultOf(wholeGone).stands)}`,
	forkForks: forkOffers.includes("fork"),
	due: `${listed(dueNow)}|${listed(dueLater)}|${listed(swept)}|${String(resultOf(sweptAway).stands)}`,
	held: whileHeld.status === "refused" ? whileHeld.error : whileHeld.status,
	wouldForget: resultOf(wouldForget).stands,
	forgot: `${forgot.status}:${String(resultOf(gone).stands)}:${String(resultOf(gone).remaining)}`,
	erased: recordedEvents(last).some((event) =>
		JSON.stringify(event.payload).includes('"state":"erased"'),
	),
};

if (
	outcome.offered !== 22 ||
	outcome.stepped !== "1,1" ||
	outcome.corrected !== "done" ||
	outcome.heldFields !== '[["name"],["email"]]' ||
	outcome.fork !== "3:3:4:done:0" ||
	outcome.whole !== "true:forgotten" ||
	outcome.forkForks ||
	outcome.due !== "|forget-subject cus-2|forget-subject cus-2|forgotten" ||
	outcome.held !== "OnHold" ||
	outcome.wouldForget !== "active" ||
	outcome.forgot !== "done:forgotten:0" ||
	!outcome.erased ||
	outcome.refused !== "InsufficientFunds" ||
	outcome.wouldStore !== '[{"_tag":"Withdrawn","id":"alice","amount":"30"}]' ||
	outcome.eventsBefore !== 3 ||
	outcome.handled !== 3 ||
	outcome.seals !== 1 ||
	outcome.sound !== "sound" ||
	outcome.broken !== "broken:altered" ||
	outcome.steps !== 2 ||
	!outcome.holds ||
	outcome.told !== "seal,sound,altered" ||
	!outcome.masked
) {
	throw new Error(`Unexpected outcome: ${JSON.stringify(outcome)}`);
}

await tell("played with: every action through the application's own services");

if (port === 0) {
	await server.stop(true);
	await fork?.dispose();
	await playground.dispose();
} else {
	await tell(`acting on: ${at("/actions")} (Ctrl-C stops it)`);
}
