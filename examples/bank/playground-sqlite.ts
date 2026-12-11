/**
 * The bank as a playground: a system in memory that an inspector may act on.
 * It offers the bank's commands or what they would decide, a read model that
 * lags and can be stepped, archiving and tombstoning, sealing, tampering and
 * verifying, an account's path as a given/when/then spec, and, over
 * customers whose names are sealed and whose addresses are kept apart:
 * register, restrict, hold, correct, forget, and a clock to send ahead until
 * the retention sweep finds them due. The whole store can be forked: a
 * second one beside it, to take another path from a position. Each action is
 * an effect written here over the application's own bus, repository, sealer
 * and verifier: the handler adds no way in of its own.
 *
 * Nothing here knows which driver opens the stores, nor who asks: what comes
 * back is two handlers, functions from a request to its answer, one for the
 * playground and one for its fork. A server mounts them
 * (`sqlite-playground/main.ts`), and a page that holds the system itself
 * calls them. Actions are for a store like this one, in memory and thrown
 * away.
 */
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
import {
	type RecordedIntegrity,
	type SpecStep,
	defineAction,
	defineSimpleAction,
	dispatchAction,
	inspectHandler,
	makeSpanRecorder,
	recordVerification,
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
import { BALANCES_TABLE_SQL, balances } from "./balances-sqlite";
import {
	type Account,
	AccountCommand,
	type AccountError,
	type AccountEvent,
	accountRepositoryConfig,
	accountSource,
	accountWorkflows,
	decideAccount,
} from "./domain";
import { accountModel, describeBank } from "./inspect";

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

/** The tables of one store: the playground has one, and a fork another. */
const schemaStatements = [
	...makeSqliteEventStoreSchemaSql(),
	...makeSqliteIntegritySchemaSql(),
	makeEventSubjectsTableSql(),
	BALANCES_TABLE_SQL,
	"CREATE TABLE IF NOT EXISTS account_turnover (id TEXT PRIMARY KEY, moved INTEGER NOT NULL)",
];

/**
 * Opens a store in memory with the tables it is given, a new one each time
 * it is asked: the driver is whoever serves the playground's to choose.
 */
export type OpenDatabase = (
	schemaStatements: ReadonlyArray<string>,
) => Layer.Layer<SqliteDatabase>;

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

/**
 * A master key of this run alone, as base64, from the random source every
 * runtime has: nothing here is Node's, so a page can hold the playground.
 */
const masterKey = (): string =>
	btoa(String.fromCharCode(...crypto.getRandomValues(new Uint8Array(32))));

const Keys = layerSqliteSubjectKeys().pipe(
	Layer.provide(
		layerLocalKeyWrap(
			Config.succeed(Redacted.make(masterKey())),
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

/** The one fork there is at a time: a new one takes the place of the last. */
interface Forks {
	current: Playground | undefined;
}

/**
 * A store of its own and everything over it: the bus, the repositories, the
 * erasure, a clock and the actions. The playground is one; a fork is another.
 */
const makePlayground = async (options: {
	readonly name: string;
	readonly title: string;
	readonly basePath: string;
	readonly open: OpenDatabase;
	readonly forks: Forks;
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
			Layer.provideMerge(options.open(schemaStatements)),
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
										open: options.open,
										forks: options.forks,
										seed: {
											ahead,
											fill: copy.fill,
											rebuild: copy.cut !== undefined,
											journal: copy.cut === undefined ? [...journal] : [],
										},
									}),
								);

								const last = options.forks.current;

								options.forks.current = next;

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

/** What the bank's playground is to whoever serves it. */
export interface BankPlayground {
	/** The playground itself: answers under `/_inspect`, whatever the origin. */
	readonly inspect: (request: Request) => Promise<Response>;
	/**
	 * The fork, under `/_fork`: there is none until the playground is asked
	 * for one, and until then this answers that nothing is there.
	 */
	readonly fork: (request: Request) => Promise<Response>;
	readonly dispose: () => Promise<void>;
}

/**
 * The bank to play with, over stores the given driver opens: one now, and
 * one more for each fork.
 */
export const makeBankPlayground = async (
	open: OpenDatabase,
): Promise<BankPlayground> => {
	const forks: Forks = { current: undefined };

	const playground = await makePlayground({
		name: "playground",
		title: "The bank, to play with",
		basePath: "/_inspect",
		open,
		forks,
	});

	return {
		inspect: playground.inspect,
		fork: async (request) =>
			forks.current === undefined
				? new Response("Nothing was forked yet", { status: 404 })
				: forks.current.inspect(request),
		dispose: async () => {
			await forks.current?.dispose();
			await playground.dispose();
		},
	};
};
