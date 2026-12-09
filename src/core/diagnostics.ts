const sqliteDiagnostics = new WeakMap<
	object,
	{ code: string; constraint: string }
>();

const frameworkErrors = new WeakSet<object>();

export const rememberFrameworkError = <T extends object>(error: T): T => {
	frameworkErrors.add(error);

	return error;
};

export const isFrameworkError = (error: object): boolean =>
	frameworkErrors.has(error);

export const rememberSqliteError = (error: unknown): unknown => {
	if (typeof error !== "object" || error === null) return error;

	const fields = error as {
		code?: unknown;
		errno?: unknown;
		errcode?: unknown;
		message?: unknown;
	};

	const numeric =
		typeof fields.errcode === "number" ? fields.errcode : fields.errno;

	const unique =
		numeric === 2067 ||
		numeric === 1555 ||
		(numeric === undefined &&
			(fields.code === "SQLITE_CONSTRAINT_UNIQUE" ||
				fields.code === "SQLITE_CONSTRAINT_PRIMARYKEY"));

	const prefix = "UNIQUE constraint failed: ";

	if (
		unique &&
		typeof fields.message === "string" &&
		fields.message.startsWith(prefix)
	) {
		sqliteDiagnostics.set(error, {
			code:
				typeof fields.code === "string"
					? fields.code
					: "SQLITE_CONSTRAINT_UNIQUE",
			constraint: fields.message.slice(prefix.length),
		});
	}

	return error;
};

export const sqliteDiagnosticOf = (value: object) =>
	sqliteDiagnostics.get(value);
