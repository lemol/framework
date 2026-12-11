import { afterAll, beforeAll, expect, test } from "bun:test";
import { execFileSync, spawnSync } from "node:child_process";
import {
	cpSync,
	existsSync,
	mkdirSync,
	mkdtempSync,
	readFileSync,
	readdirSync,
	rmSync,
	writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";

const root = mkdtempSync(join(tmpdir(), "framework-git-consumer-"));

const manifest = JSON.parse(readFileSync("package.json", "utf8")) as {
	readonly exports: Record<string, string>;
	readonly peerDependencies: Record<string, string>;
};

// Every subpath the package exports: one added there is installed here too.
const subpaths = Object.keys(manifest.exports).map((key) => key.slice(2));

// A driver's own file, and the optional peer it is the only one to import.
const drivers: Record<string, string> = {
	"eventstore-pg/effect-pg": "@effect/sql-pg",
	"eventstore-sqlite/sql-js": "sql.js",
	"eventstore-libsql": "@libsql/client",
};

// Each at the version the package asks for as a peer.
const peers = (...names: ReadonlyArray<string>) =>
	Object.fromEntries(
		names.map((name) => [name, manifest.peerDependencies[name]]),
	);

const git = (cwd: string, ...args: string[]) =>
	execFileSync("git", args, { cwd, stdio: "pipe" });

beforeAll(() => {
	const source = process.cwd();
	const tagged = join(root, "tagged");
	const remote = join(root, "remote.git");

	git(root, "clone", "--local", source, tagged);

	// The release under test is the working tree, not the last commit: what is
	// about to be committed has to install too. Git lists another repository
	// inside this one, such as a worktree, as a directory: not part of it.
	const files = git(source, "ls-files", "-co", "--exclude-standard", "-z")
		.toString()
		.split("\0")
		.filter(
			(file) =>
				file !== "" && !file.endsWith("/") && existsSync(join(source, file)),
		);

	git(tagged, "rm", "-rq", "--ignore-unmatch", ".");

	for (const file of files) {
		mkdirSync(dirname(join(tagged, file)), { recursive: true });
		cpSync(join(source, file), join(tagged, file));
	}

	git(tagged, "add", "-A");
	git(
		tagged,
		"-c",
		"user.name=consumer",
		"-c",
		"user.email=consumer@example.invalid",
		"commit",
		"-q",
		"--allow-empty",
		"-m",
		"working tree",
	);
	git(tagged, "tag", "-f", "framework@0.1.0");
	git(root, "clone", "--bare", tagged, remote);
});

afterAll(() => rmSync(root, { recursive: true, force: true }));

function checkInstalledSkill(consumer: string) {
	const framework = join(consumer, "node_modules/@lemol/framework");
	const skill = join(consumer, ".agents/skills/lemol-framework");

	cpSync(join(framework, "skills/lemol-framework"), skill, { recursive: true });

	const instructions = readFileSync(join(skill, "SKILL.md"), "utf8");
	const path = "node_modules/@lemol/framework/docs/implementation/guide.md";

	expect(instructions).toContain(path);

	const guide = join(consumer, path);
	const references = readFileSync(guide, "utf8").match(
		/references\/[\w-]+\.md/g,
	);

	expect(references).not.toBeNull();

	for (const reference of references ?? []) {
		expect(readFileSync(join(dirname(guide), reference), "utf8")).not.toBe("");
	}
}

function checkInstalledPersonalDataSkill(consumer: string) {
	const framework = join(consumer, "node_modules/@lemol/framework");
	const skill = join(consumer, ".agents/skills/personal-data");

	cpSync(join(framework, "skills/personal-data"), skill, { recursive: true });

	const instructions = readFileSync(join(skill, "SKILL.md"), "utf8");

	expect(instructions).toContain("docs/personal-data.md");
	expect(instructions).toContain("docs/presets/");

	const docs = instructions.match(/docs\/[\w\-/]+\.md/g);

	expect(docs).not.toBeNull();

	for (const doc of docs ?? []) {
		expect(readFileSync(join(framework, doc), "utf8")).not.toBe("");
	}

	const presets = readdirSync(join(framework, "docs/presets")).filter((file) =>
		file.endsWith(".md"),
	);

	expect(presets.length).toBeGreaterThan(0);
}

test("installs and imports every public framework subpath from Git", () => {
	const consumer = join(root, "consumer");
	const remote = join(root, "remote.git");

	mkdirSync(consumer, { recursive: true });
	writeFileSync(
		join(consumer, "package.json"),
		JSON.stringify({
			name: "framework-git-consumer",
			private: true,
			type: "module",
			dependencies: {
				"@lemol/framework": `git+file://${remote}#framework@0.1.0`,
				...peers("effect", ...Object.values(drivers)),
			},
			scripts: { contract: "bun contract.ts" },
		}),
	);
	writeFileSync(
		join(consumer, "contract.ts"),
		`${subpaths.map((subpath) => `import "@lemol/framework/${subpath}"`).join("\n")}\nconsole.log("ok")\n`,
	);
	const install = spawnSync("bun", ["install"], {
		cwd: consumer,
		encoding: "utf8",
	});

	expect(install.status).toBe(0);
	checkInstalledSkill(consumer);
	checkInstalledPersonalDataSkill(consumer);

	const run = spawnSync("bun", ["run", "contract"], {
		cwd: consumer,
		encoding: "utf8",
	});

	expect(run.stderr).not.toContain("error");
	expect(run.status).toBe(0);
	expect(run.stdout).toContain("ok");
	expect(readFileSync(join(consumer, "package.json"), "utf8")).toContain(
		"framework@0.1.0",
	);
});

test("every subpath but a driver's own imports with no optional peer installed", () => {
	const consumer = join(root, "sqlite-consumer");
	const remote = join(root, "remote.git");

	mkdirSync(consumer, { recursive: true });
	writeFileSync(
		join(consumer, "package.json"),
		JSON.stringify({
			name: "framework-sqlite-consumer",
			private: true,
			type: "module",
			dependencies: {
				"@lemol/framework": `git+file://${remote}#framework@0.1.0`,
				...peers("effect"),
			},
		}),
	);
	writeFileSync(
		join(consumer, "contract.ts"),
		`${subpaths
			.filter((subpath) => !(subpath in drivers))
			.map((subpath) => `import "@lemol/framework/${subpath}"`)
			.join("\n")}\nconsole.log("ok")\n`,
	);

	expect(
		spawnSync("bun", ["install"], { cwd: consumer, encoding: "utf8" }).status,
	).toBe(0);

	for (const name of Object.values(drivers)) {
		expect(existsSync(join(consumer, "node_modules", name))).toBe(false);
	}

	const run = spawnSync("bun", ["contract.ts"], {
		cwd: consumer,
		encoding: "utf8",
	});

	expect(run.status).toBe(0);
	expect(run.stdout).toContain("ok");
});
