---
title: The sealer's test waits for the fifth event before it steps
tags: [flake]
caused_by: 01M9DZG8V9VPNBM7ZSQV59GRQA
group: Audit and integrity
completed_at: 2026-12-16T06:07:50Z
outcome: completed
---
Seen live: the land of framework:52 (run 01M9KP4JC14AD6ZMS9QVEMESB8, land attempt 01M9KQD1J6JPP2GGJYRFKSTY1H) was also refused by the gate on `test/integrity-pg/integrity-pg.test.ts:220` ("integrity on Postgres > the sealer > seals nothing until N events are there, then step seals once"): `due` was `undefined` where it should have been a seal of 5 events. 52's diff touches nothing in integrity.

Cause, from AGENTS.md's rule and not yet probed: the test writes the fifth event and calls `step` once right away. The sealer reads up to the reader's horizon, and another transaction anywhere in the `fw` database (another run's gate was running then) can hold that horizon back, so the one read sees four events and seals nothing. The rule says a test waits for a position (`catchUp`, `reader.tip`) instead of asserting what one read returns.

Fix: before the second `step`, wait until the reader's tip reaches the fifth event's position, or retry `step` until it seals or the wait runs out. Keep `early` asserting that nothing is sealed at four. Check the other sealer tests in the file for the same one-read assumption.

Done when the test cannot fail because a transaction elsewhere is open: run it with a long-held transaction open in another schema and it passes. `bun run check` passes.

## Comments

### @agent at 2026-12-16 06:07:50 +00:00

Done: Fixed the flaky sealer test in test/integrity-pg/integrity-pg.test.ts: the second `step` after writing the fifth event now retries via `eventually(each.step, seal !== undefined)` instead of a single read, so an unrelated open transaction holding the Postgres horizon back no longer makes `due` undefined. Kept the `early` single-step assertion at four events (still correctly undefined either way). Applied the same retry to the other one-read `step` in the file ("seals and verifies access records past seq 10...", first seal of 14 accesses). The intentional `toBeUndefined` assertions while a transaction is deliberately held open, and the polling-loop concurrent-writers test, were left as-is.

Verified: `bun run lint` passes, `bun run typecheck` passes, `bun test test/integrity-pg/integrity-pg.test.ts` passes (49 pass), and the same file passes with a `SELECT pg_sleep(120)` transaction held open in the `fw` database (holder confirmed in pg_stat_activity, terminated after).
Done by do#2: Framework:54 review follow-up, committed as 7fd3e74 on nzila/01M9YJETV00A6QZ1SZTJXHWSA0 (one test file, test/integrity-pg/integrity-pg.test.ts, on top of do#1's eventually retry).

F1 (probe method): redid the Done-when probe with a holder that takes an XID (`BEGIN; SELECT txid_current(); SELECT pg_sleep(3); COMMIT;` looped). Verified it holds the horizon: `pg_snapshot_xmin` printed below the session's `txid_current()` at each run start (e.g. xmin 6042830 vs next 6042831), and the holder was visible in pg_stat_activity. Pre-fix, this reproduced exactly the reviewer's three failures: upgrades hit bun's 5 s timeout, open-writer hit its 1500 ms Effect timeout, concurrent-writers got sealedDuringLoad 0 of 3 (plus the "unhandled error between tests" fallout). The named sealer test passed via eventually.

F2 (concurrent writers): step-polling window 1000 ms -> 10_000 ms with a 30 s per-test timeout. The loop still stops at five seals, so the clean run stays at ~2 s.

F3 (fixed timeouts): upgrades got a 30 s per-test timeout; open-writer's `sealer.sealNow.pipe(Effect.timeout(...))` went from 1500 ms to 20 s with a 30 s per-test timeout (still fails fast if it ever blocks on its own open writer); past-seq-10, which timed out at 5 s under the holder from cumulative catchUp/sealNow waits, got a 30 s per-test timeout.

Beyond F3, the holder probe exposed an assertion race the timeout alone could not fix: upgrades failed with sealCount 3 instead of 2. Root cause: sealNow forces partial batches, so when a holder commit lands between the test's two writeAccesses (DDL-spaced, ~1-3% chance per run under a 3 s holder loop), the first access seals alone and the second seals alone. Switched that call to catchUp, which seals whole batches only and waits for finality, so both accesses deterministically land in one seal; sealCount 2 and all verify assertions hold. The test's upgrade coverage (signed seals, safe_xid/access_hashes reinstall path) is unchanged; sealNow partial-flush coverage remains in the open-writer and past-seq-10 tests.

Verified: `bun run lint` passes, `bun run typecheck` passes, full file passes clean 49/49 on both drivers (default 2.03 s, FRAMEWORK_PG_DRIVER=bun 3.13 s), full file passes 49/49 with the XID holder looping for the entire 152 s run. Housekeeping: stopped my holder and an orphaned test process I had started (by pid), dropped 16 orphan t_* schemas from a killed run (0 remain), left a foreign examples.test.ts process on this machine alone.

Notes: one early clean run showed a single fast failure in past-seq-10 while the tail of an expiring holder loop plus another machine user's test process overlapped it; that test passed in the pre-fix holder probe and in all three subsequent full runs, so I read it as transient interference, not the diff (which does not touch its body). Residual: past-seq-10's forced partial flushes keep a microsecond-scale split race (holder commit landing between adjacent tight-loop inserts); not observed in four full file runs and far below the seconds-scale holders other runs produce.
Done by do#4: framework:54 review#2 follow-up, committed as 7364d07 on nzila/01M9YJETV00A6QZ1SZTJXHWSA0 (one test file, test/integrity-pg/integrity-pg.test.ts).

F4 (forced sealNow after several writes assumed one read): added `yield* sealer.catchUp` before the forced sealNow in all five places the review names, so the hold is waited out and the forced seal cannot split a batch — "sealNow seals what is left" (catchUp seals the whole [5], sealNow the [2]), the sealed-gap test, "seals remaining access records", the both-seq-rewritten tampering test, and past-seq-10 before the eventSeal sealNow and the sealNow after the "b" writes. Single-write-then-seal tests were checked and left alone (one pending item cannot split); the deliberate-hold `toBeUndefined` step assertions and the entry-bounds tests (1741/1776/1811) keep their intent.

F5: concurrent-writers loop is now `while (isRunning() && written < 2000)` with the comment updated; usual runs write ~270 so the cap is untouched on the clean path.

Preference: the named test retries step in a 20 s deadline loop (same idiom as the file's polling tests) with `}, 30_000)`, consistent with its siblings; `early` still asserts nothing at four.

One step beyond the enumerated list, with probe evidence: past-seq-10's first step kept do#2's single ~5 s eventually window while wearing a 30 s timeout, and my 8 s-loop probe failed it on `first` undefined. Gave it the same deadline-loop pattern; the re-probe passes it.

Verified (each to completion): `bun run lint` passes (fmt clean, oxlint 0), `bun run typecheck` passes, whole file passes clean 49/49 on both drivers (default 1.94 s, FRAMEWORK_PG_DRIVER=bun 3.08 s), `bun test test/boundaries.test.ts` 21/21. Done-when probe: whole file 49/49 with a looping 3 s XID holder in the fw database (holder confirmed via pg_stat_activity, snapshot xmin equaled the holder XID; 141.68 s). 8 s-loop probe: named test, sealNow test, gap, tampering, past-seq-10 and concurrent-writers all pass; the 21 remaining failures are all bun's 5 s default timeout in tests the review left unwidened (see gaps). Housekeeping: holder loops stopped by recorded pid, release verified in pg_stat_activity (0 backends), 0 orphan t_* schemas, no shared-install or foreign-process contact.
Review: approved (4/5)
Review of framework:54 at 7364d07 (base 78754d7). Whole diff: one file, test/integrity-pg/integrity-pg.test.ts (+71 −12), three commits (1695910, 7fd3e74, 7364d07), all by lemol, "test: …" style, no `nzila:` subjects. Worktree clean.

Earlier findings
- F1-F3 fixed in round 2 (unchanged since).
- F4 fixed. `yield* sealer.catchUp` / `each.catchUp` now runs before the forced sealNow in "sealNow seals what is left" (`const first = [...(yield* each.catchUp), ...(yield* each.sealNow)]`), "reports an access record inserted into a sealed seq gap", "seals remaining access records on sealNow even with no new events", "reports tampering when both subject_access.seq and events_access_hashes.seq are rewritten together", and past-seq-10 (before the eventSeal sealNow and before the sealNow after the "b" writes). Checked against src/integrity-pg/sealer.ts `sealUpTo`/`advance`: catchUp (force=false) returns "waiting" with eventsDone/accessDone false while the tip is not final and sleeps 5 ms, and it seals only when `full`. So under a hold it seals [5] for 7 events and nothing for 2 accesses. sealNow then sees only final rows and seals [2], or the 2 accesses as one seal. The asserted values ([5,2], [0], sealSeq 1, sealCount 1) follow from the fixtures (7 counters with every 5; 2 accesses with every 5). The test does not have to say anything to make them true.
- F5 fixed. `while (isRunning() && written < 2000)` is at :2087, and the comment above the test says so.
- Preference from round 2 taken. The named test retries `eventually(each.step, …)` inside a 20 s deadline loop (:221), with `}, 30_000)` (:235). `early` still asserts toBeUndefined at four events, and a held horizon can only make it more undefined.

Probe (mine, at HEAD). An XID-holding loop `begin; select txid_current(); select pg_sleep(8); commit;` against fw, pid recorded. The holder was confirmed by `pg_current_snapshot()` = 7163854:7163854: with backend_xid 7163854 in pg_stat_activity. I ran the named test and the eight changed sealer tests under it (`-t` filter): 7 pass, 2 fail.
- Pass: "seals nothing until N events…", "sealNow seals what is left", "remaining access records", "past seq 10", "sustained concurrent writers", "upgrades…", and "open writer…".
- Fail: "sealed seq gap" (5047 ms) and "both seq rewritten" (5052 ms). Both hit bun's 5 s default timeout, not an assertion. These are the bounded waits do#4 named in its gaps. The same tests already waited at the base: the base `sealNow` is `sealUpTo(true)`, which also loops on "waiting" with accessDone false while nothing is final. So this is the file-wide 5 s test limit under an 8 s hold, which do#4 also saw in 21 other tests. It is not a one-read assumption. Preference, not open: give these two `}, 30_000)` like their siblings, since they now wait on purpose. I stopped the holder by its pid. Afterwards pg_stat_activity showed 0 holder backends.
- Clean runs: `bun test test/integrity-pg/integrity-pg.test.ts` gave 49 pass, 0 fail in 1.92 s. With FRAMEWORK_PG_DRIVER=bun it gave 49 pass, 0 fail in 3.01 s.

Cost: the concurrent-writers cap keeps a long hold from piling up a backlog (round 2 measured 2003 writes under 8 s). The clean run writes about 270, so it never reaches the cap. In my run, the clean file time was 1.92 s, and the 9 changed tests under the 8 s holder took 59.8 s.

Done-when walk
- "cannot fail because a transaction elsewhere is open; run with a long-held transaction open and it passes": met for the named test, "integrity on Postgres > the sealer > seals nothing until N events are there, then step seals once". It passed under my 8 s XID holder. Round 1 showed the same test fails on the base under a 2 s holder (Expected 5, Received undefined). do#4 reports the whole file at 49/49 under a 3 s holder.
- "bun run check passes": check#4 ran `bun run lint && bun run typecheck && bun run test && bun run test:boundaries` at 7364d07 and passed (3425 tests, then 21). That command is the brief's check.command, the same one the task means.
- Fix items: (1) wait or retry before the second step: done (deadline loop at :221). (2) keep `early` at four: done. (3) check the other sealer tests for the one-read assumption: done (step in past-seq-10 at :1923, the five forced-sealNow sites, concurrent writers).
- What the named test needs in order to fail: `due` undefined after 20 s of retries, or a seal of other than 5 events. With `early` it would also fail if step sealed at four.

Stated gaps: do#4's "21 remaining failures under 8 s are bun's 5 s default" was pushed back. It is the general per-test limit and also holds at the base (reasoning above). The task's Done-when asks this of the named test, which passes. do#2's past-seq-10 split race is closed by F4. do#3's sealNow follow-up is fixed, not filed, so there is no todo to file.
Comments: I read the task file todo/audit-and-integrity/54-the-sealer-s-test-waits-for-the-fifth-event-before-it-steps.md. It has no Comments section (`grep -c "## Comments"` returned 0), and the brief has no pre-start comments. That makes 0 comments and no authors.
Lint: the gate output (01M9YQ4JRAWNK500J3HW260WTY) says "Found 0 warnings and 0 errors"; the base had 0. `bun run lint` (fmt) also printed "All matched files use the correct format."
Not applicable: there is no source change, no new module, no config, and no proof or screenshots.

run 01M9YJETV00A6QZ1SZTJXHWSA0
