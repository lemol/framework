---
title: The sealer's test waits for the fifth event before it steps
tags: [flake]
caused_by: 01M9DZG8V9VPNBM7ZSQV59GRQA
---
Seen live: the land of framework:52 (run 01M9KP4JC14AD6ZMS9QVEMESB8, land attempt 01M9KQD1J6JPP2GGJYRFKSTY1H) was also refused by the gate on `test/integrity-pg/integrity-pg.test.ts:220` ("integrity on Postgres > the sealer > seals nothing until N events are there, then step seals once"): `due` was `undefined` where it should have been a seal of 5 events. 52's diff touches nothing in integrity.

Cause, from AGENTS.md's rule and not yet probed: the test writes the fifth event and calls `step` once right away. The sealer reads up to the reader's horizon, and another transaction anywhere in the `fw` database (another run's gate was running then) can hold that horizon back, so the one read sees four events and seals nothing. The rule says a test waits for a position (`catchUp`, `reader.tip`) instead of asserting what one read returns.

Fix: before the second `step`, wait until the reader's tip reaches the fifth event's position, or retry `step` until it seals or the wait runs out. Keep `early` asserting that nothing is sealed at four. Check the other sealer tests in the file for the same one-read assumption.

Done when the test cannot fail because a transaction elsewhere is open: run it with a long-held transaction open in another schema and it passes. `bun run check` passes.
