---
title: A Durable Object test call survives a dropped connection to the local workerd
tags: [flake]
caused_by: 01M9EQFZVD3F7KHMTGQZWXXGDC
---
Seen live: the land of framework:32 (run 01M9EQFZVD3F7KHMTGQZWXXGDC, attempt
01M9EVSSRK6P5DMV27J3R4NNBD) was refused by the gate because one test failed:
`the event store on Cloudflare Durable Object > runs immediate transactions and
refuses nesting them across wrappers on the same storage`. The request from
`test/support/durable-object.ts` (`mf.dispatchFetch`) got no HTTP answer: the
connection to Miniflare's local workerd was reset (ECONNRESET). No assertion
failed. The other 13 tests in the file passed against the same workerd.

The same test failed the same way on gates of other branches on 2026-12-09
(attempts 01M9DPMT3BF2CYCPV4BMSXAN9M, 01M9DPPCV8YJ05DKVNMGB55J7B,
01M9DPRAG057QQVWCE7RKVBVCC, 01M9DQZ93QJD9ZSE62CESWQC59,
01M9EBEJDAS6TMEWFQP2Q9476N, 01M9EC2CQTR12S4CD6W8YRZ28W). None of those
branches touched the Durable Object code. Running the file alone (14 tests,
5 times at head and 3 at base) does not reproduce it. It is a flake of the
harness under load, not of the store.

A refused land parks the run until a person answers, so each hit costs a
whole run. Find why workerd drops the connection: the order or load of the
full suite, a shared Miniflare instance, a handler that throws past the
response. Fix the cause. If the cause is outside the framework, make the
harness tell a reset connection apart from a failed assertion and retry the
call once on a fresh object. Pin it with a test that resets the connection
on purpose.
