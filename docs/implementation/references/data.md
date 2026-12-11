# Personal data and integrity

Use the installed `docs/personal-data.md` for the selected store and options. Document the actual fields and obligations even when only one command changes.

## Before the first write

1. Inventory events, commands including queued payloads, snapshots, views, free text and external copies. Map each field to subject, category, purpose, permitted readers, retention trigger and erased representation. Ask when ownership is ambiguous. Prefer opaque subject ids. A pseudonym may still be linkable.
2. Use `personal` with category and codec-valid erased value, set the source's default subject and override per field when necessary. Use `notPersonal` for reviewed nonpersonal fields. Check `describePersonalData`. Test replay on erased values. Declarations alone do not protect storage.
3. Choose `definePolicy` and `checkPolicy` at startup, passing the real sources, snapshots, projections, queues, access and erasure configuration. Strict checks surface undeclared fields. Review command schemas separately. For presets use `layerPrivacy`, inspect `describePrivacy` and resolve conflicts or missing protections explicitly. Tie custom `definePreset` entries to supplied requirements. Separate settings from application and organizational duties. Never infer legal compliance or quietly weaken a preset.
4. Wire `privacy` with `privacy-pg` or `privacy-sqlite` and their matching installers and layers. Apply protection consistently to writers, readers, snapshots, tagged stores and queues. Test stored bytes and decoded reads.

| Need | Choice and executable example |
| --- | --- |
| Destroy readability per subject | `protect: encrypted()`, wrapped `SubjectKeys`, external master key custody, rotation via `rewrapSubjectKeys` and cache invalidation on destruction. See `pg-forget`, `sqlite-forget` and `d1-worker` under examples. |
| Keep values outside history and allow correction | `protect: keptApart()`, separate value store with access controls, `correct` and projection correction hooks. See `examples/pg-kept-apart`. |
| Account for reads | `withAccess` around protected reads, `recordAccess` for direct view reads, `accesses` for review. Authenticate and authorize independently. See `examples/pg-access`. |

Keep raw values out of queue ids, idempotency keys, errors, traces, inspection outputs and operational logs. Set `failureText: "safe"` and hash or omit aggregate ids on spans. Review custom callbacks and exporters too. See `examples/sqlite-tracing`.

## Lifecycle and recovery

- Verify requester and scope. Use `exportEventsOf` plus application-owned copies for export. Enforce restrictions across processing paths. Configure retention anchors, minimums, holds, deferred requests and sweep scheduling from actual requirements. Test timing and hold release as in `examples/pg-retention`.
- Use the store erasure service's `forget` and handle markers in inline and lagging views. Check snapshots, queued messages, indexes, caches and external recipients. Confirm lagging consumers pass the marker and rebuild without resurrection. Test unaffected subjects and subsequent writes for the forgotten subject.
- Exercise the store's `/forget-suite` on synthetic subjects. Scan for distinctive known values with `findPgValues`, `findSqliteValues` or `findSqliteAsyncValues`. A clean scan covers only the supplied strings and visible tables. Account separately for transformed values, backups, replicas, logs and restoration procedures.
- Emit the domain closure event and let consumers process it before stream maintenance. Archive excludes existing events from default log reads and rebuilds while loads still work. Later appends remain possible. Tombstone removes events and snapshot, retaining an id marker and refusing reuse with `StreamDeleted`. Neither operation cleans every copy of a subject.
- For historical clear data see `examples/pg-adopt`. Protect new writes first. Use store-specific `privacy-*/rewrite` adoption or targeted redaction over the matching `eventstore-*/rewrite` facilities. Preserve audit records, verify progress and restartability, invalidate snapshots, rebuild affected derivatives and check backups. Use ordinary events or upcasters for normal domain and schema evolution. Test destructive operations only on disposable fixtures.

## Tamper evidence

Use `integrity` with `integrity-pg` or `integrity-sqlite`. Configure sealing cadence and run the sealer. Protect signing keys, retain independent seals via `onSeal` and schedule `verifyLog`. Track verified positions for events and accesses and the unsealed tail. Review recorded rewrites and tombstones. Verification covers sealed history and depends on trusted evidence. It provides neither confidentiality nor write prevention. Separate writer and maintenance privileges. Reproduce a detected change and an uncovered tail on a fixture as in `examples/pg-tamper`.
