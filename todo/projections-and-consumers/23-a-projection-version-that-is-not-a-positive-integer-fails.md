---
title: A projection version that is not a positive integer fails with a DataError,
  not a defect
---
**Why.** `projectionVersionName` throws a `RangeError` for a version such as 0, 1.5 or NaN. `defineProjection` validates, but a `Projection` built by hand, or spread with another `version`, reaches `makePgCommandBusLayer`, `makePgProjector` and `makeSqliteProjector` unchecked, and the throw kills layer construction as a defect instead of a typed error. `retire` already wraps it in `Effect.try`. Found in review.

**What to build.** Validate the version where each of these takes a projection, mapped to `storageError`, as `retire` does.

**Tests first.** Each of the three, given `{ ...projection, version: 0 }`, fails with a `DataError` naming the projection and the version.

**Done when.** No bad version escapes as a defect, and `bun run check` passes.
