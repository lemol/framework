/**
 * The time limit of tests that do a great deal against a real database or a
 * local D1: seconds on a developer's machine, and more than the test
 * runner's five on a slower one. A file whose tests need it says so once,
 * with `setDefaultTimeout(SLOW)`, which holds for that file alone.
 */
export const SLOW = 30_000;
