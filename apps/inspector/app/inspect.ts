/**
 * The one edge between the viewer and the package: the contract a bundle is
 * written in, and the text diagrams made from it. The served pages' browser
 * entry imports none of it; the page that holds the inspector loads it all.
 */
export * from "../../../src/inspect/index.ts";
