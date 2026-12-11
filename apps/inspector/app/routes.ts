import { get, post, route } from "remix/routes";

/**
 * The pages, and the two forms they post. A server answers them, and so does
 * a page that holds the inspector itself. A form's address can be asked for
 * again without the form, by the way back or by loading the page again:
 * that is answered with the page the form is on.
 */
export const routes = route({
	home: get("/"),
	open: post("/open"),
	openAgain: get("/open"),
	model: get("/s/:system"),
	lanes: get("/s/:system/lanes"),
	catalog: get("/s/:system/catalog"),
	privacy: get("/s/:system/privacy"),
	lifecycles: get("/s/:system/lifecycles"),
	act: get("/s/:system/act"),
	actRun: post("/s/:system/act/:action"),
	actAgain: get("/s/:system/act/:action"),
	aggregate: get("/s/:system/aggregates/:aggregate"),
	log: get("/s/:system/r/:recording"),
	conversation: get("/s/:system/r/:recording/conversations/:conversation"),
	stream: get("/s/:system/r/:recording/streams/:type/:id"),
	subjects: get("/s/:system/r/:recording/subjects"),
	subject: get("/s/:system/r/:recording/subjects/:subject"),
	integrity: get("/s/:system/r/:recording/integrity"),
	operations: get("/s/:system/r/:recording/operations"),
});

/**
 * What only a server answers: the files beside the pages, and a followed
 * system's stream passed through. A build writes the files out instead.
 */
export const served = route({
	styles: get("/inspector.css"),
	fonts: get("/fonts/*file"),
	following: get("/s/:system/following"),
	assets: get("/assets/*path"),
});
