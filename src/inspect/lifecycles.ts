import type { SubjectStatus } from "@lemol/framework/core";
import type { Lifecycle } from "./contract";

/** A subject's states, held to the union the stores answer with. */
const subjectStates = {
	active: "active",
	restricted: "restricted",
	forgotten: "forgotten",
} as const satisfies { readonly [S in SubjectStatus]: S };

/** An erasure request's states, as the ledger names them. */
const requestStates = {
	open: "open",
	deferred: "deferred",
	held: "held",
	done: "done",
} as const;

/**
 * The state machines the framework itself owns, with each operation an
 * application can call as a transition of one of them. A domain's state is
 * data and has no such picture; these are finite, and drawn exactly.
 */
export const frameworkLifecycles: ReadonlyArray<Lifecycle> = [
	{
		id: "subject",
		title: "A data subject",
		summary:
			"Whose data an event holds. Every change of status is a marker on the subject's own stream, so a read model hears it in log order.",
		states: [
			{
				id: subjectStates.active,
				label: "Active",
				note: "Declared fields are stored, read and written as wired.",
				initial: true,
			},
			{
				id: subjectStates.restricted,
				label: "Restricted",
				note: "The data stays. A dispatch that would append the subject's declared data is refused, unless its command is allowed under restriction.",
			},
			{
				id: subjectStates.forgotten,
				label: "Forgotten",
				note: "Keys destroyed or kept-apart rows deleted, snapshots gone. Loads read erased values and new writes are refused.",
				terminal: true,
			},
		],
		transitions: [
			{
				from: subjectStates.active,
				to: subjectStates.restricted,
				operation: "restrict",
				marker: "SubjectRestricted",
				note: "GDPR Art. 18. Run again, it appends nothing.",
			},
			{
				from: subjectStates.restricted,
				to: subjectStates.active,
				operation: "liftRestriction",
				marker: "SubjectRestrictionLifted",
				note: "Restores dispatch.",
			},
			{
				from: subjectStates.active,
				to: subjectStates.forgotten,
				operation: "forget",
				marker: "SubjectForgotten",
				note: "One transaction: the marker, the keys, the snapshots, the inline read models' forget.",
			},
			{
				from: subjectStates.restricted,
				to: subjectStates.forgotten,
				operation: "forget",
				marker: "SubjectForgotten",
				note: "A restricted subject is forgotten the same way.",
			},
			{
				from: subjectStates.active,
				to: subjectStates.restricted,
				operation: "forget (inside keepAtLeast)",
				marker: "SubjectRestricted",
				note: "A duty to keep still runs: nothing is erased, the subject is restricted and the request deferred until the minimum ends.",
			},
		],
	},
	{
		id: "erasure-request",
		title: "An erasure request",
		summary:
			"The ledger of who asked to be forgotten and when it was met: a subject's id and dates, nothing else.",
		states: [
			{
				id: requestStates.open,
				label: "Open",
				note: "Received, waiting on nobody but the controller.",
				initial: true,
			},
			{
				id: requestStates.deferred,
				label: "Deferred",
				note: "A retention rule's minimum still runs. The sweeper completes it on that date.",
			},
			{
				id: requestStates.held,
				label: "Held",
				note: "A hold stands over the subject. Nothing is erased until it is released.",
			},
			{
				id: requestStates.done,
				label: "Done",
				note: "Erased, with the date it was first met kept as evidence.",
				terminal: true,
			},
		],
		transitions: [
			{
				from: requestStates.open,
				to: requestStates.done,
				operation: "forget",
				note: "Closes the ledger's entry in the forgetting transaction.",
			},
			{
				from: requestStates.open,
				to: requestStates.deferred,
				operation: "forget (inside keepAtLeast)",
				note: "Answers deferred, with the date the latest minimum ends.",
			},
			{
				from: requestStates.deferred,
				to: requestStates.done,
				operation: "sweep",
				note: "The retention sweeper forgets once the date has passed.",
			},
			{
				from: requestStates.open,
				to: requestStates.held,
				operation: "placeHold",
				marker: "SubjectHoldPlaced",
				note: "GDPR Art. 17(3)(e). forget, the sweeper, tombstone and redact fail with OnHold.",
			},
			{
				from: requestStates.deferred,
				to: requestStates.held,
				operation: "placeHold",
				marker: "SubjectHoldPlaced",
				note: "A hold outranks a date.",
			},
			{
				from: requestStates.held,
				to: requestStates.open,
				operation: "releaseHold",
				marker: "SubjectHoldReleased",
				note: "What was waiting runs on the next forget or sweep.",
			},
		],
	},
	{
		id: "stream",
		title: "An aggregate's stream",
		summary:
			"How an aggregate's events end. The domain says goodbye with an event of its own first; the store cannot know its closing shape.",
		states: [
			{
				id: "live",
				label: "Live",
				note: "Loaded, appended to, read by every consumer and rebuild.",
				initial: true,
			},
			{
				id: "archived",
				label: "Archived",
				note: "Its events stay in the log, flagged, and a rebuild leaves them out.",
			},
			{
				id: "tombstoned",
				label: "Tombstoned",
				note: "Events and snapshot gone for good. The id is reserved: load and save fail with StreamDeleted.",
				terminal: true,
			},
		],
		transitions: [
			{
				from: "live",
				to: "archived",
				operation: "archive",
				note: "By hand, or by a retention rule whose end is archive.",
			},
			{
				from: "live",
				to: "tombstoned",
				operation: "tombstone",
				note: "Refused while a hold stands over the aggregate.",
			},
			{
				from: "archived",
				to: "tombstoned",
				operation: "tombstone",
				note: "An archived stream can still be removed.",
			},
		],
	},
	{
		id: "value",
		title: "A declared value",
		summary:
			"What happens to one field declared personal, from the moment it is stored. The log keeps its place and its order whatever becomes of the value.",
		states: [
			{
				id: "stored",
				label: "Stored",
				note: "In the clear, sealed under its subject's key, or kept apart from the log, as the source is wired.",
				initial: true,
			},
			{
				id: "corrected",
				label: "Corrected",
				note: "The kept-apart row holds the new value; the old one is in no table.",
			},
			{
				id: "erased",
				label: "Erased",
				note: "Unreadable: its key is destroyed or its row deleted. A load reads the declared erased value in its place.",
			},
			{
				id: "scrubbed",
				label: "Scrubbed",
				note: "The sealed bytes themselves are overwritten in the stored payload.",
				terminal: true,
			},
			{
				id: "redacted",
				label: "Redacted",
				note: "One event's payload rewritten in place, recorded in event_rewrites by hash, never by value.",
				terminal: true,
			},
		],
		transitions: [
			{
				from: "stored",
				to: "corrected",
				operation: "correct",
				marker: "SubjectCorrected",
				note: "GDPR Art. 16. The marker names what was addressed, never the value.",
			},
			{
				from: "corrected",
				to: "erased",
				operation: "forget",
				marker: "SubjectForgotten",
				note: "A corrected value is forgotten like any other.",
			},
			{
				from: "stored",
				to: "erased",
				operation: "forget",
				marker: "SubjectForgotten",
				note: "Or a retention rule whose end is forget-subject, through the sweeper.",
			},
			{
				from: "erased",
				to: "scrubbed",
				operation: "forget({ scrub: true })",
				note: "For a regime that wants the ciphertext gone as well as the key.",
			},
			{
				from: "stored",
				to: "redacted",
				operation: "redact",
				note: "For a value that should never have been stored: a card number in a note.",
			},
		],
	},
	{
		id: "consumer",
		title: "A consumer behind a checkpoint",
		summary:
			"A projector, a process manager or a subscription: it reads the log in order and keeps its place. One failing aggregate does not stop the others.",
		states: [
			{
				id: "catching-up",
				label: "Catching up",
				note: "Behind the tip. Lag is the age of the oldest event it has not handled.",
				initial: true,
			},
			{
				id: "current",
				label: "Current",
				note: "At the tip, waiting for the next event.",
			},
			{
				id: "parked",
				label: "Parked aggregate",
				note: "An event of one aggregate kept failing: that aggregate's events wait, in order, while the rest move on.",
			},
		],
		transitions: [
			{
				from: "catching-up",
				to: "current",
				operation: "step",
				note: "Each batch commits its work and its checkpoint together.",
			},
			{
				from: "current",
				to: "catching-up",
				operation: "append",
				note: "A dispatch stored events it has not seen.",
			},
			{
				from: "catching-up",
				to: "parked",
				operation: "step (handler fails)",
				note: "After its retries, the event is a dead letter and its aggregate is parked.",
			},
			{
				from: "parked",
				to: "catching-up",
				operation: "retryParked",
				note: "Once the handler is fixed, the waiting events are applied in order.",
			},
			{
				from: "current",
				to: "catching-up",
				operation: "rebuild",
				note: "Resets the read model and replays the log into it.",
			},
		],
	},
	{
		id: "projection-version",
		title: "A read model's version",
		summary:
			"A read model changes shape beside the live one: a new version builds from the start of the log into tables of its own.",
		states: [
			{
				id: "building",
				label: "Building",
				note: "Reads from the beginning, behind a checkpoint of its own.",
				initial: true,
			},
			{
				id: "live",
				label: "Live",
				note: "Updated inline, in the transaction of the dispatch that wrote its events.",
			},
			{
				id: "retired",
				label: "Retired",
				note: "No longer written. Its tables are the application's to drop.",
				terminal: true,
			},
		],
		transitions: [
			{
				from: "building",
				to: "live",
				operation: "markInline",
				note: "Once it has caught up, the new version goes live inline.",
			},
			{
				from: "live",
				to: "retired",
				operation: "remove",
				note: "The old version's checkpoint is removed when the new one is live.",
			},
		],
	},
	{
		id: "message",
		title: "A queued message",
		summary:
			"A command for a worker, a delayed command, or an outbox message: stored in the transaction that decided it, delivered at least once.",
		states: [
			{
				id: "scheduled",
				label: "Scheduled",
				note: "Waits until its time: a delay measured from the event that caused it.",
			},
			{
				id: "waiting",
				label: "Waiting",
				note: "Due, and not yet taken by a worker.",
				initial: true,
			},
			{
				id: "delivering",
				label: "Delivering",
				note: "Leased by one worker; another takes it if the lease runs out.",
			},
			{
				id: "done",
				label: "Done",
				note: "Handled. The cleanup removes it later.",
				terminal: true,
			},
			{
				id: "cancelled",
				label: "Cancelled",
				note: "Withdrawn before it ran.",
				terminal: true,
			},
			{
				id: "dead",
				label: "Dead",
				note: "Out of attempts, kept for a person to look at.",
				terminal: true,
			},
		],
		transitions: [
			{
				from: "scheduled",
				to: "waiting",
				operation: "due",
				note: "Its time has come.",
			},
			{
				from: "scheduled",
				to: "cancelled",
				operation: "cancel",
				note: "A payment withdraws the timeout that would have cancelled its order.",
			},
			{
				from: "waiting",
				to: "delivering",
				operation: "deliver",
				note: "Any node's worker takes it.",
			},
			{
				from: "delivering",
				to: "done",
				operation: "handled",
				note: "The handler's work and the message's end commit together.",
			},
			{
				from: "delivering",
				to: "waiting",
				operation: "retry",
				note: "The handler failed with attempts left.",
			},
			{
				from: "delivering",
				to: "dead",
				operation: "give up",
				note: "The handler failed on its last attempt.",
			},
		],
	},
	{
		id: "integrity",
		title: "An event's evidence",
		summary:
			"Tamper evidence over the log: each event hashed, the log sealed every few events, the seal signed and kept outside the database.",
		states: [
			{
				id: "appended",
				label: "Appended",
				note: "Stored, hashed, past the last seal: a change here goes unseen.",
				initial: true,
			},
			{
				id: "sealed",
				label: "Sealed",
				note: "Covered by a signed seal that chains to the one before.",
			},
			{
				id: "sound",
				label: "Verified",
				note: "Its hash and its seal agree with the stored row.",
			},
			{
				id: "broken",
				label: "Broken",
				note: "Altered or missing: the report names the position.",
				terminal: true,
			},
		],
		transitions: [
			{
				from: "appended",
				to: "sealed",
				operation: "seal",
				note: "The sealer follows the log like any consumer.",
			},
			{
				from: "sealed",
				to: "sound",
				operation: "verifyLog",
				note: "A recorded rewrite or tombstone is accounted for, not a break.",
			},
			{
				from: "sealed",
				to: "broken",
				operation: "verifyLog",
				note: "A row changed or deleted by SQL after its seal.",
			},
		],
	},
];
