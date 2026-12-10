/**
 * The campus as a description: one source of tagged events, and no aggregate
 * that owns its rules.
 */
import {
	type SystemDescription,
	describeSystem,
} from "@lemol/framework/inspect";
import { campusSource } from "./domain";

export const describeCampus = (name: string): SystemDescription =>
	describeSystem({ name, sources: [campusSource] });
