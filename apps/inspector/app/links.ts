const seg = encodeURIComponent;

/** Every address in the app, in one place: the pages and the static build agree. */
export const to = {
	open: () => "/open",
	home: () => "/",
	model: (system: string) => `/s/${seg(system)}`,
	lanes: (system: string) => `/s/${seg(system)}/lanes`,
	catalog: (system: string) => `/s/${seg(system)}/catalog`,
	privacy: (system: string) => `/s/${seg(system)}/privacy`,
	lifecycles: (system: string) => `/s/${seg(system)}/lifecycles`,
	aggregate: (system: string, aggregate: string) =>
		`/s/${seg(system)}/aggregates/${seg(aggregate)}`,
	log: (system: string, recording: string) =>
		`/s/${seg(system)}/r/${seg(recording)}`,
	event: (system: string, recording: string, position: number) =>
		`/s/${seg(system)}/r/${seg(recording)}#p${position}`,
	conversation: (system: string, recording: string, id: string) =>
		`/s/${seg(system)}/r/${seg(recording)}/conversations/${seg(id)}`,
	stream: (system: string, recording: string, type: string, id: string) =>
		`/s/${seg(system)}/r/${seg(recording)}/streams/${seg(type)}/${seg(id)}`,
	subjects: (system: string, recording: string) =>
		`/s/${seg(system)}/r/${seg(recording)}/subjects`,
	subject: (system: string, recording: string, subject: string) =>
		`/s/${seg(system)}/r/${seg(recording)}/subjects/${seg(subject)}`,
	integrity: (system: string, recording: string) =>
		`/s/${seg(system)}/r/${seg(recording)}/integrity`,
	following: (system: string) => `/s/${seg(system)}/following`,
	act: (system: string) => `/s/${seg(system)}/act`,
	actRun: (system: string, action: string) =>
		`/s/${seg(system)}/act/${seg(action)}`,
	operations: (system: string, recording: string) =>
		`/s/${seg(system)}/r/${seg(recording)}/operations`,
};
