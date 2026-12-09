declare module "cloudflare:workers" {
	export class DurableObject<Env = unknown> {
		protected readonly ctx: {
			readonly storage: import("@lemol/framework/eventstore-do").DurableObjectStorageLike;
		};
		protected readonly env: Env;
		constructor(ctx: unknown, env: Env);
	}
}
