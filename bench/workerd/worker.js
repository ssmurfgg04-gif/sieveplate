// Counter Durable Object: the workerd equivalent of builtin:counter.
//   mode=mem  : in-memory field only (like persist_on_turn=false)
//   mode=disk : ctx.storage.put on every add (durable before the response
//               leaves, workerd's output gate — like persist_on_turn=true)
export class Counter {
  constructor(ctx) { this.ctx = ctx; this.n = 0; }
  async add(durable) {
    this.n += 1;
    if (durable) await this.ctx.storage.put("n", this.n);
    return this.n;
  }
  async fetch(req) {
    const u = new URL(req.url);
    return new Response(String(await this.add(u.searchParams.get("mode") === "disk")));
  }
}

export default {
  async fetch(req, env) {
    const u = new URL(req.url);
    const mode = u.searchParams.get("mode") || "mem";
    const stub = env.COUNTER.get(env.COUNTER.idFromName("c-" + mode));
    if (u.pathname === "/loop") {
      // n sequential RPC calls from the worker to the DO (no HTTP per call):
      // the closest analogue of an in-process fabric.call round trip.
      const n = Number(u.searchParams.get("n") || 1000);
      let v = 0;
      for (let i = 0; i < n; i++) v = await stub.add(mode === "disk");
      return new Response(String(v));
    }
    return stub.fetch(req);
  }
};
