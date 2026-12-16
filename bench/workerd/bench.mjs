// Drives the workerd counter. Prints RESULT {json} lines.
//  http_seq   : 1 client, sequential HTTP requests (per-request latency)
//  http_c16   : 16 concurrent clients
//  rpc_loop   : in-worker sequential DO RPC calls, timed from outside as one
//               request (workerd freezes clocks inside the isolate)
const base = "http://127.0.0.1:8787";
const pct = (a, p) => { const s = [...a].sort((x, y) => x - y); return s[Math.min(s.length - 1, Math.floor(s.length * p))]; };
const now = () => Number(process.hrtime.bigint()) / 1e3; // µs

async function hit(mode) { const r = await fetch(`${base}/add?mode=${mode}`); await r.text(); }

async function clients(mode, c, n) {
  for (let i = 0; i < 200; i++) await hit(mode); // warmup
  const lat = []; const t0 = now();
  await Promise.all([...Array(c)].map(async () => {
    for (let i = 0; i < n / c; i++) { const s = now(); await hit(mode); lat.push(now() - s); }
  }));
  const el = (now() - t0) / 1e6;
  console.log("RESULT " + JSON.stringify({ suite: "workerd", test: `http_c${c}`, mode, n: lat.length,
    ops_s: Math.round(lat.length / el), p50_us: pct(lat, .5), p95_us: pct(lat, .95), p99_us: pct(lat, .99) }));
}

async function loop(mode, n, reps) {
  await (await fetch(`${base}/loop?mode=${mode}&n=200`)).text();
  const per = [];
  for (let r = 0; r < reps; r++) {
    const s = now(); await (await fetch(`${base}/loop?mode=${mode}&n=${n}`)).text(); per.push((now() - s) / n);
  }
  console.log("RESULT " + JSON.stringify({ suite: "workerd", test: "rpc_loop", mode, n, reps,
    mean_us_per_call_median: pct(per, .5), min: Math.min(...per), max: Math.max(...per),
    calls_s: Math.round(1e6 / pct(per, .5)) }));
}

for (const mode of ["mem", "disk"]) {
  const n = mode === "mem" ? 5000 : 2000;
  await clients(mode, 1, n);
  await clients(mode, 16, n);
  await loop(mode, mode === "mem" ? 20000 : 2000, 5);
}
