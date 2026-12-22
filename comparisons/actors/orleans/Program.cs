// Orleans driver for the actor comparison (same CLI and RESULT lines as the
// Rust ports): bench-orleans <workload|all> [--scale 1.0] [--iters 5] [--warmup 1] [--variant x]
// One co-hosted silo (localhost clustering) and its in-process client.

using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text.Json.Nodes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Orleans;
using Orleans.Configuration;
using Orleans.Hosting;
using OrleansBench;

var raw = args.ToList();
string? Flag(string n) { var i = raw.IndexOf(n); return i >= 0 && i + 1 < raw.Count ? raw[i + 1] : null; }
var all = new[] { "pingpong", "ring", "fanout", "pressure", "supervision", "mixed" };
var first = raw.Count > 0 ? raw[0] : "all";
var workloads = first == "all" ? all : first.Split(',');
double scale = double.Parse(Flag("--scale") ?? "1.0", System.Globalization.CultureInfo.InvariantCulture);
int iters = int.Parse(Flag("--iters") ?? "5");
int warmup = int.Parse(Flag("--warmup") ?? "1");
string variant = Flag("--variant") ?? "";
var p = P.Scaled(scale);

void Logs(ILoggingBuilder l)
{
    l.SetMinimumLevel(LogLevel.Warning);
    // The supervision workload throws on purpose; keep stderr readable.
    l.AddFilter("Orleans", LogLevel.Critical);
}
void Cluster(ClusterOptions o) { o.ClusterId = "actor-compare"; o.ServiceId = "actor-compare"; }

if (first == "dist-server")
{
    // Node B: one silo; its gateway port is what node A's client dials.
    var listen = Flag("--listen") ?? "0.0.0.0:7430";
    int gw = int.Parse(listen.Split(':')[^1]);
    var me = Dns.GetHostAddresses(Dns.GetHostName())
        .FirstOrDefault(a => a.AddressFamily == AddressFamily.InterNetwork && !IPAddress.IsLoopback(a))
        ?? IPAddress.Loopback;
    using var silo = Host.CreateDefaultBuilder()
        .UseOrleans(s => s
            .UseDevelopmentClustering(new IPEndPoint(me, 11111))
            .ConfigureEndpoints(me, 11111, gw, listenOnAnyHostAddress: true)
            .Configure<ClusterOptions>(Cluster))
        .ConfigureLogging(Logs)
        .Build();
    await silo.StartAsync();
    Console.Error.WriteLine($"orleans node b: silo {me}:11111, gateway {gw}");
    Console.WriteLine("READY");
    await Task.Delay(Timeout.Infinite);
    return 0;
}

bool dist = workloads.Contains("distributed");
IHost host;
if (dist)
{
    // Node A: an Orleans client (the usual way an application reaches a
    // remote silo), connected through the silo's gateway.
    var peer = Flag("--peer") ?? "127.0.0.1:7430";
    var hostPart = peer[..peer.LastIndexOf(':')];
    int port = int.Parse(peer[(peer.LastIndexOf(':') + 1)..]);
    var ip = (await Dns.GetHostAddressesAsync(hostPart)).First(a => a.AddressFamily == AddressFamily.InterNetwork);
    host = Host.CreateDefaultBuilder()
        .UseOrleansClient(c => c
            .UseStaticClustering(new IPEndPoint(ip, port))
            .Configure<ClusterOptions>(Cluster))
        .ConfigureLogging(Logs)
        .Build();
    for (int attempt = 0; ; attempt++)
    {
        try { await host.StartAsync(); break; }
        catch when (attempt < 30) { await Task.Delay(1000); }
    }
}
else
{
    host = Host.CreateDefaultBuilder()
        .UseOrleans(s => s.UseLocalhostClustering())
        .ConfigureLogging(Logs)
        .Build();
    await host.StartAsync();
}
var gf = host.Services.GetRequiredService<IGrainFactory>();
// Package version (e.g. 9.1.2), not the assembly version (9.0.0.0).
var version = (typeof(Grain).Assembly
    .GetCustomAttributes(typeof(System.Reflection.AssemblyInformationalVersionAttribute), false)
    .FirstOrDefault() as System.Reflection.AssemblyInformationalVersionAttribute)?.InformationalVersion?.Split('+')[0]
    ?? typeof(Grain).Assembly.GetName().Version?.ToString() ?? "?";
long keyBase = 0;
bool failed = false;

foreach (var w in workloads)
{
    var res = new List<It>();
    string? err = null;
    for (int it = 0; it < warmup + iters; it++)
    {
        keyBase += 10_000_000;
        try
        {
            var r = w switch
            {
                "pingpong" => await PingPong(),
                "ring" => await Ring(),
                "fanout" => await Fanout(),
                "pressure" => await Pressure(),
                "supervision" => await Supervision(),
                "mixed" => await Mixed(),
                "distributed" => await Distributed(),
                _ => throw new ArgumentException($"unknown workload {w}"),
            };
            Console.Error.WriteLine($"orleans {w} it={it} ms={r.Ms:F1} ops={r.Ops}");
            if (it >= warmup) res.Add(r);
        }
        catch (Exception e) { err = e.Message; break; }
    }
    var j = new JsonObject
    {
        ["suite"] = "actor-compare", ["impl"] = "orleans", ["version"] = version,
        ["variant"] = variant, ["workload"] = w, ["scale"] = scale,
        ["params"] = p.Json(w), ["iters"] = iters, ["warmup"] = warmup,
        ["threads"] = Environment.ProcessorCount, ["cpu"] = Util.Cpu(),
    };
    if (err != null)
    {
        failed = true;
        j["error"] = err;
        Console.WriteLine("ERROR " + j.ToJsonString());
        continue;
    }
    var ms = res.Select(r => r.Ms).ToList();
    var med = Util.Pct(ms, 0.5);
    var arr = new JsonArray();
    foreach (var m in ms) arr.Add(m);
    j["samples_ms"] = arr;
    j["median_ms"] = med;
    j["min_ms"] = ms.Min();
    j["max_ms"] = ms.Max();
    long ops = res[^1].Ops;
    j["ops"] = ops;
    j["ops_per_s"] = Math.Round(ops / (med / 1e3));
    foreach (var k in res[0].Extra.Keys)
        j[k] = Util.Pct(res.Select(r => r.Extra[k]).ToList(), 0.5);
    Console.WriteLine("RESULT " + j.ToJsonString());
}
await host.StopAsync();
return failed ? 1 : 0;

// ----------------------------------------------------------------- workloads

async Task<It> PingPong()
{
    var pong = gf.GetGrain<IPP>(keyBase + 1);
    var ping = gf.GetGrain<IPP>(keyBase + 2);
    await pong.SetPeer(ping);
    await ping.SetPeer(pong);
    Sig.Tcs = Sig.NewTcs();
    var sw = Stopwatch.StartNew();
    await ping.Start(p.PpRoundtrips);
    var got = await Sig.Tcs.Task;
    var ms = sw.Elapsed.TotalMilliseconds;
    Util.Check(got == p.PpRoundtrips, $"pingpong count {got}");
    var lat = new List<double>((int)p.PpAsks);
    for (long i = 0; i < p.PpAsks; i++)
    {
        var t = Stopwatch.GetTimestamp();
        var v = await pong.Echo(i);
        lat.Add(Stopwatch.GetElapsedTime(t).TotalMicroseconds);
        Util.Check(v == i + 1, "echo value");
    }
    return new It(ms, 2 * p.PpRoundtrips)
        .With("ask_p50_us", Util.Pct(lat, 0.5))
        .With("ask_p99_us", Util.Pct(lat, 0.99));
}

async Task<It> Ring()
{
    var n = (int)p.RingActors;
    var st = Stopwatch.StartNew();
    var refs = Enumerable.Range(0, n).Select(i => gf.GetGrain<IRing>(keyBase + i)).ToArray();
    await Task.WhenAll(refs.Select((r, i) => r.SetNext(refs[(i + 1) % n])));
    var setup = st.Elapsed.TotalMilliseconds;
    Sig.Tcs = Sig.NewTcs();
    var sw = Stopwatch.StartNew();
    await refs[0].Tok(p.RingHops);
    await Sig.Tcs.Task;
    return new It(sw.Elapsed.TotalMilliseconds, p.RingHops + 1).With("setup_ms", setup);
}

async Task<It> Fanout()
{
    var ws = Enumerable.Range(0, (int)p.FanWorkers).Select(i => gf.GetGrain<IFanW>(keyBase + i)).ToArray();
    await Task.WhenAll(ws.Select(x => x.Init(p.FanWork)));
    var d = gf.GetGrain<IFanD>(keyBase + 9_999_999);
    await d.Init(ws, p.FanRounds);
    Sig.Lat.Clear();
    Sig.Tcs = Sig.NewTcs();
    var sw = Stopwatch.StartNew();
    await d.Start();
    var got = await Sig.Tcs.Task;
    var ms = sw.Elapsed.TotalMilliseconds;
    Util.Check(got == p.FanRounds, $"fanout rounds {got}");
    var lat = Sig.Lat.ToList();
    return new It(ms, 2 * p.FanWorkers * p.FanRounds)
        .With("round_p50_us", Util.Pct(lat, 0.5))
        .With("round_p99_us", Util.Pct(lat, 0.99));
}

async Task<It> Pressure()
{
    long per = p.PrMsgs / p.PrProducers, total = per * p.PrProducers;
    var cons = gf.GetGrain<ICons>(keyBase);
    Sig.Backlog = new Backlog();
    await cons.Init(p.PrWork, total);
    Sig.Tcs = Sig.NewTcs();
    using var rss = new RssPeak();
    var sw = Stopwatch.StartNew();
    var producers = Enumerable.Range(0, (int)p.PrProducers).Select(pi => Task.Run(async () =>
    {
        for (long i = 0; i < per; i++)
        {
            // Awaited call: at most one message in flight per producer.
            await cons.Item(pi * per + i);
            Sig.Backlog.OnSend();
        }
    })).ToArray();
    await Task.WhenAll(producers);
    await Sig.Tcs.Task;
    var ms = sw.Elapsed.TotalMilliseconds;
    return new It(ms, total)
        .With("peak_rss_mib", rss.StopMib())
        .With("max_backlog", Sig.Backlog.Max)
        .With("bounded", 1);
}

async Task<It> Supervision()
{
    var w = gf.GetGrain<IWorker>(keyBase);
    await w.Init(p.SupPoisonEvery);
    Interlocked.Exchange(ref Sig.Processed, 0);
    Interlocked.Exchange(ref Sig.Failures, 0);
    var sw = Stopwatch.StartNew();
    for (long i = 1; i <= p.SupMsgs; i++) await w.Job(i);
    await w.Flush();
    var ms = sw.Elapsed.TotalMilliseconds;
    long expect = p.SupMsgs - p.SupMsgs / p.SupPoisonEvery;
    long got = Interlocked.Read(ref Sig.Processed);
    long f = Interlocked.Read(ref Sig.Failures);
    return new It(ms, p.SupMsgs)
        .With("restarts", 0)
        .With("failures_handled", f)
        .With("lost", Math.Max(0, expect - got))
        .With("resent", 0);
}

async Task<It> Mixed()
{
    var stats = gf.GetGrain<IStats>(keyBase + 9_999_999);
    await stats.Get();
    using var rss = new RssPeak();
    var sw = Stopwatch.StartNew();
    var clients = Enumerable.Range(0, (int)p.MixClients).Select(ci => Task.Run(async () =>
    {
        var lat = new List<double>((int)p.MixSessions);
        for (long si = 0; si < p.MixSessions; si++)
        {
            var t = Stopwatch.GetTimestamp();
            var s = gf.GetGrain<ISession>(keyBase + ci * p.MixSessions + si);
            for (long k = 1; k <= 3; k++) await s.Add(ci * 1_000_003 + si * 7 + k);
            GC.KeepAlive(await s.Compute(p.MixWork, stats));
            await s.Close();
            lat.Add(Stopwatch.GetElapsedTime(t).TotalMicroseconds);
        }
        return lat;
    })).ToArray();
    var lats = (await Task.WhenAll(clients)).SelectMany(x => x).ToList();
    var ms = sw.Elapsed.TotalMilliseconds;
    var mib = rss.StopMib();
    long total = p.MixClients * p.MixSessions;
    // Records are one-way; give the last ones a moment to land.
    long n = 0;
    for (int tries = 0; tries < 200 && (n = await stats.Get()) < total; tries++) await Task.Delay(10);
    Util.Check(n == total, $"stats recorded {n} of {total}");
    return new It(ms, total)
        .With("session_p50_us", Util.Pct(lats, 0.5))
        .With("session_p99_us", Util.Pct(lats, 0.99))
        .With("peak_rss_mib", mib);
}

async Task<It> Distributed()
{
    var echo = gf.GetGrain<IPP>(1);
    var sink = gf.GetGrain<IStats>(2);
    var lat = new List<double>((int)p.DistAsks);
    var sw = Stopwatch.StartNew();
    for (long i = 0; i < p.DistAsks; i++)
    {
        var t = Stopwatch.GetTimestamp();
        var v = await echo.Echo(i);
        lat.Add(Stopwatch.GetElapsedTime(t).TotalMicroseconds);
        Util.Check(v == i + 1, "remote echo value");
    }
    var ms = sw.Elapsed.TotalMilliseconds;
    long before = await sink.Get();
    var fl = Stopwatch.StartNew();
    for (long i = 0; i < p.DistFlood; i++) await sink.Record();
    // One-way calls carry no ordering promise relative to the next call:
    // poll until all of them have been handled.
    long after;
    while ((after = await sink.Get()) - before < p.DistFlood && fl.Elapsed.TotalSeconds < 120) await Task.Delay(1);
    var floodS = fl.Elapsed.TotalSeconds;
    Util.Check(after - before == p.DistFlood, $"sink saw {after - before} of {p.DistFlood}");
    return new It(ms, p.DistAsks)
        .With("ask_p50_us", Util.Pct(lat, 0.5))
        .With("ask_p99_us", Util.Pct(lat, 0.99))
        .With("flood_msgs_per_s", p.DistFlood / floodS);
}

// ------------------------------------------------------------------- helpers

record It(double Ms, long Ops)
{
    public Dictionary<string, double> Extra { get; } = new();
    public It With(string k, double v) { Extra[k] = v; return this; }
}

record P(long PpRoundtrips, long PpAsks, long RingActors, long RingHops, long FanWorkers,
         long FanRounds, long FanWork, long PrProducers, long PrMsgs, long PrWork, long PrCapacity,
         long SupMsgs, long SupPoisonEvery, long MixClients, long MixSessions, long MixWork,
         long DistAsks, long DistFlood)
{
    public static P Scaled(double f)
    {
        long S(long v) => Math.Max(1, (long)Math.Round(v * f, MidpointRounding.AwayFromZero));
        return new P(S(200_000), S(20_000), 1_000, S(1_000_000), 1_000, S(100), 100, 16,
                     Math.Max(S(1_000_000), 16), 200, 1_024, Math.Max(S(200_000), 1_000), 1_000,
                     64, S(1_000), 1_000, S(20_000), S(200_000));
    }

    public JsonObject Json(string w) => w switch
    {
        "pingpong" => new() { ["roundtrips"] = PpRoundtrips, ["asks"] = PpAsks },
        "ring" => new() { ["actors"] = RingActors, ["hops"] = RingHops },
        "fanout" => new() { ["workers"] = FanWorkers, ["rounds"] = FanRounds, ["work"] = FanWork },
        "pressure" => new() { ["producers"] = PrProducers, ["msgs"] = PrMsgs, ["work"] = PrWork, ["capacity"] = PrCapacity },
        "supervision" => new() { ["msgs"] = SupMsgs, ["poison_every"] = SupPoisonEvery },
        "mixed" => new() { ["clients"] = MixClients, ["sessions_per_client"] = MixSessions, ["work"] = MixWork },
        "distributed" => new() { ["asks"] = DistAsks, ["flood"] = DistFlood },
        _ => new(),
    };
}

static class Util
{
    public static double Pct(List<double> v, double p)
    {
        if (v.Count == 0) return double.NaN;
        var s = v.OrderBy(x => x).ToList();
        int i = Math.Clamp((int)Math.Ceiling(p * s.Count), 1, s.Count) - 1;
        return s[i];
    }

    public static void Check(bool ok, string what)
    {
        if (!ok) throw new InvalidOperationException(what);
    }

    public static string Cpu()
    {
        try
        {
            var l = File.ReadLines("/proc/cpuinfo").FirstOrDefault(x => x.StartsWith("model name"));
            return l?.Split(':', 2)[1].Trim() ?? "";
        }
        catch { return ""; }
    }

    public static long Rss()
    {
        try
        {
            var l = File.ReadLines("/proc/self/status").FirstOrDefault(x => x.StartsWith("VmRSS:"));
            return l == null ? 0 : long.Parse(l.Split(' ', StringSplitOptions.RemoveEmptyEntries)[1]) * 1024;
        }
        catch { return 0; }
    }
}

/// Samples RSS every 5 ms and keeps the peak (same as the Rust RssPeak).
sealed class RssPeak : IDisposable
{
    private readonly long _base = Util.Rss();
    private long _peak;
    private volatile bool _stop;
    private readonly Thread _t;

    public RssPeak()
    {
        _peak = _base;
        _t = new Thread(() =>
        {
            while (!_stop)
            {
                var r = Util.Rss();
                if (r > _peak) _peak = r;
                Thread.Sleep(5);
            }
        }) { IsBackground = true };
        _t.Start();
    }

    public double StopMib()
    {
        _stop = true;
        _t.Join();
        return Math.Max(0, Math.Max(_peak, Util.Rss()) - _base) / (1024.0 * 1024.0);
    }

    public void Dispose() { _stop = true; }
}
