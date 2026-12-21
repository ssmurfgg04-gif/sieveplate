// Orleans grains for the actor comparison workloads.
// Spec: comparisons/actors/README.md. Mirrors the Rust ports: actor-to-actor
// sends are [OneWay] grain calls (tells), asks are awaited grain calls.

using System.Collections.Concurrent;
using Orleans;
using Orleans.Concurrency;

namespace OrleansBench;

/// Completion signals and shared counters (the silo is co-hosted in this
/// process, so grains can reach them, as the Rust ports use channels).
public static class Sig
{
    public static TaskCompletionSource<long> Tcs = NewTcs();
    public static ConcurrentQueue<double> Lat = new();
    public static long Processed;
    public static long Failures;
    public static Backlog Backlog = new();

    public static TaskCompletionSource<long> NewTcs() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public static void Done(long v) => Tcs.TrySetResult(v);

    public static ulong Work(ulong seed, ulong iters)
    {
        ulong x = seed | 1;
        for (ulong i = 0; i < iters; i++)
        {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
        }
        return x;
    }
}

public sealed class Backlog
{
    public long Sent;
    public long DoneCount;
    public long Max;

    public void OnSend()
    {
        long s = Interlocked.Increment(ref Sent);
        if ((s & 63) == 0)
        {
            long d = Interlocked.Read(ref DoneCount);
            long b = s - d;
            long m;
            while (b > (m = Interlocked.Read(ref Max)))
            {
                if (Interlocked.CompareExchange(ref Max, b, m) == m) break;
            }
        }
    }

    public long OnDone() => Interlocked.Increment(ref DoneCount);
}

// ---------------------------------------------------------------- pingpong

public interface IPP : IGrainWithIntegerKey
{
    Task SetPeer(IPP peer);
    Task Start(long n);
    [OneWay] Task Ping(IPP from);
    [OneWay] Task Pong();
    Task<long> Echo(long v);
}

public sealed class PPGrain : Grain, IPP
{
    private IPP? _peer;
    private long _count, _n;

    public Task SetPeer(IPP peer) { _peer = peer; return Task.CompletedTask; }

    public Task Start(long n)
    {
        _n = n;
        _count = 1;
        _ = _peer!.Ping(this.AsReference<IPP>());
        return Task.CompletedTask;
    }

    public Task Ping(IPP from) { _ = from.Pong(); return Task.CompletedTask; }

    public Task Pong()
    {
        if (_count == _n) Sig.Done(_count);
        else { _count++; _ = _peer!.Ping(this.AsReference<IPP>()); }
        return Task.CompletedTask;
    }

    public Task<long> Echo(long v) => Task.FromResult(v + 1);
}

// -------------------------------------------------------------------- ring

public interface IRing : IGrainWithIntegerKey
{
    Task SetNext(IRing next);
    [OneWay] Task Tok(long hops);
}

public sealed class RingGrain : Grain, IRing
{
    private IRing? _next;

    public Task SetNext(IRing next) { _next = next; return Task.CompletedTask; }

    public Task Tok(long hops)
    {
        if (hops == 0) Sig.Done(1);
        else _ = _next!.Tok(hops - 1);
        return Task.CompletedTask;
    }
}

// ------------------------------------------------------------------ fanout

public interface IFanW : IGrainWithIntegerKey
{
    Task Init(long work);
    [OneWay] Task Work(long seed, IFanD from);
}

public interface IFanD : IGrainWithIntegerKey
{
    Task Init(IFanW[] workers, long rounds);
    Task Start();
    [OneWay] Task Done(long v);
}

public sealed class FanWGrain : Grain, IFanW
{
    private ulong _acc, _work;

    public Task Init(long work) { _work = (ulong)work; return Task.CompletedTask; }

    public Task Work(long seed, IFanD from)
    {
        _acc = unchecked(_acc + Sig.Work((ulong)seed ^ _acc, _work));
        _ = from.Done((long)_acc);
        return Task.CompletedTask;
    }
}

public sealed class FanDGrain : Grain, IFanD
{
    private IFanW[] _workers = Array.Empty<IFanW>();
    private long _pending, _round, _rounds, _acc;
    private long _t0;

    public Task Init(IFanW[] workers, long rounds)
    {
        _workers = workers;
        _rounds = rounds;
        return Task.CompletedTask;
    }

    public Task Start() { Scatter(); return Task.CompletedTask; }

    private void Scatter()
    {
        _pending = _workers.Length;
        _t0 = System.Diagnostics.Stopwatch.GetTimestamp();
        var me = this.AsReference<IFanD>();
        foreach (var w in _workers) _ = w.Work(_round, me);
    }

    public Task Done(long v)
    {
        _acc ^= v;
        if (--_pending == 0)
        {
            Sig.Lat.Enqueue(System.Diagnostics.Stopwatch.GetElapsedTime(_t0).TotalMicroseconds);
            if (++_round == _rounds) Sig.Done(_round);
            else Scatter();
        }
        return Task.CompletedTask;
    }
}

// ---------------------------------------------------------------- pressure

public interface ICons : IGrainWithIntegerKey
{
    Task Init(long work, long total);
    // Not [OneWay]: Orleans has no bounded mailbox, so producers await each
    // call and the number in flight is bounded by the producer count. A
    // one-way flood (first run, Dec 21) queued ~900k messages, grew RSS by
    // ~600 MiB and fell to ~5k msgs/s.
    Task Item(long v);
}

public sealed class ConsGrain : Grain, ICons
{
    private ulong _acc, _work;
    private long _total;

    public Task Init(long work, long total) { _work = (ulong)work; _total = total; return Task.CompletedTask; }

    public Task Item(long v)
    {
        _acc = unchecked(_acc + Sig.Work((ulong)v ^ _acc, _work));
        if (Sig.Backlog.OnDone() == _total) Sig.Done((long)_acc);
        return Task.CompletedTask;
    }
}

// ------------------------------------------------------------- supervision

public interface IWorker : IGrainWithIntegerKey
{
    Task Init(long poisonEvery);
    [OneWay] Task Job(long i);
    Task Flush();
}

public sealed class WorkerGrain : Grain, IWorker
{
    private long _poisonEvery = 1000;

    public Task Init(long poisonEvery) { _poisonEvery = poisonEvery; return Task.CompletedTask; }

    public Task Job(long i)
    {
        if (i % _poisonEvery == 0)
        {
            // Orleans' failure model: the exception goes back to the caller
            // (dropped for one-way calls) and the activation keeps running.
            Interlocked.Increment(ref Sig.Failures);
            throw new InvalidOperationException($"poison {i}");
        }
        Interlocked.Increment(ref Sig.Processed);
        return Task.CompletedTask;
    }

    public Task Flush() => Task.CompletedTask;
}

// ------------------------------------------------------------------- mixed

public interface IStats : IGrainWithIntegerKey
{
    [OneWay] Task Record();
    Task<long> Get();
}

public sealed class StatsGrain : Grain, IStats
{
    private long _n;
    public Task Record() { _n++; return Task.CompletedTask; }
    public Task<long> Get() => Task.FromResult(_n);
}

public interface ISession : IGrainWithIntegerKey
{
    [OneWay] Task Add(long v);
    Task<long> Compute(long work, IStats stats);
    Task Close();
}

public sealed class SessionGrain : Grain, ISession
{
    private ulong _acc;

    public Task Add(long v) { _acc = unchecked(_acc + (ulong)v); return Task.CompletedTask; }

    public Task<long> Compute(long work, IStats stats)
    {
        var v = Sig.Work(_acc, (ulong)work);
        _ = stats.Record();
        return Task.FromResult((long)v);
    }

    // Grains are virtual: the first call activates one, and this is how an
    // activation is retired once its session ends.
    public Task Close() { DeactivateOnIdle(); return Task.CompletedTask; }
}
