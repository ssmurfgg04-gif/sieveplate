package bench;

import akka.actor.AbstractActor;
import akka.actor.ActorRef;
import akka.actor.ActorSystem;
import akka.actor.Props;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Akka (classic actors, default dispatcher) port of six Savina benchmarks
 * (shamsimam/savina): PingPong, ThreadRing, Counting, Fork-Join throughput,
 * Chameneos, Big. Logic follows the Savina *AkkaActorBenchmark.scala sources;
 * parameters are the Savina *Config.java defaults.
 *
 * Timing boundary is identical to `sieveplate-validate savina`: actor
 * creation + neighbour wiring is untimed setup; the timed region runs from
 * the first kick-off message to the completion latch. One ActorSystem is
 * reused for all iterations (Savina creates one per iteration, inside the
 * timed region; we exclude that on both sides).
 *
 * Output: one "RESULT {json}" line per benchmark, same schema as the Rust side.
 */
public final class SavinaAkka {
    static int PP_N = 40_000, TR_N = 100, TR_R = 100_000, CNT_N = 1_000_000,
            FJ_N = 10_000, FJ_A = 60, CH_C = 100, CH_M = 200_000, BIG_N = 20_000, BIG_W = 120;

    static volatile CountDownLatch latch;
    static final AtomicLong value = new AtomicLong();

    static void done(long v) {
        value.set(v);
        latch.countDown();
    }

    // ---------- messages ----------
    static final class Peers { final ActorRef[] a; Peers(ActorRef[] a) { this.a = a; } }
    static final Object START = "start", PING = "ping", PONG = "pong", INC = "inc", GET = "get", M = "m",
            MORE = "more", EXIT = "exit";
    static final class Tok { final int h; Tok(int h) { this.h = h; } }
    static final class Meet { final int id; final int color; final ActorRef sender;
        Meet(int id, int color, ActorRef s) { this.id = id; this.color = color; this.sender = s; } }
    static final class Chg { final int color; Chg(int c) { color = c; } }
    static final class Count { final int c; Count(int c) { this.c = c; } }
    static final class BigPing { final int from; BigPing(int f) { from = f; } }

    // ---------- PingPong ----------
    static final class Ping extends AbstractActor {
        int left; ActorRef pong;
        Ping(int n) { left = n; }
        public Receive createReceive() {
            return receiveBuilder()
                .match(Peers.class, p -> pong = p.a[0])
                .matchEquals(START, m -> { pong.tell(PING, self()); left--; })
                .matchEquals(PONG, m -> { if (left == 0) done(1); else { pong.tell(PING, self()); left--; } })
                .build();
        }
    }
    static final class Pong extends AbstractActor {
        public Receive createReceive() {
            return receiveBuilder().matchEquals(PING, m -> sender().tell(PONG, self())).build();
        }
    }

    // ---------- ThreadRing ----------
    static final class Ring extends AbstractActor {
        ActorRef next;
        public Receive createReceive() {
            return receiveBuilder()
                .match(Peers.class, p -> next = p.a[0])
                .match(Tok.class, t -> { if (t.h == 0) done(1); else next.tell(new Tok(t.h - 1), self()); })
                .build();
        }
    }

    // ---------- Counting ----------
    static final class Producer extends AbstractActor {
        ActorRef counter;
        public Receive createReceive() {
            return receiveBuilder()
                .match(Peers.class, p -> counter = p.a[0])
                .matchEquals(START, m -> {
                    for (int i = 0; i < CNT_N; i++) counter.tell(INC, self());
                    counter.tell(GET, self());
                })
                .build();
        }
    }
    static final class Counter extends AbstractActor {
        long count;
        public Receive createReceive() {
            return receiveBuilder()
                .matchEquals(INC, m -> count++)
                .matchEquals(GET, m -> done(count))
                .build();
        }
    }

    // ---------- Fork-join throughput ----------
    static void performComputation(double theta) {
        double sint = Math.sin(theta);
        double res = sint * sint;
        if (res <= 0) throw new IllegalStateException("unrealistic res " + res);
    }
    static final class Fj extends AbstractActor {
        int n;
        public Receive createReceive() {
            return receiveBuilder().matchEquals(M, m -> {
                performComputation(37.2);
                if (++n == FJ_N) done(1);
            }).build();
        }
    }

    // ---------- Chameneos ----------
    static int complement(int a, int b) { return a == b ? a : 3 - a - b; }
    static final class Mall extends AbstractActor {
        int n = CH_M, faded, sum; Meet waiting;
        public Receive createReceive() {
            return receiveBuilder()
                .match(Meet.class, m -> {
                    if (n > 0) {
                        if (waiting == null) waiting = m;
                        else { n--; waiting.sender.tell(m, self()); waiting = null; }
                    } else m.sender.tell(EXIT, self());
                })
                .match(Count.class, c -> { faded++; sum += c.c; if (faded == CH_C) done(sum); })
                .build();
        }
    }
    static final class Cham extends AbstractActor {
        final int id; int color, meetings; ActorRef mall;
        Cham(int id) { this.id = id; this.color = id % 3; }
        public Receive createReceive() {
            return receiveBuilder()
                .match(Peers.class, p -> mall = p.a[0])
                .matchEquals(START, m -> mall.tell(new Meet(id, color, self()), self()))
                .match(Meet.class, m -> {
                    color = complement(color, m.color); meetings++;
                    m.sender.tell(new Chg(color), self());
                    mall.tell(new Meet(id, color, self()), self());
                })
                .match(Chg.class, c -> { color = c.color; meetings++; mall.tell(new Meet(id, color, self()), self()); })
                .matchEquals(EXIT, m -> mall.tell(new Count(meetings), self()))
                .build();
        }
    }

    // ---------- Big ----------
    static final class Big extends AbstractActor {
        final int id; int pings; ActorRef[] peers; long rng;
        Big(int id) { this.id = id; rng = ((id + 1L) * 0x9E3779B97F4A7C15L) | 1; }
        public Receive createReceive() {
            return receiveBuilder()
                .match(Peers.class, p -> peers = p.a)
                .match(BigPing.class, p -> peers[p.from].tell(PONG, self()))
                .matchEquals(PONG, m -> step())
                .matchEquals(START, m -> step())
                .build();
        }
        void step() {
            if (pings == BIG_N) { done(1); return; }
            rng ^= rng << 13; rng ^= rng >>> 7; rng ^= rng << 17;
            int t = (int) Long.remainderUnsigned(rng, BIG_W);
            peers[t].tell(new BigPing(id), self());
            pings++;
        }
    }

    // ---------- driver ----------
    interface Iter { long[] run(ActorSystem s) throws Exception; } // {setupNanos, runNanos}

    static long[] await(long t0, long setup, int expect) throws Exception {
        if (!latch.await(900, TimeUnit.SECONDS)) throw new RuntimeException("timeout");
        return new long[]{setup, System.nanoTime() - t0};
    }

    static ActorRef[] spawn(ActorSystem s, int n, java.util.function.IntFunction<Props> p) {
        ActorRef[] a = new ActorRef[n];
        for (int i = 0; i < n; i++) a[i] = s.actorOf(p.apply(i));
        return a;
    }

    static void stopAll(ActorSystem s, ActorRef... as) { for (ActorRef a : as) s.stop(a); }

    static long[] iter(ActorSystem s, String b) throws Exception {
        long st = System.nanoTime();
        switch (b) {
            case "pingpong": {
                ActorRef pong = s.actorOf(Props.create(Pong.class));
                ActorRef ping = s.actorOf(Props.create(Ping.class, PP_N));
                ping.tell(new Peers(new ActorRef[]{pong}), ActorRef.noSender());
                latch = new CountDownLatch(1);
                long setup = System.nanoTime() - st, t0 = System.nanoTime();
                ping.tell(START, ActorRef.noSender());
                long[] r = await(t0, setup, 1); stopAll(s, ping, pong); return r;
            }
            case "threadring": {
                ActorRef[] a = spawn(s, TR_N, i -> Props.create(Ring.class));
                for (int i = 0; i < TR_N; i++) a[i].tell(new Peers(new ActorRef[]{a[(i + 1) % TR_N]}), ActorRef.noSender());
                latch = new CountDownLatch(1);
                long setup = System.nanoTime() - st, t0 = System.nanoTime();
                a[0].tell(new Tok(TR_R), ActorRef.noSender());
                long[] r = await(t0, setup, 1); stopAll(s, a); return r;
            }
            case "counting": {
                ActorRef c = s.actorOf(Props.create(Counter.class));
                ActorRef p = s.actorOf(Props.create(Producer.class));
                p.tell(new Peers(new ActorRef[]{c}), ActorRef.noSender());
                latch = new CountDownLatch(1);
                long setup = System.nanoTime() - st, t0 = System.nanoTime();
                p.tell(START, ActorRef.noSender());
                long[] r = await(t0, setup, 1);
                if (value.get() != CNT_N) throw new RuntimeException("count " + value.get());
                stopAll(s, c, p); return r;
            }
            case "fjthrput": {
                ActorRef[] a = spawn(s, FJ_A, i -> Props.create(Fj.class));
                latch = new CountDownLatch(FJ_A);
                long setup = System.nanoTime() - st, t0 = System.nanoTime();
                for (int m = 0; m < FJ_N; m++) for (ActorRef x : a) x.tell(M, ActorRef.noSender());
                long[] r = await(t0, setup, FJ_A); stopAll(s, a); return r;
            }
            case "chameneos": {
                ActorRef mall = s.actorOf(Props.create(Mall.class));
                ActorRef[] c = spawn(s, CH_C, i -> Props.create(Cham.class, i));
                for (ActorRef x : c) x.tell(new Peers(new ActorRef[]{mall}), ActorRef.noSender());
                latch = new CountDownLatch(1);
                long setup = System.nanoTime() - st, t0 = System.nanoTime();
                for (ActorRef x : c) x.tell(START, ActorRef.noSender());
                long[] r = await(t0, setup, 1);
                if (value.get() != 2L * CH_M) throw new RuntimeException("meetings " + value.get());
                stopAll(s, c); stopAll(s, mall); return r;
            }
            case "big": {
                ActorRef[] a = spawn(s, BIG_W, i -> Props.create(Big.class, i));
                for (ActorRef x : a) x.tell(new Peers(a), ActorRef.noSender());
                latch = new CountDownLatch(BIG_W);
                long setup = System.nanoTime() - st, t0 = System.nanoTime();
                for (ActorRef x : a) x.tell(START, ActorRef.noSender());
                long[] r = await(t0, setup, BIG_W); stopAll(s, a); return r;
            }
            default: throw new IllegalArgumentException(b);
        }
    }

    static double pct(double[] v, double p) {
        double[] c = v.clone(); Arrays.sort(c);
        return c[Math.min(c.length - 1, (int) (c.length * p))];
    }

    public static void main(String[] args) throws Exception {
        int iters = 7, warmup = 2; String only = ""; double scale = 1.0;
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals("--iters")) iters = Integer.parseInt(args[i + 1]);
            if (args[i].equals("--warmup")) warmup = Integer.parseInt(args[i + 1]);
            if (args[i].equals("--only")) only = args[i + 1];
            if (args[i].equals("--scale")) scale = Double.parseDouble(args[i + 1]);
        }
        if (scale != 1.0) {
            PP_N = (int) Math.round(PP_N * scale); TR_R = (int) Math.round(TR_R * scale);
            CNT_N = (int) Math.round(CNT_N * scale); FJ_N = (int) Math.round(FJ_N * scale);
            CH_M = (int) Math.round(CH_M * scale); BIG_N = (int) Math.round(BIG_N * scale);
        }
        String[] benches = {"pingpong", "threadring", "counting", "fjthrput", "chameneos", "big"};
        ActorSystem sys = ActorSystem.create("savina");
        int cores = Runtime.getRuntime().availableProcessors();
        for (String b : benches) {
            if (!only.isEmpty() && !Arrays.asList(only.split(",")).contains(b)) continue;
            double[] run = new double[iters], setup = new double[iters];
            for (int i = 0; i < warmup + iters; i++) {
                long[] r = iter(sys, b);
                System.err.printf("akka %s it=%d run_ms=%.1f%n", b, i, r[1] / 1e6);
                if (i >= warmup) { run[i - warmup] = r[1] / 1e6; setup[i - warmup] = r[0] / 1e6; }
                Thread.sleep(200); // let stopped actors drain
            }
            long msgs; String params;
            switch (b) {
                case "pingpong": msgs = 2L * PP_N; params = "{\"N\":" + PP_N + "}"; break;
                case "threadring": msgs = TR_R + 1; params = "{\"N\":" + TR_N + ",\"R\":" + TR_R + "}"; break;
                case "counting": msgs = CNT_N + 1; params = "{\"N\":" + CNT_N + "}"; break;
                case "fjthrput": msgs = (long) FJ_N * FJ_A; params = "{\"N\":" + FJ_N + ",\"A\":" + FJ_A + "}"; break;
                case "chameneos": msgs = 4L * CH_M + 3L * CH_C; params = "{\"numChameneos\":" + CH_C + ",\"numMeetings\":" + CH_M + "}"; break;
                default: msgs = 2L * BIG_N * BIG_W; params = "{\"N\":" + BIG_N + ",\"W\":" + BIG_W + "}";
            }
            double med = pct(run, 0.5), min = Arrays.stream(run).min().getAsDouble(), mean = Arrays.stream(run).average().getAsDouble();
            StringBuilder sm = new StringBuilder("[");
            for (int i = 0; i < run.length; i++) sm.append(i > 0 ? "," : "").append(String.format("%.3f", run[i]));
            sm.append("]");
            System.out.printf("RESULT {\"suite\":\"savina\",\"bench\":\"%s\",\"impl\":\"akka-2.6.21\",\"scale\":%s,\"jvm\":\"%s\",\"cores\":%d,"
                    + "\"params\":%s,\"iters\":%d,\"warmup\":%d,\"messages\":%d,\"median_ms\":%.3f,\"p50_ms\":%.3f,\"p99_ms\":%.3f,"
                    + "\"min_ms\":%.3f,\"mean_ms\":%.3f,\"msgs_per_s\":%.0f,\"setup_median_ms\":%.3f,\"samples_ms\":%s}%n",
                    b, scale, System.getProperty("java.version"), cores, params, iters, warmup, msgs, med, med, pct(run, 0.99),
                    min, mean, msgs / (med / 1e3), pct(setup, 0.5), sm);
        }
        sys.terminate();
    }
}
