#!/usr/bin/env escript
%% Erlang/OTP port of Savina PingPong (N=40000), ThreadRing (N=100, R=100000)
%% and Counting (N=1000000). Same timing boundary as the Rust and Akka sides:
%% process spawn + wiring is untimed setup; timed region = first kick-off
%% message to completion. Default BEAM flags (one scheduler per core).
%% Output: RESULT {json} per benchmark.
-mode(compile).

main(Args) ->
    {Iters, Warm} = case Args of [I, W | _] -> {list_to_integer(I), list_to_integer(W)}; _ -> {7, 2} end,
    lists:foreach(fun(B) -> bench(B, Iters, Warm) end, [pingpong, threadring, counting]).

bench(B, Iters, Warm) ->
    All = [run(B) || _ <- lists:seq(1, Warm + Iters)],
    Runs = lists:nthtail(Warm, All),
    Sorted = lists:sort(Runs),
    Med = pct(Sorted, 0.5), P99 = pct(Sorted, 0.99),
    Mean = lists:sum(Runs) / length(Runs),
    {Params, Msgs} = case B of
        pingpong -> {"{\"N\":40000}", 80000};
        threadring -> {"{\"N\":100,\"R\":100000}", 100001};
        counting -> {"{\"N\":1000000}", 1000001}
    end,
    Samples = string:join([io_lib:format("~.3f", [X]) || X <- Runs], ","),
    io:format("RESULT {\"suite\":\"savina\",\"bench\":\"~s\",\"impl\":\"erlang-otp-~s\",\"schedulers\":~b,"
              "\"params\":~s,\"iters\":~b,\"warmup\":~b,\"messages\":~b,\"median_ms\":~.3f,\"p50_ms\":~.3f,"
              "\"p99_ms\":~.3f,\"min_ms\":~.3f,\"mean_ms\":~.3f,\"msgs_per_s\":~b,\"samples_ms\":[~s]}~n",
              [B, erlang:system_info(otp_release), erlang:system_info(schedulers), Params, Iters, Warm, Msgs,
               Med, Med, P99, hd(Sorted), Mean, round(Msgs / (Med / 1000)), Samples]).

pct(Sorted, P) -> lists:nth(min(length(Sorted), trunc(length(Sorted) * P) + 1), Sorted).

ms(T0) -> (erlang:monotonic_time(nanosecond) - T0) / 1.0e6.

%% ---- PingPong ----
run(pingpong) ->
    Self = self(),
    Pong = spawn(fun pong/0),
    Ping = spawn(fun() -> receive start -> Pong ! {ping, self()}, ping(40000 - 1, Pong, Self) end end),
    T0 = erlang:monotonic_time(nanosecond),
    Ping ! start,
    receive done -> ok end,
    exit(Pong, kill),
    ms(T0);
%% ---- ThreadRing ----
run(threadring) ->
    Self = self(),
    N = 100,
    First = spawn(fun() -> receive {next, Nx} -> ring(Nx, Self) end end),
    Last = lists:foldl(fun(_, Prev) ->
                               P = spawn(fun() -> receive {next, Nx} -> ring(Nx, Self) end end),
                               Prev ! {next, P}, P
                       end, First, lists:seq(2, N)),
    Last ! {next, First},
    T0 = erlang:monotonic_time(nanosecond),
    First ! {tok, 100000},
    receive done -> ok end,
    ms(T0);
%% ---- Counting ----
run(counting) ->
    Self = self(),
    Counter = spawn(fun() -> counter(0, Self) end),
    Producer = spawn(fun() -> receive start -> produce(1000000, Counter) end end),
    T0 = erlang:monotonic_time(nanosecond),
    Producer ! start,
    receive {count, 1000000} -> ok end,
    ms(T0).

ping(0, _Pong, Parent) -> receive pong -> Parent ! done end;
ping(Left, Pong, Parent) -> receive pong -> Pong ! {ping, self()}, ping(Left - 1, Pong, Parent) end.

pong() -> receive {ping, From} -> From ! pong, pong() end.

ring(Next, Parent) ->
    receive
        {tok, 0} -> Parent ! done, ring(Next, Parent);
        {tok, H} -> Next ! {tok, H - 1}, ring(Next, Parent);
        stop -> ok
    end.

produce(0, Counter) -> Counter ! get;
produce(K, Counter) -> Counter ! inc, produce(K - 1, Counter).

counter(C, Parent) ->
    receive
        inc -> counter(C + 1, Parent);
        get -> Parent ! {count, C}
    end.
