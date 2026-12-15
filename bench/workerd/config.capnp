# workerd config: one Durable Object class `Counter`, SQLite-backed storage on
# local disk, served on 127.0.0.1:8787. Used by bench/workerd/bench.mjs.
using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    (name = "main", worker = .counterWorker),
    (name = "do-disk", disk = (path = "/tmp/wd-do", writable = true)),
  ],
  sockets = [ (name = "http", address = "127.0.0.1:8787", http = (), service = "main") ],
);

const counterWorker :Workerd.Worker = (
  modules = [ (name = "worker.js", esModule = embed "worker.js") ],
  compatibilityDate = "2024-09-23",
  durableObjectNamespaces = [ (className = "Counter", uniqueKey = "sieveplate-bench-counter", enableSql = true) ],
  durableObjectStorage = (localDisk = "do-disk"),
  bindings = [ (name = "COUNTER", durableObjectNamespace = "Counter") ],
);
