# Kit protocol v1

What `sieve kit run -- COMMAND` and the app's worker say to each other. The
Python and TypeScript kits speak it; a kit for another language needs nothing
else.

The host starts `COMMAND` with a connected Unix stream socket on **file
descriptor 3**. Each message is one line of JSON (UTF-8, at most 32 MiB).
Standard output and error of the worker go to the host's standard error;
standard input is empty. The worker exits when the socket closes.

It is started in two roles, named by the environment variable
`SIEVEPLATE_ROLE`:

- `cells`: runs handlers, one message at a time per process. Locked down
  (no network, no file writes, few environment variables). There can be
  several.
- `outside`: runs outside functions, many at a time. Normal rights. Not
  started if the app has none.

## Worker to host, first

```json
{"t":"app","v":1,"app":{
  "name":"assistant",
  "cells":{"Assistant":{
    "messages":["ask"], "internal":["answered"],
    "may_message":["Budget/team"], "may_run":["ask_model"],
    "sleep_after_ms":30000}},
  "outside":{"ask_model":{"timeout_ms":60000}}}}
```

Both roles must declare the same app. Names are letters, digits and `_`, start
with a letter, and have at most 48 characters. `may_message` holds `Type` (any
key) or `Type/key`.

## Running a message (role `cells`)

```json
{"t":"turn","id":7,"cell":"Assistant","key":"alice","kind":"ask","args":["hi"],"state":null,"caller":"client"}
```

`state` is `null` the first time, then what the last successful turn returned.
`kwargs` (an object) is present if the caller named arguments. `caller` is
`client`, `Type/key` or `outside:<function>`. The answer is one of:

```json
{"t":"ok","id":7,"state":{"history":["hi"]},"result":null,"effects":[...],"later":0}
{"t":"err","id":7,"error":"the budget is used up","code":"refused"}
```

- `state`: the whole new state. Absent or `null`: unchanged.
- `result`: the answer, unless `later` is set.
- `later`: an index in `effects`. The caller gets the outcome of that effect
  (after its `then` handler, if it has one) instead of `result`.
- `code`: `refused`, `invalid` or `failed` (the default).

After `err` nothing of the turn remains. The host kills a worker that takes
longer than `--turn-timeout-ms`.

### Effects

Nothing happens before the turn is saved. All fields but `op` and `args` are
optional where they do not apply.

```json
{"op":"run","to":"ask_model","args":[["hi"]],"then":{"kind":"answered","args":[]},"failed":{"kind":"gave_up","args":[]}}
{"op":"message","to":"Budget/team","kind":"spend","args":[1],"kwargs":null}
{"op":"after","kind":"remind","args":[],"ms":60000}
```

`then.kind` and `failed.kind` are handlers of the asking cell. They are called
with the result, or the reason as text, followed by `args`.

## Running an outside function (role `outside`)

```json
{"t":"run","id":3,"fn":"ask_model","args":[["hi"]],"call_id":"1a2a-9f"}
{"t":"ok","id":3,"result":"hello"}
{"t":"err","id":3,"error":"the model is down"}
```

Answers may come in any order. `call_id` is the same when a call is repeated
after a crash of the host.

## Changes

Version 1 may gain optional fields; both sides ignore fields they do not know.
Anything else gets a new number, which the host checks in the first line.
