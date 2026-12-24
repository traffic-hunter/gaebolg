# Monitoring

With a `monitor:` block in the settings, the server also serves its state as
JSON over HTTP, on `127.0.0.1:7777` unless the block names another address. In
a container it has to, such as `:7777`, to be reached from outside:

```bash
curl -H "Authorization: Bearer <token>" http://127.0.0.1:7777/monitor/snapshot
```

With a token, the monitor also changes some settings of the running server:
the log level, which changes at once, and the limits for the connections and
queues made after the change. The server holds the change in memory only, so a
restart goes back to the settings file. Without a token, the monitor only
reads.

```bash
curl -X PATCH -H "Authorization: Bearer <token>" \
  -d '{"log":{"level":"debug"},"stomp":{"maxSubscriptions":500}}' \
  http://127.0.0.1:7777/monitor/settings
```

The token also changes the queue of one destination, named by `destination`
and, outside the default group, `group`. A PATCH pauses or resumes it or gives
it byte limits of its own, a DELETE puts it back on the settings, and a POST to
`/monitor/queues/purge` drops the messages it still holds. A paused
destination drops every message sent to it, while its queue still delivers what
it holds. These changes are held in memory too.

```bash
curl -X PATCH -H "Authorization: Bearer <token>" \
  -d '{"paused":true,"maxPendingBytes":65536}' \
  'http://127.0.0.1:7777/monitor/queues?destination=/orders&group=team-a'
curl -X POST -H "Authorization: Bearer <token>" \
  'http://127.0.0.1:7777/monitor/queues/purge?destination=/orders&group=team-a'
```

`gaebolg-cli` shows the same state in a terminal:

```bash
export GAEBOLG_MONITOR_TOKEN=<token>
gaebolg-cli                       # menu: dashboard, queues, settings
gaebolg-cli monitor --view queues # dashboard, refreshed every second
gaebolg-cli queue list --group default
gaebolg-cli queue pause /orders --group team-a
gaebolg-cli queue limit /orders --max-pending-bytes 65536
gaebolg-cli queue purge /orders --yes
gaebolg-cli settings set --log-level debug --max-subscriptions 500
```

The dashboard has three views: `overview` (connections, sessions, message
counts with their rate per second, ERROR frames sent, queues), `queues`, and
`runtime` (goroutines, heap, GC). `--addr` points the tool at a monitor other
than `127.0.0.1:7777`, `--once` prints one snapshot and exits, and
`gaebolg-cli --help` lists every flag. `settings` shows the settings that can
change, and `settings set` changes those whose flags are given. `queue pause`,
`resume`, `limit`, `reset`, and `purge` change one queue; `purge` asks before
it drops anything, or needs `--yes` outside a terminal. The token can
also be given with `--token`, though the environment keeps it out of the
process list.
