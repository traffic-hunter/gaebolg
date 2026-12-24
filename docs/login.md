# Login

Every client may connect unless the server has a login and a passcode. With
them, a client must send both in the `login` and `passcode` headers of its
CONNECT frame, over TCP and WebSocket alike. Any other client gets the ERROR
code `2004`, and its connection is closed.

The server reads them from its environment, so a secret store or an
orchestrator can hand them over:

```bash
GAEBOLG_AUTH_LOGIN=app GAEBOLG_AUTH_PASSCODE=<passcode> gaebolg
```

They can also stand in the settings file. A variable wins over its key, so the
login can stay in the file while the passcode comes from the environment:

| Variable                | Key in the settings file |
| ----------------------- | ------------------------ |
| `GAEBOLG_AUTH_LOGIN`    | `auth.login`             |
| `GAEBOLG_AUTH_PASSCODE` | `auth.passcode`          |
| `GAEBOLG_MONITOR_TOKEN` | `monitor.token`          |

The server does not start with only one of the login and the passcode, or with
a variable that is set but empty, so a secret that did not arrive never leaves
it open. It reads all three once, at start. The monitor token is read only when
the settings file has a `monitor:` block; see [Monitoring](monitoring.md).

There is one login for the whole server, and it gives access to every
destination. A Go program that embeds the server can check logins in its own
way with `Config.Authenticate`. STOMP sends the passcode as plain text, so use
TLS wherever the network is not trusted.
