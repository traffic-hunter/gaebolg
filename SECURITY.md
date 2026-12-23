# Security Policy

## Supported Versions

Gaebolg has no releases yet. Until the first release, security fixes are
applied to the `main` branch only. This section
will list the supported versions once releases exist.

## Reporting a Vulnerability

Please use GitHub's
[private vulnerability reporting](https://github.com/traffic-hunter/gaebolg/security/advisories/new)
for suspected security issues. Include the commit you tested, relevant
configuration, reproduction steps, and the impact you observed.

Do not open a public issue before the report has been reviewed. If private
reporting is unavailable, open an issue containing no exploit details and ask
a maintainer for a private contact channel.

You should receive an acknowledgement within seven days. The maintainers will
then assess the report, agree on disclosure timing with the reporter when
possible, and publish remediation guidance with the fix.

## Scope

Useful reports include vulnerabilities in the code that exists today: STOMP
frame decoding, connection handling, TLS handling, the WebSocket upgrade
and framing, the login check of CONNECT, and the monitor's HTTP endpoints and
token check. The scope grows with the project, and will cover release artifacts
when Gaebolg has them. Dependency vulnerabilities without a demonstrated effect
on Gaebolg may be handled through routine dependency updates instead.

Some behavior is by design rather than a vulnerability:

- Without a login, every client that can reach the server may connect, and
  without a token, everyone who can reach the monitor can read it.
- One login gives access to every destination.
- Failed logins are not slowed down or blocked. The server logs each one with
  the address of the client and the login it sent, never the passcode.
- Without TLS, the passcode crosses the network as plain text.
