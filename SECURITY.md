# Security Policy

## Supported Versions

Gaebolg is being ported from Titan and has no releases yet. Until the first
release, security fixes are applied to the `main` branch only. This section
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
frame decoding, connection handling, and TLS handling. The scope grows with
the port, and will cover WebSocket handling, authentication boundaries, and
release artifacts when Gaebolg has them. Dependency vulnerabilities without a
demonstrated effect on Gaebolg may be handled through routine dependency
updates instead.

A vulnerability in the Titan server belongs in the
[Titan repository](https://github.com/traffic-hunter/titan/security/policy).
