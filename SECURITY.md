# Security

zcapnp reads untrusted messages and serves untrusted RPC peers, so a crash,
hang, memory-safety bug, or unbounded resource use that a peer or a message
can cause is a security problem.

## Reporting

Report it privately through
[GitHub's private vulnerability reporting](https://github.com/anshulnoori/zcapnp/security/advisories/new),
not in a public issue. Include a message or a sequence of RPC frames that
triggers it, if you have one. You will get a reply within a week, and a
fix is released before the report is made public.

## Supported versions

Only the latest release and `main` get fixes while the version is 0.x.
