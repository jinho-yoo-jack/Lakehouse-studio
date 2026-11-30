# Security policy

## Support status

This is an experimental local-first project. There is no production-hardening or security-support SLA, and no supported LTS release line. Use the latest reviewed source and evaluate the risks for your environment.

## Deployment boundaries

- Keep both the application and Spark Connect endpoint on a trusted network.
- A bearer token is required for non-loopback application binding; this is not a multi-user authorization system.
- The current Spark transport adapter does not implement TLS/bearer negotiation. Do not expose the Connect endpoint directly to the Internet.
- Connection definitions may contain only allowlisted `LH_SECRET_*` environment-variable references, not secret values.
- Do not allow untrusted users to control workflows or connection endpoints. This prototype is not a sandbox for untrusted tenants.
- A timed-out write may have committed remotely. Check the target before rerunning. Cancellation does not imply rollback.
- Back up the SQLite state and test recovery before using persistent environments.

## Reporting a vulnerability

Do **not** post credentials, private data, exploitable details, or unredacted operational logs in a public issue.

If GitHub's **Report a vulnerability** option is enabled for this repository, use it for private disclosure. Otherwise contact the maintainer through a channel they have publicly provided, or open a minimal issue asking for a private disclosure channel **without including the vulnerability details**. Private-reporting availability and response times are not guaranteed by this document.

A useful private report includes the affected revision, a minimal reproduction using synthetic data, impact, and any suggested mitigation. Never test against systems you do not own or have permission to assess.

See [verification scope](docs/VERIFICATION.md) for the distinction between tested checks and unverified deployment/security properties.
