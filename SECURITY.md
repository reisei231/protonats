# Security

## Reporting

Please report vulnerabilities privately with
[GitHub security advisories](https://github.com/reisei231/protonats/security/advisories/new), not in public issues. Until v1.0
only the latest version receives fixes.

## Notes for users

- Protonats does not authenticate peers. Use TLS, NATS accounts and subject permissions. Metadata, request IDs and correlation
  IDs are chosen by the sender.
- Internal errors and panics are not sent to callers. Messages and details of `status` errors are.
- Dead letters contain the original payload and the error text. Restrict access to the dead-letter stream.
