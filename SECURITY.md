# Security

## Reporting

Please report vulnerabilities privately with
[GitHub security advisories](https://github.com/reisei231/protonats/security/advisories/new), not in public issues. Only
the latest minor version receives fixes.

## Notes for users

- Protonats does not authenticate peers. Use TLS, NATS accounts and subject permissions. Metadata, request IDs and correlation
  IDs are chosen by the sender.
- Internal errors and panics are not sent to callers. Messages and details of `status` errors are.
- Subject templates put message fields into subjects, which are visible to the server's operators.
- Dead letters contain the original payload and the error text. Restrict access to the dead-letter stream.
