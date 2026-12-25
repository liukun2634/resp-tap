# Security Policy

## Supported Versions

| Version | Supported |
|---|---|
| `1.0.x` | Yes |
| `< 1.0.0` | Upgrade to latest `1.0.x` |

## Production Safety Notes

- All workspace crates enforce `#![forbid(unsafe_code)]`.
- The RESP2/RESP3 scanner enforces strict maximum nesting depth (`64`) and maximum frame size (`64 MiB`) limits to prevent memory exhaustion from malformed inputs.
- When recording production traffic with `--record`, enable `--redact` to scrub `AUTH` / `HELLO AUTH` / `ACL SETUSER` credentials and write command values before writing to disk.
- Avoid `--upstream-insecure` outside local development/testing; supply `--upstream-ca <pem>` for private CAs.

## Reporting a Vulnerability

Please report security vulnerabilities via [GitHub Security Advisories](https://github.com/liukun2634/resp-tap/security/advisories/new) instead of opening a public issue.
