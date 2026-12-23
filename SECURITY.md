# Security

D∞ (`cf-d-infinity`) is experimental software. It has not been audited, and it should not hold data you cannot
afford to lose or to have disclosed.

## Reporting a vulnerability

Please report privately through GitHub: open the repository's **Security** tab and choose **Report a vulnerability**.
Do not open a public issue for something that lets a caller read or change data they should not reach.

There is no response-time commitment and no bounty. Fixes go into the next alpha release; older alpha versions are not
patched.

## The access model

- **Service Binding** (`DinfDatabase`): a Worker that holds the binding can run any SQL, and can split Regions. There is
  no token and there are no users or roles. Bind it only to Workers you trust with the whole database.
- **HTTP** (`handleDinfRequest`, Hrana for `@libsql/client`): one bearer token, `DINF_AUTH_TOKEN`. Its holder can run any
  SQL. Without the secret every request gets `401`, unless the code passes `allowUnauthenticated: true`.
- **R2 bucket and Durable Objects**: they hold the rows in plain form (Cloudflare encrypts storage at rest). Anyone who
  can read the bucket can read the data.

## What counts

In scope: bypassing the token check of the HTTP endpoint, taking over another client's Hrana stream by forging its
baton, SQL that reads or corrupts another table's rows or the internal records, and anything that breaks the
isolation guarantees stated in the README.

Out of scope: what a holder of the token or of a Service Binding can do with SQL. That is the access model, not a flaw.

## Dependencies

The published packages have no runtime dependencies and bundle no third-party code. The SQL parser and engine are this
project's own code (`packages/cf-d-infinity/src/`), so a flaw in them is a flaw here.
