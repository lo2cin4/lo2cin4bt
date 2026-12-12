# Security Policy

lo2cin4bt is a local research and backtesting platform. It does not place live
orders or move funds. Bundled examples require no broker credentials.

## Report A Vulnerability

Please do not open a public issue containing secrets, credentials, private
datasets, or exploit details. Contact the project maintainer privately and
include:

- the affected version or commit;
- a minimal reproduction;
- the expected and observed behavior;
- whether local files, network access, or credentials are involved.

## Safety Boundary

- Never commit `.env` files, API keys, broker passwords, private datasets, or
  generated run outputs.
- Verify the [portable ZIP checksum](Troubleshooting.md#portable-zip-and-smartscreen)
  before launching the extracted binaries. Keep desktop and engine versions together.
- Treat imported data, JSON formulas and custom endpoints as untrusted input.
  Use only trusted local executables for browser or engine overrides.
- Futu OpenD and IBKR TWS or IB Gateway provide read-only market data through
  native Rust TCP clients. Keep credentials in the gateway.
- AI Copilot sends discovery requests and prompts to the selected provider.
  Windows DPAPI protects saved keys locally. Redact keys, prompts and private
  data from diagnostics and screenshots.
- Keep local services bound to `127.0.0.1` unless a separate security review
  explicitly approves broader exposure.
- Any future live-trading or account-mutation capability requires a separate,
  owner-approved design and security review.
