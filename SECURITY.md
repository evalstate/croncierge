# Security

## Report a concern

If the repository offers **Security → Report a vulnerability**, use that private channel. Otherwise, open an issue asking for a private reporting channel and leave out technical details. Never include bearer tokens, webhook secrets, callback URLs, private messages, or copies of your database in an issue.

## Trust boundaries

- A standalone server has **one shared set of channels, tasks, clocks, and monitors**. Every admitted client can inspect and change them, read and remove messages, post to any channel, and subscribe to events. Names and subscription filters select data. They grant no isolation between users. Run separate instances for separate trust boundaries.
- Start on loopback. Protect HTTP access with [authentication and TLS](docs/hosting.mdx#authentication) before exposing the service. Anyone with access to the local process, environment, or data directory may be able to read sensitive data.
- Treat notes, messages, titles, version tags, and links as untrusted input. The receiving host decides which downstream tools to run and which arguments to allow. Keep credentials out of scheduled context and monitor cursors.
- Only operators install monitor code. Agents can ask the server to check any public HTTPS site. To control outbound traffic, allow only some sites with `--site`, or turn monitors off with `--disable decision-monitors` and `--disable agent-monitors`. Code monitors are off unless `--enable` turns them on. Custom Python monitors run with the privileges of the server process.
- Configure [webhooks](docs/subscriptions.mdx#webhooks) only for HTTPS origins you trust. Validate signatures at the receiver and protect the encryption key separately from the stored leases. An origin can serve many paths, so review who controls the whole origin.
