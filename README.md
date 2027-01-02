# xmpp-api-bridge
XMPP Bridge.

## Use of Anthropic products is discouraged

The use of Anthropic products is discouraged in this repository. Involvement of Anthropic products is a sufficient—though not mandatory—reason for a maintainer to ignore or close an issue or pull request without further explanation. That said, this policy does not override human judgment: individual maintainers retain full discretion to accept or reject any contribution regardless of whether Anthropic products were used.

> Why? Anthropic has chosen to act in a hostile and toxic way toward open LLM development. Yesterday they sabotaged open LLM development, today they openly restrict users from LLM pretraining research at any scale while exempting their own internal models, tomorrow they might sabotage everything. Who knows. Every AI company is annoying on some level, but Anthropic is the first one that makes me act. [As Philipp Emanuel Weidmann said](https://github.com/p-e-w/heretic/issues/601), controlling the models you use gradually transforms from an issue of Free Speech into an issue of Free Thought. If AI companies are allowed to play god and regulate what you can and cannot build, then so am I here.
>
> You might call this discrimination against Anthropic. Yes, they earned it very hard. So if you feel offended by this, feel free to add me to your Book of Grudges.
>
> Rui Hu

## License

- The server implementation and everything else in this repository is licensed under the
  [GNU Affero General Public License v3.0 or later](LICENSE).
- The design docs and NATS payload schema (`docs/nats-schema.yaml`) are licensed under the
  [Apache License 2.0](LICENSES/Apache-2.0.txt), so that downstream client and SDK authors can build against the wire
  contract without inheriting AGPL obligations.

## Running the bridge

The bridge is a single Python process (3.14, provisioned by [uv](https://docs.astral.sh/uv/)) that connects to one XMPP
account and serves one logical downstream over NATS. The wire contract it exposes lives in `docs/`
([20-NATS-Producer.md](docs/20-NATS-Producer.md) for events, [30-NATS-RPC.md](docs/30-NATS-RPC.md) for RPC, and
[nats-schema.yaml](docs/nats-schema.yaml) for the payload structures).

### Configuration and startup

1. Copy `config.example.toml` and fill in the values: the XMPP account (`[xmpp]`), the JetStream-enabled NATS
   deployment and its credentials (`[nats]`, including the `expected_stream` the bridge validates), the local OMEMO
   state directory (`[storage]`), and the probe listener address and port (`[probe]`). The template's comments define
   every section; an unfilled copy fails startup loudly on its deliberately invalid placeholders.
2. Point `XAB_CONFIG` at the file and start the process:

   ```sh
   uv sync
   XAB_CONFIG=/path/to/config.toml uv run xmpp-api-bridge
   ```

   `XAB_CONFIG` is required and there is no fallback path; the process reads exactly that one file. String values may
   reference environment variables as `${NAME}` (see the template header), so secrets can stay out of the file;
   [src/xmpp_api_bridge/config.py](src/xmpp_api_bridge/config.py)'s module docstring defines the environment-access
   policy.

The process answers `GET /health` and `GET /ready` on the configured probe port for orchestrators
([40-Health-Probe.md](docs/40-Health-Probe.md) defines the exact contract). `SIGINT`/`SIGTERM` request a graceful
stop: the process exits 0 after a clean stop, and 1 for an unusable configuration, a fatal failure, or a stop that
ends a run which latched a terminal failure (`STARTUP_FAILURE` or `INGESTION_DELIVERY_FAILURE`) — the non-zero exit
is what the orchestrator's restart policy sees in those cases. The exit-code mapping is defined by
[src/xmpp_api_bridge/main.py](src/xmpp_api_bridge/main.py)'s module docstring.

### Development milestone status (Phase 0)

This repository is a development milestone, not a complete downstream API:

- The bridge publishes **connection events only** so far. Message and presence events, the synchronous RPC surface,
  and the readiness they require arrive with the later phases of [10-XMPP-Roadmap.md](docs/10-XMPP-Roadmap.md).
- `/ready` therefore answers `503 NOT_READY` by design: the required RPC subscriptions do not exist in Phase 0
  ([40-Health-Probe.md](docs/40-Health-Probe.md), Readiness Conditions). This is the documented deliberate result,
  not a malfunction.
- Deliberately deferred work and recorded upstream defects are tracked in [docs/99-TODO.md](docs/99-TODO.md).

### Development and tests

`AGENTS.md` is the authoritative development guide: it defines the full pre-change command sequence (environment
sync, license compliance, the NATS schema gate, strict type checking, lint and format, the unit coverage gate, and
the unit plus integration test runs; the integration coverage gate itself is enforced in CI) and the review rules.
The integration tests drive a local Prosody and
NATS stack through docker compose; its lifecycle and requirements are documented in
[tests/xmpp_server/README.md](tests/xmpp_server/README.md).
