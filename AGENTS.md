# Working on this repo

Built from the Valxel template for an integration connector to a third party. README.md explains the design; this file
is what to know before changing it.

## Commands

```bash
uv sync
uv run pytest            # VALXEL_TEST_DATABASE_URL=postgresql://... also runs the Postgres store tests
uv run ruff check . && uv run ruff format --check . && uv run mypy
```

Run all of them before you call a change done.

## Where a change goes

| To change | Edit |
| --- | --- |
| The vendor's shapes to the product's events, and back | `handlers.py` and `mapping.py` (the example to replace) |
| Who's on the other side, how each side proves who it is, limits | `integration.yaml`, read by `config.py` |
| Calls to the vendor | `vendor.py` (the only way out) |
| Webhooks from the vendor | `webhooks.py` (the only way in) |
| Pulling on a schedule | `pull.py` |
| Configuration | `settings.py` (prefix `INTEGRATION_`); secrets are mounted files (`secrets.py`) |

## Conventions

- New behavior goes behind the feature's flag: `flags.enabled("<key>", user=...)`.
- Record what the feature's goal counts with `events.record("<event>")` (from `valxel`): categories only, never a person.
- Audit records (`valxel.audit`) carry ids only; never field values.
- No PHI, tokens or message content in logs, spans, events or error reports.
- Check a webhook's signature and replay window before reading it.
- Outbound calls only through `vendor.py`, to hosts on the egress allowlist; the circuit breaker stays.
- Events go to Kafka through the outbox (`relay.py`), never a direct publish.

## Don't edit

- `src/integration/flags.py` and `src/integration/errors.py`: the platform keeps them exact. Change them in valxel-platform/agentic-sdlc.
- The `valxel` library (audit, events, cohorts, telemetry): a dependency, pinned to one version per
  product in `pyproject.toml`. Change it in valxel-platform/valxel-py.
- `.github/workflows/security.yml`, `.github/scripts/`, `contracts/audit/`, `contracts/events/`:
  managed by the platform.
