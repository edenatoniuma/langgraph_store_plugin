# Repository Guidelines

## Project Structure & Module Organization

This repository is a compact Python proof of concept for LangGraph-style state storage routing. The installable package uses a `src/` layout; package modules live under `src/store_plugin/`:

- `src/store_plugin/schema.py` defines demo `TypedDict` state fields and `Annotated` storage metadata.
- `src/store_plugin/metadata.py`, `src/store_plugin/router.py`, and `src/store_plugin/context.py` contain routing models and state context.
- `src/store_plugin/redis_store.py` implements Redis runtime projection writes and reads.
- `src/store_plugin/postgres_store.py` implements the Postgres durable facts, event_log, outbox, and watermark adapter.
- `src/store_plugin/worker.py` drains queued durable DB writes through `DBMaterializer`.
- `src/store_plugin/serializer.py` centralizes stable JSON serialization and hashing.
- `src/store_plugin/verify.py` is the end-to-end verification script.
- `tests/` contains pytest tests that import the package via `store_plugin.*`.
- `README.md` documents the design and expected verification output.

Generated local database artifacts such as `*.sqlite3` from earlier POC runs should not be committed.

## Build, Test, and Development Commands

Run commands from the repository root:

```bash
python3 -m pip install -e ".[dev,examples]"
python3 -m store_plugin.verify
python3 -m pytest
```

This executes the demo flow: connect to Redis and Postgres, clear demo state, persist duplicate domain events, and confirm Postgres facts idempotency.

`pyproject.toml` defines package metadata, runtime dependencies, optional example dependencies, and pytest discovery for the `src/` layout.

## Coding Style & Naming Conventions

Use modern Python with `from __future__ import annotations`, type hints, dataclasses where appropriate, and small single-purpose modules. Follow the existing style: 4-space indentation, explicit return types on public functions, `snake_case` for functions and variables, and `PascalCase` for classes such as `StateStoreRouter`.

Keep storage behavior driven by `PluginMetadata` rather than hard-coded field names. Use `serializer.dumps()` and `stable_hash()` for persisted payloads so Postgres idempotency remains deterministic.

## Testing Guidelines

The current verification path is `python3 -m store_plugin.verify`; treat it as the minimum check before submitting changes. It requires reachable Redis and Postgres instances configured by `REDIS_URL` and `POSTGRES_URL` in `src/store_plugin/config.py`.

When adding tests, prefer `pytest` and place test files under `tests/` with names like `test_router.py` or `test_postgres_store.py`. Cover routing metadata extraction, Redis skip behavior, Postgres `ON CONFLICT` idempotency, schema contract behavior, and serializer stability.

## Commit & Pull Request Guidelines

This checkout does not include readable Git history, so use clear imperative commit subjects such as `Add Postgres idempotency check` or `Refactor Redis key generation`. Keep each commit focused.

Pull requests should include a short description, the storage paths affected, verification output from `python3 -m store_plugin.verify` when applicable, and notes for any Redis configuration changes. Do not include local database artifacts or environment-specific credentials.

## Security & Configuration Tips

`config.py` currently contains concrete Redis and Postgres URLs. Avoid committing real credentials in future changes; prefer environment-based configuration if this POC evolves beyond local verification.
