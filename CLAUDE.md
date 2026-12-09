# CLAUDE.md

Automated, agent-based crypto trading PoC (Alpaca paper first, live later with ~1,000 EUR).

## Source of truth
- `SPEC.md` — the master file for specification: what to build. Section 0 ("Non-negotiables") overrides everything else. Read the relevant sections before any specification work.
- `PLAN.md` — the master file and entry point for all planning: current state and next WP, WP rows, resolved spec gaps (G…), owner decisions (D…), open follow-ups, critical path. Read the relevant rows (WP row, its D/G entries, follow-ups) before any planning task (spec, impl plan, "what's next") — not just the memory or the spec.
- Docs model: SPEC.md, PLAN.md, `docs/runbook.md`, `docs/alpaca-notes.md` and code comments describe the **current state**. Every PR that changes what they describe rewrites them in place; history lives in git and the PRs (no "superseded" notes, no review narration). Dates only for decisions (a newer D outranks an older one) and for bounded observations (keep the sample, window and bounds).
- WP specs/plans in `docs/superpowers/` are corrected in place while their WP is open and frozen once its implementation merges; a later WP never edits them. At merge, everything durable must already be in the masters (requirements in SPEC.md, decisions and their reasons in the D entry or a short "why" in SPEC.md, open items in PLAN follow-ups). A frozen WP doc is background only; SPEC.md and PLAN.md win any conflict.
- A merge is recorded only as the WP row's state (PR number, merge date), in the implementation PR or the next docs touch; no separate merge-record PRs.
- Keep both aligned with what is implemented: at the start of every specification or planning round, check the SPEC.md sections and PLAN.md rows the round touches against the code on `origin/main` and fix drift in that round's PR (report what was checked, including what was already aligned).
- Do not start a phase before the previous phase's DoD (SPEC §12) is met.

## Hard rules (from SPEC §0, condensed)
- Only `risk/engine.py` holds a `Broker` reference. Entries via `check()`, reduce-only exits via `exit()` (G1/D3). No LLM in that call path.
- Every LLM call goes through the cost meter (tokens, model, USD, cycle id, agent).
- LLM agents run on scanner signals only — never on a timer.
- The learning loop never touches the `risk` block, signal rules, models or prompts.
- No `eval()`/`exec()` on config strings; use the shared expression evaluator (`core/expr.py`, G7). New expression names go into `core/features.py`.
- Secrets only via env / `.env` (git-ignored). Never commit keys, never log them.
- Before any new entry, ask `ControlGate.status()` (`core/kill.py`); it fails closed. Kill/pause block entries only — reduce-only exits must stay possible.

## Stack & conventions
- Python 3.12, uv (`uv sync`, `uv run ...`), typer CLI (`autotrader ...`), src layout `src/autotrader/`.
- pydantic v2 domain types; `Decimal` for money/qty outside indicator math. DB columns: `Money` / `UTCDateTime` from `journal/types.py` (floats and naive datetimes are rejected on write).
- SQLAlchemy 2 async + Alembic (`render_as_batch=True`); SQLite dev, Postgres prod.
- structlog JSON logs (`core/logging.py`); wrap cycle work in `bind_cycle(cycle_id)` so every line carries it. Never log secrets.
- Events subclass `DomainEvent` (`core/bus.py`) and go through `EventBus.publish()`, which persists before delivering, or `EventBus.publish_tx(build, verify)` when a row write must commit atomically with its event (cycle transitions). Don't write the `events` table directly.
- ruff + mypy (strict on `core/`, `risk/`, `broker/`) + pytest/hypothesis. `risk/` requires 100 % branch coverage.
- Tests never hit Alpaca or Anthropic; use `SimBroker` and recorded agent fixtures. Real-API smoke tests are opt-in (marker `smoke`).
- Verify broker/LLM facts (order types, fees, model IDs, prices) against current docs — don't hard-code from memory.

## Commands
```
uv sync                      # create .venv, install deps from uv.lock
uv run pytest                # unit + integration; `smoke` excluded by default
uv run pytest -m smoke       # opt-in real-API smoke tests (needs keys in .env)
uv run ruff check            # lint (`--fix` to autofix)
uv run ruff format           # format
uv run mypy                  # strict, src + tests (paths from pyproject)
uv run autotrader --help     # CLI; unimplemented commands exit 2
uv run autotrader check-config  # validate config.yaml + env + profile, print profile hash
uv run autotrader db upgrade    # apply migrations to config.yaml's database.url
uv run autotrader run core       # market feed + scanner + kill detection + order sync + Position Manager + 60 s equity snapshot and cash check (pauses on a discrepancy) against Alpaca paper (no orders until WP 1.6d); Cycle Runner subscribed with admission closed, opened by the `admission.ready` loop once the journal matches the broker (disabled with Alpaca until 1.6d); single-writer journal lock; Ctrl-C stops (twice = hard stop, exit 130)
uv run autotrader kill [--reason ...] / kill --clear  # kill-switch (fallback: touch data/control/KILL)
uv run autotrader flatten [--reason ...] / flatten --cancel   # reduce-only flatten via the running core; sets the manual pause (docs/runbook.md)
uv run autotrader repair link|not-submitted|oversell|fills-missing <row> --evidence "..."  # journal repair with core stopped (docs/runbook.md); fills-missing: sell rows only
uv run alembic revision --autogenerate -m "..."  # new migration after editing journal/models.py
```
CI (`.github/workflows/ci.yml`) runs the same checks plus `pip-audit` on the exported lock file.
Add dependencies with `uv add <pkg>` / `uv add --dev <pkg>` — only in the WP that needs them.
