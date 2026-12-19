# CLAUDE.md

Automated, agent-based crypto trading PoC (Alpaca paper first, live later with ~1,000 EUR).

## Source of truth
- `SPEC.md` — what to build. Section 0 ("Non-negotiables") overrides everything else. Read the relevant sections before any specification work.
- `PLAN.md` — entry point for all planning: current state and next WP, WP rows, open follow-ups, critical path. Read the relevant WP row and the follow-ups before any planning task (spec, impl plan, "what's next"), not just the memory or the spec.
- `docs/decisions.md` — decision records (G = resolved spec gaps, D = owner decisions; ADR model). Read the relevant G/D records before planning or spec work.
- Current-state docs: SPEC.md, PLAN.md, `docs/runbook.md`, `docs/alpaca-notes.md` and code comments. They describe the system as it is now and are rewritten in place by every PR that changes what they describe; history lives in git and the PRs (no "superseded" notes, no review narration). Dates only on bounded observations (keep the sample, window and bounds), PLAN's state line and merge dates.
- Records: `docs/decisions.md`, and a WP spec or plan in `docs/superpowers/` once its WP's implementation merges (corrected in place while the WP is open). Before that merge, everything durable is in the current-state docs or a decision record.
- Conflicts: SPEC.md §0 first. SPEC.md and PLAN.md win over a WP doc. If SPEC.md or PLAN.md disagrees with an accepted, not superseded record, that is drift: stop and fix it in the round's PR (the current-state doc if it lags; a new superseding record if the decision changed, which needs the owner). Between two accepted records the later date wins; add the missing marker.
- PLAN.md shape (≤ ~40 KB): a state line naming the next WP; a WP table (short scope, state, links to spec and plan); follow-ups (open items only, each naming its WP or gate); the critical path. The implementation PR sets its WP row to `done, PR #N`; the merge date is added at the next docs touch (no merge-record PRs). A closed follow-up is deleted in the PR that closes it, its outcome going to SPEC.md or a decision record. Review findings a PR defers go into the follow-ups before it merges. When unsure whether a note is a current fact, an open item or history, keep it.
- Keep SPEC.md and PLAN.md aligned with the code: at the start of every specification or planning round, check the sections and rows the round touches against `origin/main` and fix drift in that round's PR (report what was checked, including what was already aligned).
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
uv run autotrader run core       # market feed + scanner + kill detection + order sync (2 s; 3 s during a flatten or kill-flatten) + Position Manager + 60 s equity snapshot and cash check (pauses on a discrepancy) + operator entry poll against Alpaca paper; order writes per `broker.orders` in config.yaml ("off" = none, admission disabled; "operator" = exits, flatten, cancels and operator entries; "on" = scanner entries too; paper only); Cycle Runner subscribed with admission closed, opened by the `admission.ready` loop once the journal matches the broker; single-writer journal lock; Ctrl-C stops (twice = hard stop, exit 130)
uv run autotrader accept entry SYMBOL --stop-pct P --tp-pct Q [--size-fraction F] [--reason ...]  # operator entry through the running core (broker.orders operator/on, paper; docs/runbook.md)
uv run autotrader kill [--reason ...] / kill --clear  # kill-switch (fallback: touch data/control/KILL)
uv run autotrader flatten [--reason ...] / flatten --cancel   # reduce-only flatten via the running core; sets the manual pause (docs/runbook.md)
uv run autotrader repair link|not-submitted|oversell|fills-missing <row> --evidence "..."  # journal repair with core stopped (docs/runbook.md); fills-missing: sell rows only
uv run alembic revision --autogenerate -m "..."  # new migration after editing journal/models.py
```
CI (`.github/workflows/ci.yml`) runs the same checks plus `pip-audit` on the exported lock file.
Add dependencies with `uv add <pkg>` / `uv add --dev <pkg>` — only in the WP that needs them.
