# Changelog

## Phase A — 2026-12-05

- Added pinned local Python/Java setup, dependency lock, Ruff, pytest and Make targets.
- Fixed the MLflow/PyArrow pin conflict and included Flask in root dependencies.
- Added pinned setuptools for MLflow's undeclared legacy `pkg_resources` import,
  checked by a runtime import regression test.
- Added `--seed` (default 42) to offline/live generation; all random fields and IDs
  use a local seeded RNG. Explicit synthetic event time/rate replaces wall-clock
  timestamps in offline generation. Live runs log their start time for replay.
- Recorded anomaly type, burst ID and event ID for reproducibility and later evaluation.
- Corrected error-message/structured-status disagreement in the synthetic generator.
- Removed duplicate `status_5xx_rate` from aggregation and `FEATURE_COLUMNS`.
  `error_rate` retains HTTP 5xx semantics. Models trained on the old schema must
  be retrained; no replacement model has been trained in Phase A.
- Replaced exact distinct aggregation with streaming-compatible exact template sets.
- Preserved any-event labels and added auxiliary fraction/majority labels, excluded
  from model inputs, with boundary and real batch/stream parity tests.
- Added explicit local Spark worker/memory/UTC settings and dataset manifest/evidence.
- Removed the tracked `.DS_Store` and ignored macOS metadata and generated artifacts.
- Applied Ruff import/format cleanup across Python files; deferred training/serving
  algorithm changes to their specified phases. See `docs/AUDIT.md`.
