# Progress

Presentation/hygiene update and the single lower-probability local primary rerun are complete.
**Commit locally, then stop. Do not push until the user explicitly asks.** No AWS resources.

## Completed requests

- [x] One new primary stream, with frozen original models/thresholds and the same seed/rate/duration.
- [x] Preserve the earlier high-prevalence run and compare both captures with always-positive references.
- [x] Lead README with the validation-selected Random Forest comparison, novelty failures and measured parity/load finding.
- [x] Use readable detector names; round metrics to three decimals, rates to whole events/s and latency to tenths.
- [x] Replace stale CI/unexecuted and approval-workflow wording; CI runs on every push and pull request.
- [x] Rename phase-named docs/results/scripts/tests by purpose and update references/Makefile/tests.
- [x] Archive the original specification under `docs/archive/`; delete root `log anomaly.png`.
- [x] Add standard Apache-2.0 LICENSE, mention it in README, generate plain-English CV bullets.
- [x] Lint, full tests, reports freshness, manifests, independent metric/evidence checks, screenshots and scoped shutdown.

## New primary: plan versus measurement

Run ID: `primary-20261207T132940347043Z-s2026`. Local MLflow run: `681ff7f0691f4e48969013be20e5a1d8`.
Exactly one additional live run was started; the attempt IDs were compared against the
preserved earlier summary. No load stage or extra live smoke was run in this update.

The pre-run stationary renewal calculation in `results/stream_prevalence_plan.json`
chose probability **0.00011408346303826989** per normal-state event.
It targets the offline test's **16.006%** positive-window rate
in expectation for full windows. The process starts normal and finite/partial windows
can differ; the seed/outcome was not used to reselect probability or run again.

Seed **2026**, **50 events/s**,
**600s**. All **30,000** events were acknowledged/consumed;
**315 / 315** finalized windows. Missing/truth mismatch/duplicate counts
are zero. Observed positive windows: **54 / 315 = 17.143%**.

| Detector | Precision | Recall | F1 |
|---|---:|---:|---:|
| Random Forest | 1.000 | 0.611 | 0.759 |
| Soft-voting ensemble | 1.000 | 0.593 | 0.744 |
| Isolation Forest | 0.193 | 0.981 | 0.323 |
| Combined threshold rule | 1.000 | 0.593 | 0.744 |
| Always positive | 0.171 | 1.000 | 0.293 |

Exact replay matched every feature, score and detector flag. Event-to-first-finalized
broker result latency p50/p95: **25.8s / 30.3s**,
including window/watermark/trigger waits. No accuracy retuning or new production claim.
The earlier 90%-positive run is retained byte-for-byte as `results/earlier_streaming_metrics.json`,
with its report, raw capture and renamed earlier screenshots. Existing load stages remain
historical: highest tested stable target 2000 events/s for 90s, with growing lag at 3000.
No new load-capacity measurement is implied. Resource samples combine earlier runs and this capture.

## Integrity and reproduction

Original offline metrics, training metadata and serving manifest match the prior commit
byte-for-byte. All **110** frozen model-file hashes and threshold settings were
checked unchanged before and after. Container CPU/memory limits match the earlier run.
`results/artifact_renames.json` records old/new paths, before/after hashes and the original
Git revision; original numerical history and legacy frozen-model provenance keys remain intact.
Current reports are regenerated. Archived hash checks refer to the producing revision,
not an assertion that renamed/maintained source files have unchanged bytes.

Current runbooks: `docs/dataset-generation.md`, `docs/offline-evaluation.md`,
`docs/local-streaming.md`, `docs/manifest-validation.md`, `docs/publication-and-ci.md`.
Use `make report` and `make reports-check` for generated README/CV and provenance.
`make test` saves `results/unit_tests.xml`; earlier purpose-named JUnit files remain historical.
The primary CLI default now matches the preselected lower probability; load/smoke settings
remain separate. The archived specification is a build record, not the public runbook.

## Verification and shutdown

**53 tests passed**, 0 failures, 0 errors, 0 skipped;
22.032s, with three third-party warnings. `make lint`, `make reports-check`,
manifest checks and actionlint passed. Relative links, purpose paths, rounding, license,
original summaries, acknowledgements, seeded payloads, model hashes, replay and broker
latencies were checked. Actual new dashboard/MLflow screenshots were captured and viewed.

Evidence: `results/publication_validation.json`, `results/streaming_validation.json`,
`results/stream_prevalence_plan.json`, `results/unit_tests.xml`,
`results/publication_provenance.json`, `results/artifact_renames.json`.
Reports, verification, charts and screenshots were attached to the existing local new
primary MLflow run. `make down` verified no running project containers and retained
persistent volumes; the resource observer exited. Unrelated containers were untouched.

The previously published commit passed GitHub Actions; the immutable public run record
is saved in `results/ci_status.json`. These new changes have not been pushed or run on
hosted CI. No AWS, Kubernetes cluster or paid resource was used.

## Known limits and next step

Synthetic injected logs remain the only data. Matching window prevalence does not match
all feature distributions. There is one new live seed/capture and no online confidence
interval; weak unseen-type recall and Isolation Forest's false positives remain explicit.
Reference Kubernetes runtime/storage/controller/IAM and autoscaling integration is still
untested. Nothing is claimed as production use or capacity.

Open questions: none blocking this update.

1. Review the generated README/CV and new-versus-earlier streaming results.
2. Wait for an explicit push instruction; do not push automatically.
