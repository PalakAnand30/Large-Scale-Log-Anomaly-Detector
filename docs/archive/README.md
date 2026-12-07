# Archived build specification

`LOG_ANOMALY_SPEC.md` records the original phased build. Current purpose-based runbooks
are linked from the project README. The archive preserves the original instructions
verbatim rather than presenting them as the current reproduction workflow.

`results/artifact_renames.json` maps earlier filenames to their purpose-based names and
records their original SHA-256 values and producing Git revision. Numerical results,
run identities and legacy provenance keys inside frozen model metadata are retained.
Historical source hashes refer to the source at that revision, not a claim that renamed
or subsequently maintained source files are byte-identical. Original bytes remain
available through Git history. Current reports and publication hashes are regenerated
from the purpose-named evidence files.

The earlier live capture remains separately documented in
`results/earlier_streaming_metrics.json`; its raw capture, models, thresholds and original
screenshots were not replaced by the new lower-probability run.
