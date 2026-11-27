# Flam Hindi and Hinglish corpus assignment

This repository contains a reproducible, offline corpus-cleaning pipeline and the requested audit artifacts. It does not include the full raw or cleaned corpus. The downloaded raw snapshots stay byte-for-byte unchanged under `raw/` and are excluded from Git.

## Rebuild

Use Python 3.12. Install the pinned parsing dependencies once, then download and run:

```sh
python -m pip install -r requirements.txt
./download.sh
./run.sh raw build
```

`download.sh` fetches the pinned public dataset revisions, checks their SHA-256 hashes, and writes `raw/sources.json`. `run.sh` makes no network requests. It accepts a raw directory and an output directory and writes JSONL, the ledger, held-out eval, contamination report, and manifest. The pipeline parses Parquet in batches and CSV/JSON/JSONL as streams. Python packages must already be installed before the offline run.

On Windows without a Bash shell, the equivalent commands are:

```powershell
python -m pip install -r requirements.txt
python src/download.py raw
python src/pipeline.py raw build
```

## Submission artifacts

`submission/` contains the full ledger, manifest, held-out eval set, contamination report, and a deterministic 1,000-row sample. The complete cleaned corpus is deliberately omitted. `DECISIONS.md` reports the observed counts and the data judgments made during this run. `ATTRIBUTION.md` records dataset credits and applicable licenses.

## Output schema

- `clean/part-00000.jsonl`: one retained document per line with `id`, `text`, `lang`, and `source`.
- `ledger.jsonl`: one record per input with `id`, `status`, `stage`, `reason`, and `dup_of`.
- `eval.jsonl`: 100 Hindi and 100 Hinglish held-out items.
- `contamination.jsonl`: affected eval items and the training IDs removed for each.
- `manifest.json`: source revisions and hashes, thresholds, and stage counts.

## Follow-up readiness

The readers handle new CSV, TSV, JSON, JSONL, text, and Parquet inputs; column names are inferred where possible. `extract()` and `language()` are the first places to inspect if a new file uses an unusual schema or language variety. The deduplication thresholds and PII patterns are explicit near the top of `src/pipeline.py`.
