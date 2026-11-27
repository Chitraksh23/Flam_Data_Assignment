#!/usr/bin/env python3
"""Fetch immutable source snapshots without modifying the downloaded bytes."""
import hashlib
import json
import os
import sys
import urllib.request
from pathlib import Path

SOURCES = [
    {
        "name": "Hindi Wikipedia 20231101 (Wikimedia Hugging Face snapshot)",
        "repo": "wikimedia/wikipedia", "revision": "b04c8d1ceb2f5cd4588862100d08de323dccfbaa",
        "path": "20231101.hi/train-00000-of-00002.parquet",
        "url": "https://huggingface.co/datasets/wikimedia/wikipedia/resolve/b04c8d1ceb2f5cd4588862100d08de323dccfbaa/20231101.hi/train-00000-of-00002.parquet?download=true",
        "license": "CC BY-SA 3.0 and GFDL (Wikipedia text; preserve attribution/share-alike obligations)",
        "sha256": "48001d229cb28d1e74c1f6bac76a1d0ccfc2ffa05c8fb9c2201a5b56108e7c58",
        "dir": "wikipedia",
    },
    {
        "name": "PHINC: A Parallel Hinglish Social Media Code-Mixed Corpus for Machine Translation",
        "repo": "veezbo/phinc", "revision": "a50e9b699599284036f934b3f5ccc42baa6724b7",
        "path": "hinglish_english_parallel_corpus.csv",
        "url": "https://huggingface.co/datasets/veezbo/phinc/resolve/a50e9b699599284036f934b3f5ccc42baa6724b7/hinglish_english_parallel_corpus.csv?download=true",
        "license": "CC BY 4.0",
        "sha256": "325ba383cd6d73e0c3128885e2a79133e612ec03d18c8b55506d0b4b12ec68ed",
        "dir": "phinc",
    },
]

def fetch(url: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists():
        return
    tmp = dest.with_suffix(dest.suffix + ".partial")
    req = urllib.request.Request(url, headers={"User-Agent": "flam-assignment-repro/1.0"})
    with urllib.request.urlopen(req, timeout=90) as r, tmp.open("wb") as w:
        while True:
            block = r.read(1024 * 1024)
            if not block: break
            w.write(block)
    os.replace(tmp, dest)

def main():
    raw = Path(sys.argv[1] if len(sys.argv) > 1 else "raw")
    metadata = []
    for item in SOURCES:
        path = raw / item["dir"] / Path(item["path"]).name
        fetch(item["url"], path)
        h = hashlib.sha256()
        with path.open("rb") as f:
            for block in iter(lambda: f.read(1024 * 1024), b""): h.update(block)
        if h.hexdigest() != item["sha256"]:
            raise SystemExit(f"SHA-256 mismatch for {path}: expected {item['sha256']}, got {h.hexdigest()}")
        metadata.append({**item, "file": str(path.relative_to(raw)), "bytes": path.stat().st_size,
                         "sha256": h.hexdigest(), "download_date": "2026-11-27"})
        print(f"{path}  {path.stat().st_size:,} bytes  sha256={h.hexdigest()}")
    (raw / "sources.json").write_text(json.dumps(metadata, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

if __name__ == "__main__": main()
