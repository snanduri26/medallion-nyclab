"""Config-driven FineWeb prep: stream a sample, filter it, write JSONL for LLM training.

Plain Python, not Spark: 2,000 documents fit easily in memory.
The same ideas as silver apply to text:
  - quality rules   -> length, language score, boilerplate
  - quarantine      -> every dropped doc is counted by reason
  - dedup           -> exact duplicates by a hash of the normalised text
  - idempotent      -> output path is keyed by run date and overwritten on re-run

Usage:  python jobs/fineweb_config_pipeline.py --config configs/fineweb_llm.yaml --run-date 2025-01-31
"""
import argparse
import hashlib
import json
import os
from collections import Counter

import yaml
from datasets import load_dataset


def normalise(text):
    return " ".join(text.lower().split())


def drop_reason(doc, f, forbidden, seen_hashes):
    """Return why a document is dropped, or None to keep it. First failing filter wins."""
    text = doc.get("text") or ""
    if len(text) < f["min_chars"]:
        return "too_short"
    if len(text) > f["max_chars"]:
        return "too_long"
    if doc.get("language_score") is not None and doc["language_score"] < f.get("min_language_score", 0):
        return "low_language_score"
    lowered = text.lower()
    if any(s in lowered for s in forbidden):
        return "boilerplate"
    if f.get("drop_exact_duplicates"):
        h = hashlib.sha1(normalise(text).encode("utf-8")).hexdigest()
        if h in seen_hashes:
            return "exact_duplicate"
        seen_hashes.add(h)
    return None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="configs/fineweb_llm.yaml")
    parser.add_argument("--run-date", required=True)
    args = parser.parse_args()

    cfg = yaml.safe_load(open(args.config))
    d, f, out = cfg["dataset"], cfg["filters"], cfg["output"]
    forbidden = [s.lower() for s in f.get("forbidden_substrings", [])]

    # streaming=True reads documents one by one over the network; nothing big is downloaded
    stream = load_dataset(d["name"], name=d.get("subset"), split=d["split"], streaming=True)

    stats, seen, kept = Counter(), set(), []
    for i, doc in enumerate(stream):
        if i >= d["sample_rows"]:
            break
        stats["read"] += 1
        reason = drop_reason(doc, f, forbidden, seen)
        if reason:
            stats[f"dropped_{reason}"] += 1
            continue
        kept.append({"id": doc.get("id"), "url": doc.get("url"), "text": doc["text"],
                     "language_score": doc.get("language_score"), "token_count": doc.get("token_count")})
    stats["kept"] = len(kept)

    run_dir = os.path.join(out["local_dir"], f"run_date={args.run_date}")
    os.makedirs(run_dir, exist_ok=True)
    data_path = os.path.join(run_dir, "part-00000.jsonl")
    with open(data_path, "w", encoding="utf-8") as fh:          # "w" overwrites: re-runs are idempotent
        for rec in kept:
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
    stats_path = os.path.join(run_dir, "_stats.json")
    with open(stats_path, "w") as fh:
        json.dump(dict(stats), fh, indent=2)

    print("\nFineWeb prep report")
    for k, v in sorted(stats.items()):
        print(f"  {k:<28} {v}")
    print(f"  wrote {data_path}")

    if out.get("upload_to_s3"):
        import boto3                                            # credentials come from env.sh, like Spark
        bucket = os.environ["BUCKET"]
        prefix = f"{out['s3_prefix']}/run_date={args.run_date}"
        s3 = boto3.client("s3")
        for path in (data_path, stats_path):
            key = f"{prefix}/{os.path.basename(path)}"
            s3.upload_file(path, bucket, key)
            print(f"  uploaded s3://{bucket}/{key}")


if __name__ == "__main__":
    main()
