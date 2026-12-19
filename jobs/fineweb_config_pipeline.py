import argparse
import json
import os
import yaml

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="configs/fineweb_llm.yaml")
    args = parser.parse_args()

    with open(args.config, "r") as f:
        cfg = yaml.safe_load(f)

    from datasets import load_dataset
    ds = load_dataset(cfg["dataset"]["name"], split=cfg["dataset"]["split"], streaming=True)

    min_c = cfg["filters"]["min_chars"]
    max_c = cfg["filters"]["max_chars"]
    forbidden = [s.lower() for s in cfg["filters"].get("forbidden_substrings", [])]
    drop_dups = cfg["filters"].get("drop_exact_duplicates", True)
    seen = set()

    out_dir = cfg["output"]["local_dir"]
    os.makedirs(out_dir, exist_ok=True)
    out_path = os.path.join(out_dir, "fineweb_clean.jsonl")

    kept = 0
    with open(out_path, "w") as out:
        for i, row in enumerate(ds):
            if i >= cfg["dataset"]["sample_rows"]:
                break
            text = (row.get("text") or "").strip()
            if not (min_c <= len(text) <= max_c):
                continue
            low = text.lower()
            if any(bad in low for bad in forbidden):
                continue
            if drop_dups and text in seen:
                continue
            seen.add(text)
            out.write(json.dumps({"text": text}) + "\n")
            kept += 1

    print(f"Wrote {kept} clean FineWeb records to {out_path}")

if __name__ == "__main__":
    main()
