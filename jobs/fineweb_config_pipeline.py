import argparse

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="configs/fineweb_llm.yaml")
    args = parser.parse_args()

    # TODO: Load YAML config, stream FineWeb sample, apply length/substring/dedup filters, write JSONL.
    raise NotImplementedError("Complete TODOs in jobs/fineweb_config_pipeline.py")

if __name__ == "__main__":
    main()
