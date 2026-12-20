import argparse

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--catalog", default="lakehouse")
    parser.add_argument("--run-date", required=True)
    args = parser.parse_args()

    # TODO: Check for nulls/invalid fares in silver; exit with code 1 if any fail, 0 if clean.
    raise NotImplementedError("Complete TODOs in jobs/validate_silver.py")

if __name__ == "__main__":
    main()
