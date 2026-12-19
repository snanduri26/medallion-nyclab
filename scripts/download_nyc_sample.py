import os
import requests
import yaml

with open("configs/pipeline.yaml", "r") as f:
    cfg = yaml.safe_load(f)

url = cfg["nyc_taxi"]["source_url"]
ym = cfg["nyc_taxi"]["year_month"]
out_dir = "data/raw"
os.makedirs(out_dir, exist_ok=True)
out_path = os.path.join(out_dir, f"yellow_tripdata_{ym}.parquet")

print(f"Downloading {url} -> {out_path} ...")
r = requests.get(url, stream=True, timeout=60)
r.raise_for_status()
with open(out_path, "wb") as f:
    for chunk in r.iter_content(chunk_size=1024 * 1024):
        if chunk:
            f.write(chunk)
print("Download complete:", out_path)
