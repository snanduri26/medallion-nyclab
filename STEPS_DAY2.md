# Day 2: validation gate, FineWeb, Airflow

Copy the Day 1 pack into the repo first (it has the new `run_sql.py`, which this pack relies on).

## Every new terminal

```bash
source ~/de-lab/env.sh
cd ~/de-lab/medallion-nyclab
```
Then activate one venv, depending on what you're doing:
- `source .venv-spark/bin/activate`: running jobs by hand
- `source .venv-airflow/bin/activate`: running Airflow

## What's in this pack

| File | What it does |
|---|---|
| `jobs/validate_silver.py` | DQ gate: one scan of silver, prints a report, exit 0 = pass / 1 = fail |
| `configs/fineweb_llm.yaml` | All FineWeb settings: dataset, sample size, filters, output |
| `jobs/fineweb_config_pipeline.py` | Streams FineWeb, applies the filters, writes JSONL locally and to S3 |
| `dags/nyc_medallion_dag.py` | The Airflow pipeline: namespaces -> bronze -> silver -> validate -> [gold, fineweb] |
| `scripts/setup_airflow.sh` | One-time install of Airflow into `.venv-airflow`, plus the env settings |

---

## Step 0: Finish Day 1's time travel (Spark venv)
```bash
python jobs/time_travel_check.py
```
Expect 22 out-of-month rows in the old snapshot, 0 now.

## Step 1: Run the validation gate by hand (Spark venv)
```bash
python jobs/validate_silver.py --run-date 2025-01-31
echo "exit code: $?"
```
Expect `PASSED` and `exit code: 0`.

## Step 2: Install Airflow and FineWeb's dependency (once, about 5 minutes)
```bash
bash scripts/setup_airflow.sh
source ~/de-lab/env.sh            # load the new Airflow lines
```

## Step 3: Run FineWeb by hand (Spark venv)
```bash
source .venv-spark/bin/activate
python jobs/fineweb_config_pipeline.py --config configs/fineweb_llm.yaml --run-date 2025-01-31
head -c 600 data/llm_ready/fineweb_sample/run_date=2025-01-31/part-00000.jsonl
```
Expect a report: read=2000, a count per drop reason, kept=N, and two S3 uploads.

## Step 4: Start Airflow (its own terminal; leave it running)
```bash
source ~/de-lab/env.sh
cd ~/de-lab/medallion-nyclab
source .venv-airflow/bin/activate
airflow standalone
```
- UI: http://localhost:8080
- User `admin`. The password is printed in the terminal and saved in `~/de-lab/airflow/standalone_admin_password.txt`

## Step 5: Run the DAG
In a second terminal (the same 3 setup lines, Airflow venv):
```bash
airflow dags list | grep nyc_medallion          # Airflow found the DAG
airflow dags trigger nyc_medallion_pysql_dag -e 2025-01-31
```
Or in the UI: open `nyc_medallion_pysql_dag`, then press the play button and choose "Trigger DAG".

Watch it in the UI:
- **Grid** view: one column per run, one square per task (green = success, red = failed).
- **Graph** view: the dependency arrows.
- Click a task, then **Logs**: the same output you saw when running the job by hand.
- While a Spark task is running, http://localhost:4040 shows that task's Spark UI.

## Step 6: Prove the gate works (break it on purpose)
In `jobs/validate_silver.py`, temporarily change `"fare_amount <= 0"` to `"fare_amount <= 5"`. Trigger again.
- Expect: `validate_silver_dq` turns red, and `build_gold` and `fineweb_prep` show **upstream_failed**. They never run.
- Then change it back and press **Clear** on the red task in the UI. Airflow re-runs it and everything after it.

## Troubleshooting
- **DAG not listed:** run `airflow dags list-import-errors`.
- **A task dies with SIGSEGV / "crashed" on macOS:** add `export NO_PROXY="*"` to `~/de-lab/env.sh`, then restart `airflow standalone`.
- **Port 8080 is busy:** start with `airflow standalone` after editing `~/de-lab/airflow/airflow.cfg`, changing `web_server_port` to 8081.
