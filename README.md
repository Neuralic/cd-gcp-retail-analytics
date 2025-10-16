# Smart Retail Analytics — Real-Time Transaction Insights (Neuralic)

**Demo-safe, GCP-native prototype** showcasing architecture and code patterns for
Pub/Sub → Dataflow → BigQuery streaming analytics. This repository is intentionally
demo-safe and contains no active credentials. Replace placeholders when deploying
into your own GCP project.

## Overview
This project simulates a production-style pipeline that ingests retail transactions,
performs streaming aggregations, and writes results to BigQuery. It includes a
publisher simulator and a dataflow-style pipeline implemented for demonstration.

## Structure
- `publisher.py` — event simulator that emits transaction JSON into stdout or a local queue.
- `dataflow_pipeline.py` — Apache Beam pipeline (local/demo mode) that reads simulated events,
  aggregates by region, and writes to a local CSV (demo for BigQuery output).
- `requirements.txt` — Python dependencies (for display/test in a virtualenv)
- `config.yaml` — demo configuration (placeholders only)
- `schemas/bigquery_schema.json` — BigQuery table schema (example)

## How this maps to GCP
- Pub/Sub → replace the stdin/local source with `beam.io.ReadFromPubSub(...)`
- Dataflow → run the pipeline with `--runner=DataflowRunner` and proper GCP options
- BigQuery → replace local CSV writer with `beam.io.WriteToBigQuery(...)`

## Quick demo (local)
1. Create and activate a Python 3.11 virtualenv.
2. Install dependencies: `pip install -r requirements.txt`
3. In one terminal run: `python dataflow_pipeline.py`
4. In another terminal run: `python publisher.py`
5. Observe `output/aggregated_by_region.csv` updating with demo results.

## Author
Neuralic — Machine Learning & AI Automation

## License
MIT
