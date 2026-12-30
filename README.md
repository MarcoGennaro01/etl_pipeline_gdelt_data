# GDELT Data Pipeline

> **TL;DR**: A GCP pipeline that ingests GDELT geopolitical events, moves them from Cloud Storage to BigQuery, and builds a weekly data mart to predict deteriorating media tone by country. The distributed XGBoost classifier on Spark/Dataproc achieves 0.7562 AUC-ROC on the test set, outperforming a naive baseline.

## Stack and Flow

`GDELT events` -> `GCS` -> `BigQuery staging` -> `warehouse` -> `ML data mart` -> `Spark XGBoost`

- **Infrastructure**: Terraform, Cloud Storage, BigQuery, Dataproc.
- **Ingestion**: Daily GDELT `CSV.zip` files are converted to `gzip` and uploaded to `gs://<bucket>/data/`.
- **Processing**: BigQuery loads, types, and aggregates data by week and country.
- **Training**: A PySpark batch reads the data mart from BigQuery and writes metrics and a JSON model to Cloud Storage.

## Quick Start

Prerequisites: Python 3, Terraform >= 1.5, authenticated Google Cloud CLI access, and permissions to provision a GCP project and attach its billing account.

```powershell
python -m venv env
.\env\Scripts\Activate.ps1
pip install -r requirements.txt
gcloud auth application-default login
```

Provision the infrastructure. First create `infra/terraform.tfvars` from [`infra/terraform.tfvars.example`](infra/terraform.tfvars.example) and supply the project ID, billing account, region, bucket, dataset, and table names.

```powershell
cd infra
terraform init
terraform apply
cd ..
```

Create a `.env` file in the repository root:

```dotenv
GCP_PROJECT_ID=<project-id>
GCP_BUCKET_NAME=<bucket-name>
BIG_QUERY_DATASET=<dataset-id>
STAGING_TABLE_NAME=events_raw
WH_TABLE_NAME=events
DM_TABLE_NAME=events_ml
```

Ingest a GDELT date range, then build the warehouse and data mart:

```powershell
python create_data_lake.py --start 2024-01-01 --end 2024-01-31
python create_dw_dm.py
```

## Data

The staging layer retains the tab-delimited GDELT feed, including event, actor, geography, and source fields; all fields initially enter as `STRING`. The warehouse applies analysis-ready types: `DATE`, `FLOAT64` (`GoldsteinScale`, `AvgTone`), `INT64` (`Total_sources`), and country/class codes as `STRING`.

The data mart contains one row per week and country, with weighted tone and Goldstein-scale averages, source volume, proportions across the four `QuadClass` values, and five-week rolling statistics. It keeps countries with at least 60% temporal coverage. The binary `Target` is `1` when the following week's `WeightedAvgTone` declines.

Data is split into two temporal sets: training contains rows with `week < 2025-01-01`, while testing contains rows with `week >= 2025-01-01`. The warehouse is filtered from `2015-01-01` onward. The exact final test date depends on the data loaded into the pipeline.

## Model

[`notebooks/ml_boosting.py`](notebooks/ml_boosting.py) trains a `SparkXGBClassifier` with a temporal split: training before `2025-01-01`, testing from that date onward. Features exclude `Target`, `Country_code`, and `week`; training uses four workers, `hist`, maximum depth 6, learning rate 0.1, subsample 0.8.

The job exports AUC-ROC, accuracy, and specificity to `gs://<bucket>/metrics/xgboost_metrics.json`, and stores the model at `gs://<bucket>/models/xgboost_model.json`. [`notebooks/ml.ipynb`](notebooks/ml.ipynb) contains the Dataproc submission command.

## ML Results

The task is a weekly, country-level binary classification problem. `Target` is `1` when the weighted average tone decreases in the following week, and `0` otherwise. The model uses five-week rolling means and standard deviations, along with the weekly proportions of the four `QuadClass` event categories.

### Dataset and split

| Aspect | Details |
|---|---|
| Source | GDELT geopolitical events aggregated by ISO week and country |
| Warehouse period | From `2015-01-01` onward |
| Aggregation level | One row per week and country |
| Target | `1` if `WeightedAvgTone` declines in the following week; otherwise `0` |
| Temporal split | Training: `week < 2025-01-01`; testing: `week >= 2025-01-01` |
| Missing data | Rows with null `avg_tone_ma_5w`, `goldstein_ma_5w`, `Target`, `goldstein_sd_5w`, or `avg_tone_sd_5w` are excluded |
| Model features | All data-mart columns except `Target`, `Country_code`, and `week` |
| Model | `SparkXGBClassifier` with four workers, `hist`, depth 6, learning rate 0.1, and subsample 0.8 |

### Final model comparison

| Model | AUC-ROC | Accuracy | Specificity |
|---|---:|---:|---:|
| Naive model (previous target inverted) | 0.6383 | 63.82% | 63.05% |
| XGBoost | 0.7562 | 68.43% | 65.88% |
| Improvement | +0.1179 | +4.61 percentage points | +2.83 percentage points |

XGBoost improved AUC-ROC from `0.6383` to `0.7562`, accuracy from `63.82%` to `68.43%`, and specificity from `63.05%` to `65.88%`. This indicates stronger class separation and classification performance than the naive temporal baseline. The specificity result means that XGBoost identified `65.88%` of weeks without a tone decline correctly.

GDELT remains a noisy source: reporting biases and changing geopolitical conditions may limit generalization. The reported metrics describe performance on the available temporal test set and do not guarantee future results.