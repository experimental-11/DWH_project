# Dataset (zipped)

The CSV files are too large for GitHub (the sales file alone is over 200 MB, GitHub's limit is 100 MB per file), so they are stored here as zip files.

| File | Contents |
|---|---|
| `original_dataset.zip` | The 7 original source files provided for the course: `01_master_data.csv` … `07_iot_streaming_data.csv` (2023–2025, 500,000 sales, 27,216 hospital demand records, 293,425 IoT readings). |
| `generated_data_2026-01_to_2026-02.zip` | The 12 batch files created by the data generator (Airflow DAG `01_generate_source_data`) during the two demo refreshes: one file per batch source (01–06) for **January 2026** (`...__batch_20261130T1818..` – `T1819..`) and **February 2026** (`...__batch_20261130T1825..` – `T1826..`). Master data has no month (each batch adds 2 new medicines and 3 price changes); the delivery file runs one month later (February and March 2026) because the original delivery data already reaches January 2026. |

## How to use them

1. Unzip `original_dataset.zip` into `data/source/`, then follow "Step 1" in the main README (copy files 01–06 to `data/incoming/` and file 07 to `data/incoming_stream/` for the first load).
2. The generated batch files are kept as a record of the refreshes. To replay them, copy them into `data/incoming/`; the pipeline (`02_sdi_pipeline`) loads them like any new batch. New refreshes can also be generated at any time with DAG `01_generate_source_data`.
