# Data Warehouse Implementation for Supply Chain and Logistics Data Hub

This repository contains a scaffold for a Data Warehouse project focused on Supply Chain and Logistics. It includes:

- Star schema SQL Server DDL under `sql/`.
- A FastAPI-based ETL pipeline scaffold under `etl_app/` that extracts from CSV/Parquet/API, transforms, and loads into SQL Server.
- Sample data generator under `sample_data/`.
- Documentation and guidance for Power BI and ML integration under `docs/`.

## Assumptions:
- We'll use FastAPI for the ETL API and runner. If you prefer Flask, most code can be adapted.
- SQL Server will host the Data Warehouse schema (scripts provided).

## Quickstart (local testing):

1. Create a Python virtual environment and install dependencies:
   ```powershell
   python -m venv .venv
   .venv\Scripts\Activate.ps1
   python -m pip install -r requirements.txt
   ```

2. Generate sample CSVs (for local testing):
   ```powershell
   python sample_data/generate_sample_data.py
   ```

3. Configure your SQL Server connection in `config.yaml`.

4. Run the FastAPI app (for manual ETL triggers):
   ```powershell
   uvicorn etl_app.main:app --reload
   ```

5. POST to `/run-etl` or open `http://127.0.0.1:8000/docs` for the interactive docs.

See `docs/` for Power BI and ML integration guidance.