# 🛒 E-Commerce Sales Data Pipeline

A complete, beginner-to-intermediate **Data Engineering** project demonstrating:

| Concept         | Implementation                                       |
| --------------- | ---------------------------------------------------- |
| Python / Pandas | Data extraction + transformation                     |
| Data Sources    | Simulated API + CSV files                            |
| SQL / Databases | SQLite star schema (fact + dimensions)               |
| ETL             | Extract → Transform → Load classes                   |
| Data Quality    | Null, unique, positive, referential-integrity checks |
| Airflow         | DAG with retries, schedules, task dependencies       |
| Git / GitHub    | Version control ready (.gitignore included)          |

## 🚀 Quick Start

```bash
# 1. Setup
python -m venv venv && source venv/bin/activate     # Windows: venv\Scripts\activate
pip install -r requirements.txt

# 2. Run the pipeline locally
python data_pipeline.py

# 3. Inspect the SQLite warehouse
sqlite3 ecommerce.db "SELECT * FROM fact_orders LIMIT 5;"
```

## 📊 What Happens When You Run It

1. **Extract** — Pulls orders (simulated API) + loads customers & products (CSV).
2. **Transform** — Cleans nulls/dupes/negatives, joins products for price, computes `total_amount`.
3. **Load** — Writes to a SQLite star schema (`fact_orders` + `dim_customers` + `dim_products`).
4. **Data Quality** — Runs 10 checks, logs results to `data_quality_log`, saves JSON report.
5. **Analytics** — Prints top categories, top customers, daily revenue.

## 🌀 Running with Airflow

```bash
export AIRFLOW_HOME=$(pwd)/airflow
airflow db init
airflow standalone
# Open http://localhost:8080 — enable the `ecommerce_sales_pipeline` DAG
```

## 📤 Publish to GitHub

```bash
git init
git add .
git commit -m "feat: e-commerce data pipeline (ETL + DQ + Airflow)"
git branch -M main
git remote add origin https://github.com/<your-username>/ecommerce-pipeline.git
git push -u origin main
```

## 🧠 Extending the Project

- Swap SQLite → Postgres (`create_engine("postgresql://...")`).
- Replace simulated API with `requests.get(...)`.
- Add `Great Expectations` for richer DQ.
- Deploy to Docker + Airflow on Kubernetes.
- Add dbt models on top of `fact_orders`.

## 📄 License

MIT
