"""
================================================================================
 E-COMMERCE SALES DATA PIPELINE
 Demonstrates: Python/Pandas → Data Sources → SQL/DB → ETL → Data Quality
================================================================================
"""

import os
import logging
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass
from typing import Optional, List
import json

import pandas as pd
import numpy as np
from sqlalchemy import create_engine, text


def utc_now() -> datetime:
    """Timezone-aware current UTC time (replacement for deprecated datetime.utcnow())."""
    return datetime.now(timezone.utc)


# ==============================================================================
# 0. LOGGING SETUP
# ==============================================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("ecommerce_pipeline")


# ==============================================================================
# 1. CONFIGURATION
# ==============================================================================
@dataclass
class Config:
    """Central configuration for the pipeline."""
    db_path: str = "ecommerce.db"
    raw_data_dir: str = "data/raw"
    processed_data_dir: str = "data/processed"
    quality_report_path: str = "data/quality_report.json"
    batch_date: str = utc_now().strftime("%Y-%m-%d")


CONFIG = Config()
os.makedirs(CONFIG.raw_data_dir, exist_ok=True)
os.makedirs(CONFIG.processed_data_dir, exist_ok=True)


# ==============================================================================
# 2. DATA SOURCES — Simulated External Systems (CSV/API style)
# ==============================================================================
class DataSources:
    """
    Simulates external data sources:
      - Orders API (returns JSON-like records)
      - Customers CSV file
      - Products CSV file
    """

    @staticmethod
    def fetch_orders_from_api() -> pd.DataFrame:
        """Simulates hitting an Orders REST API."""
        logger.info("Fetching orders from API...")
        np.random.seed(42)
        n = 500
        orders = pd.DataFrame({
            "order_id": range(1001, 1001 + n),
            "customer_id": np.random.randint(1, 101, n),
            "product_id": np.random.randint(1, 51, n),
            "quantity": np.random.randint(1, 6, n),
            "order_date": [
                (utc_now() - timedelta(days=int(np.random.randint(0, 30)))).strftime("%Y-%m-%d")
                for _ in range(n)
            ],
            "status": np.random.choice(
                ["completed", "pending", "cancelled", "refunded"],
                n,
                p=[0.75, 0.15, 0.07, 0.03],
            ),
        })
        # Inject some dirty data on purpose (to be cleaned in transform)
        orders.loc[5, "quantity"] = -1
        orders.loc[10, "customer_id"] = None
        orders.loc[15, "order_id"] = orders.loc[14, "order_id"]  # duplicate
        logger.info(f"Fetched {len(orders)} orders.")
        return orders

    @staticmethod
    def load_customers_csv() -> pd.DataFrame:
        """Simulates loading a customers CSV."""
        logger.info("Loading customers CSV...")
        np.random.seed(1)
        customers = pd.DataFrame({
            "customer_id": range(1, 101),
            "name": [f"Customer_{i}" for i in range(1, 101)],
            "email": [f"user{i}@example.com" for i in range(1, 101)],
            "country": np.random.choice(["US", "UK", "DE", "IN", "BR", "JP"], 100),
            "signup_date": [
                (utc_now() - timedelta(days=int(np.random.randint(1, 365)))).strftime("%Y-%m-%d")
                for _ in range(100)
            ],
        })
        path = os.path.join(CONFIG.raw_data_dir, "customers.csv")
        customers.to_csv(path, index=False)
        logger.info(f"Saved customers CSV → {path}")
        return customers

    @staticmethod
    def load_products_csv() -> pd.DataFrame:
        """Simulates loading a products CSV."""
        logger.info("Loading products CSV...")
        np.random.seed(2)
        products = pd.DataFrame({
            "product_id": range(1, 51),
            "product_name": [f"Product_{i}" for i in range(1, 51)],
            "category": np.random.choice(
                ["Electronics", "Clothing", "Books", "Home", "Sports"], 50
            ),
            "unit_price": np.round(np.random.uniform(5, 500, 50), 2),
        })
        path = os.path.join(CONFIG.raw_data_dir, "products.csv")
        products.to_csv(path, index=False)
        logger.info(f"Saved products CSV → {path}")
        return products


# ==============================================================================
# 3. DATABASE LAYER (SQL / SQLite via SQLAlchemy)
# ==============================================================================
class DatabaseManager:
    """Handles all SQLite/SQL interaction."""

    def __init__(self, db_path: str = CONFIG.db_path):
        self.engine = create_engine(f"sqlite:///{db_path}", future=True)
        logger.info(f"Connected to database: {db_path}")

    # --------------------------------------------------------------------------
    # SCHEMA
    # --------------------------------------------------------------------------
    def create_schema(self):
        """Creates the star-schema warehouse tables."""
        ddl = """
        CREATE TABLE IF NOT EXISTS dim_customers (
            customer_id   INTEGER PRIMARY KEY,
            name          TEXT,
            email         TEXT,
            country       TEXT,
            signup_date   DATE
        );

        CREATE TABLE IF NOT EXISTS dim_products (
            product_id    INTEGER PRIMARY KEY,
            product_name  TEXT,
            category      TEXT,
            unit_price    REAL
        );

        CREATE TABLE IF NOT EXISTS fact_orders (
            order_id      INTEGER PRIMARY KEY,
            customer_id   INTEGER,
            product_id    INTEGER,
            quantity      INTEGER,
            order_date    DATE,
            status        TEXT,
            total_amount  REAL,
            ingested_at   TIMESTAMP
        );

        CREATE TABLE IF NOT EXISTS data_quality_log (
            check_name    TEXT,
            status        TEXT,
            details       TEXT,
            run_at        TIMESTAMP
        );
        """
        with self.engine.begin() as conn:
            for stmt in ddl.strip().split(";"):
                if stmt.strip():
                    conn.execute(text(stmt))
        logger.info("Schema created/verified.")

    # --------------------------------------------------------------------------
    # UPSERT (idempotent load) — THE FIX
    # --------------------------------------------------------------------------
    def upsert_dataframe(self, df: pd.DataFrame, table: str, pk_cols: List[str]):
        """
        Upsert a DataFrame into a table using SQLite's ON CONFLICT DO UPDATE.

        This is idempotent: running the pipeline multiple times produces
        the same result (no duplicate-key crashes).

        Args:
            df:      DataFrame to load
            table:   target table name
            pk_cols: list of primary key columns (e.g. ["customer_id"])
        """
        if df.empty:
            logger.warning(f"No rows to upsert into {table}.")
            return

        # Convert Timestamp columns to ISO strings so SQLite binds cleanly
        df = df.copy()
        for col in df.columns:
            if pd.api.types.is_datetime64_any_dtype(df[col]):
                df[col] = df[col].dt.strftime("%Y-%m-%d %H:%M:%S")

        cols = list(df.columns)
        non_pk_cols = [c for c in cols if c not in pk_cols]

        placeholders = ", ".join(f":{c}" for c in cols)
        col_list      = ", ".join(cols)
        conflict_cols = ", ".join(pk_cols)

        if non_pk_cols:
            update_clause = ", ".join(f"{c}=excluded.{c}" for c in non_pk_cols)
            sql = f"""
                INSERT INTO {table} ({col_list})
                VALUES ({placeholders})
                ON CONFLICT({conflict_cols}) DO UPDATE SET
                    {update_clause}
            """
        else:
            # Only PK columns — nothing to update
            sql = f"""
                INSERT INTO {table} ({col_list})
                VALUES ({placeholders})
                ON CONFLICT({conflict_cols}) DO NOTHING
            """

        records = df.to_dict(orient="records")

        with self.engine.begin() as conn:
            conn.execute(text(sql), records)

        logger.info(f"Upserted {len(df)} rows → {table}")

    # --------------------------------------------------------------------------
    # HELPERS
    # --------------------------------------------------------------------------
    def read_query(self, sql: str) -> pd.DataFrame:
        """Runs a SELECT query and returns a DataFrame."""
        with self.engine.connect() as conn:
            return pd.read_sql(text(sql), conn)

    def log_quality(self, check_name: str, status: str, details: str):
        with self.engine.begin() as conn:
            conn.execute(
                text("""INSERT INTO data_quality_log (check_name, status, details, run_at)
                        VALUES (:n, :s, :d, :t)"""),
                {
                    "n": check_name,
                    "s": status,
                    "d": details,
                    # ISO string avoids sqlite3's deprecated default datetime adapter
                    "t": utc_now().strftime("%Y-%m-%d %H:%M:%S"),
                },
            )


# ==============================================================================
# 4. ETL PIPELINE
# ==============================================================================
class ETLPipeline:
    """
    Extract → Transform → Load
    """

    def __init__(self, db: DatabaseManager):
        self.db = db

    # ---------- EXTRACT ----------
    def extract(self) -> dict:
        logger.info("=== EXTRACT PHASE ===")
        return {
            "orders": DataSources.fetch_orders_from_api(),
            "customers": DataSources.load_customers_csv(),
            "products": DataSources.load_products_csv(),
        }

    # ---------- TRANSFORM ----------
    def transform(self, raw: dict) -> dict:
        logger.info("=== TRANSFORM PHASE ===")
        orders = raw["orders"].copy()
        customers = raw["customers"].copy()
        products = raw["products"].copy()

        # 1) Clean orders
        orders = orders.dropna(subset=["customer_id"])
        orders = orders[orders["quantity"] > 0]
        orders["order_date"] = pd.to_datetime(orders["order_date"])
        orders = orders.drop_duplicates(subset=["order_id"], keep="first")

        # 2) Enrich: join with products to get unit_price
        orders = orders.merge(
            products[["product_id", "unit_price"]], on="product_id", how="left"
        )
        orders["total_amount"] = (orders["quantity"] * orders["unit_price"]).round(2)

        # 3) Business rule: cancelled/refunded orders → total_amount = 0
        orders.loc[orders["status"].isin(["cancelled", "refunded"]), "total_amount"] = 0.0

        # 4) Add ingestion timestamp (timezone-aware UTC)
        orders["ingested_at"] = utc_now()

        # 5) Keep only warehouse columns
        fact_orders = orders[[
            "order_id", "customer_id", "product_id", "quantity",
            "order_date", "status", "total_amount", "ingested_at",
        ]]

        # 6) Dimensions
        dim_customers = customers[[
            "customer_id", "name", "email", "country", "signup_date"
        ]]
        dim_products = products[[
            "product_id", "product_name", "category", "unit_price"
        ]]

        logger.info(
            f"Transformed: {len(fact_orders)} orders, "
            f"{len(dim_customers)} customers, {len(dim_products)} products."
        )
        return {
            "fact_orders": fact_orders,
            "dim_customers": dim_customers,
            "dim_products": dim_products,
        }

    # ---------- LOAD ----------
    def load(self, transformed: dict):
        logger.info("=== LOAD PHASE ===")

        # Idempotent upserts — safe to run any number of times
        self.db.upsert_dataframe(
            transformed["dim_customers"], "dim_customers", ["customer_id"]
        )
        self.db.upsert_dataframe(
            transformed["dim_products"], "dim_products", ["product_id"]
        )
        self.db.upsert_dataframe(
            transformed["fact_orders"], "fact_orders", ["order_id"]
        )

        # Save a parquet copy for downstream consumers (optional)
        out_path = os.path.join(
            CONFIG.processed_data_dir, f"fact_orders_{CONFIG.batch_date}.parquet"
        )
        transformed["fact_orders"].to_parquet(out_path, index=False)
        logger.info(f"Saved processed parquet → {out_path}")

    # ---------- RUN ----------
    def run(self):
        raw = self.extract()
        transformed = self.transform(raw)
        self.load(transformed)
        return transformed


# ==============================================================================
# 5. DATA QUALITY CHECKS
# ==============================================================================
class DataQuality:
    """Runs configurable data-quality checks against warehouse tables."""

    def __init__(self, db: DatabaseManager):
        self.db = db
        self.results = []

    def _record(self, name: str, passed: bool, details: str):
        status = "PASS" if passed else "FAIL"
        logger.info(f"[DQ] {name}: {status} — {details}")
        self.results.append({"check": name, "status": status, "details": details})
        self.db.log_quality(name, status, details)

    def check_not_null(self, table: str, column: str):
        df = self.db.read_query(
            f"SELECT COUNT(*) AS c FROM {table} WHERE {column} IS NULL"
        )
        bad = int(df.iloc[0]["c"])
        self._record(f"not_null::{table}.{column}", bad == 0, f"{bad} nulls")

    def check_unique(self, table: str, column: str):
        df = self.db.read_query(
            f"SELECT COUNT(*) - COUNT(DISTINCT {column}) AS d FROM {table}"
        )
        dupes = int(df.iloc[0]["d"])
        self._record(f"unique::{table}.{column}", dupes == 0, f"{dupes} duplicates")

    def check_positive(self, table: str, column: str):
        df = self.db.read_query(
            f"SELECT COUNT(*) AS c FROM {table} WHERE {column} < 0"
        )
        bad = int(df.iloc[0]["c"])
        self._record(f"positive::{table}.{column}", bad == 0, f"{bad} negatives")

    def check_referential_integrity(self, fact: str, fk: str, dim: str, pk: str):
        sql = f"""
            SELECT COUNT(*) AS c FROM {fact} f
            LEFT JOIN {dim} d ON f.{fk} = d.{pk}
            WHERE d.{pk} IS NULL
        """
        df = self.db.read_query(sql)
        orphans = int(df.iloc[0]["c"])
        self._record(
            f"ref_integrity::{fact}.{fk}→{dim}.{pk}",
            orphans == 0,
            f"{orphans} orphans",
        )

    def check_row_count(self, table: str, min_rows: int):
        df = self.db.read_query(f"SELECT COUNT(*) AS c FROM {table}")
        n = int(df.iloc[0]["c"])
        self._record(f"row_count::{table}>= {min_rows}", n >= min_rows, f"{n} rows")

    def run_all(self):
        logger.info("=== DATA QUALITY PHASE ===")
        self.check_not_null("dim_customers", "customer_id")
        self.check_not_null("dim_products", "product_id")
        self.check_not_null("fact_orders", "order_id")
        self.check_unique("dim_customers", "customer_id")
        self.check_unique("dim_products", "product_id")
        self.check_unique("fact_orders", "order_id")
        self.check_positive("fact_orders", "total_amount")
        self.check_referential_integrity(
            "fact_orders", "customer_id", "dim_customers", "customer_id"
        )
        self.check_referential_integrity(
            "fact_orders", "product_id", "dim_products", "product_id"
        )
        self.check_row_count("fact_orders", 100)

        # Save JSON report
        with open(CONFIG.quality_report_path, "w") as f:
            json.dump(self.results, f, indent=2)

        failed = [r for r in self.results if r["status"] == "FAIL"]
        if failed:
            logger.warning(f"{len(failed)} data-quality checks FAILED.")
        else:
            logger.info("All data-quality checks PASSED ✅")
        return self.results


# ==============================================================================
# 6. ANALYTICS (Post-ETL Business Queries)
# ==============================================================================
class Analytics:
    def __init__(self, db: DatabaseManager):
        self.db = db

    def top_categories(self, limit: int = 5) -> pd.DataFrame:
        sql = f"""
            SELECT p.category,
                   SUM(f.total_amount) AS revenue,
                   SUM(f.quantity)     AS units_sold
            FROM fact_orders f
            JOIN dim_products p ON f.product_id = p.product_id
            WHERE f.status = 'completed'
            GROUP BY p.category
            ORDER BY revenue DESC
            LIMIT {limit}
        """
        return self.db.read_query(sql)

    def top_customers(self, limit: int = 5) -> pd.DataFrame:
        sql = f"""
            SELECT c.name, c.country,
                   SUM(f.total_amount) AS lifetime_value,
                   COUNT(f.order_id)   AS orders
            FROM fact_orders f
            JOIN dim_customers c ON f.customer_id = c.customer_id
            WHERE f.status = 'completed'
            GROUP BY c.customer_id
            ORDER BY lifetime_value DESC
            LIMIT {limit}
        """
        return self.db.read_query(sql)

    def daily_revenue(self) -> pd.DataFrame:
        sql = """
            SELECT order_date,
                   COUNT(*)           AS orders,
                   SUM(total_amount)  AS revenue
            FROM fact_orders
            WHERE status = 'completed'
            GROUP BY order_date
            ORDER BY order_date
        """
        return self.db.read_query(sql)


# ==============================================================================
# 7. ORCHESTRATION ENTRYPOINT (called by Airflow DAG)
# ==============================================================================
def run_pipeline(batch_date: Optional[str] = None):
    """
    Top-level function that orchestrates the entire pipeline.
    Airflow calls this directly.
    """
    start = utc_now()
    if batch_date:
        CONFIG.batch_date = batch_date
    logger.info(f"🚀 PIPELINE START | batch_date={CONFIG.batch_date}")

    # Step 1: DB setup
    db = DatabaseManager()
    db.create_schema()

    # Step 2: ETL
    etl = ETLPipeline(db)
    etl.run()

    # Step 3: Data quality
    dq = DataQuality(db)
    dq_results = dq.run_all()
    if any(r["status"] == "FAIL" for r in dq_results):
        raise ValueError("Data quality checks failed — halting pipeline.")

    # Step 4: Analytics
    analytics = Analytics(db)
    logger.info("=== ANALYTICS ===")
    print("\n📊 TOP CATEGORIES:\n", analytics.top_categories().to_string(index=False))
    print("\n🏆 TOP CUSTOMERS:\n", analytics.top_customers().to_string(index=False))
    print(
        "\n📅 DAILY REVENUE (last 5 days):\n",
        analytics.daily_revenue().tail(5).to_string(index=False),
    )

    elapsed = (utc_now() - start).total_seconds()
    logger.info(f"✅ PIPELINE COMPLETE in {elapsed:.2f}s")
    return {"status": "success", "elapsed_seconds": elapsed}


# ==============================================================================
# 8. MAIN — local execution
# ==============================================================================
if __name__ == "__main__":
    run_pipeline()

