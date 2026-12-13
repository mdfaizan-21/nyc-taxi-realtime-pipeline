# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Gold Layer: Business Analytics & Spark SQL Queries
# MAGIC
# MAGIC Precomputes the five Gold analytical Delta tables (`gold_daily_revenue`, `gold_hourly_trips`,
# MAGIC `gold_zone_analysis`, `gold_payment_analysis`, `gold_trip_metrics`) from the Silver table and
# MAGIC executes Spark SQL queries (including `RANK()`, `DENSE_RANK()`, and `ROW_NUMBER()` window functions)
# MAGIC to answer core business questions.

# COMMAND ----------

import sys
from pathlib import Path

dbutils.widgets.text("catalog_name", "nyc_taxi", "Unity Catalog Name")
dbutils.widgets.text("silver_schema", "silver", "Silver Schema")
dbutils.widgets.text("gold_schema", "gold", "Gold Schema")
dbutils.widgets.text("project_root", "", "Project Root Path (optional)")

catalog_name = dbutils.widgets.get("catalog_name").strip()
silver_schema = dbutils.widgets.get("silver_schema").strip()
gold_schema = dbutils.widgets.get("gold_schema").strip()
project_root_param = dbutils.widgets.get("project_root").strip()

candidates = [Path(project_root_param)] if project_root_param else []
candidates.extend([Path.cwd(), Path.cwd().parent, Path.cwd().parent.parent])
for candidate in candidates:
    if (candidate / "src" / "transformations.py").exists():
        if str(candidate) not in sys.path:
            sys.path.insert(0, str(candidate))
        break

from src.transformations import (
    compute_gold_daily_revenue,
    compute_gold_hourly_trips,
    compute_gold_payment_analysis,
    compute_gold_trip_metrics,
    compute_gold_zone_analysis,
)

silver_trips_table = f"`{catalog_name}`.`{silver_schema}`.`yellow_taxi_trips`"
silver_df = spark.table(silver_trips_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1–6: Build & Save Gold Delta Tables

# COMMAND ----------

gold_tables = {
    "gold_daily_revenue": compute_gold_daily_revenue(silver_df),
    "gold_hourly_trips": compute_gold_hourly_trips(silver_df),
    "gold_zone_analysis": compute_gold_zone_analysis(silver_df),
    "gold_payment_analysis": compute_gold_payment_analysis(silver_df),
    "gold_trip_metrics": compute_gold_trip_metrics(silver_df),
}

for table_name, agg_df in gold_tables.items():
    full_name = f"`{catalog_name}`.`{gold_schema}`.`{table_name}`"
    (
        agg_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(full_name)
    )
    print(f"Saved {full_name}: {spark.table(full_name).count():,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Phase 6: Spark SQL Analytical Queries (Core Business Questions 1–8)

# COMMAND ----------

# Register temp views pointing to parameterized Gold & Silver tables for clean Spark SQL cells
spark.table(silver_trips_table).createOrReplaceTempView("v_silver_trips")
for table_name in gold_tables:
    spark.table(f"`{catalog_name}`.`{gold_schema}`.`{table_name}`").createOrReplaceTempView(
        f"v_{table_name}"
    )

# COMMAND ----------

# Q1: Top pickup zones by revenue with window rankings (RANK, DENSE_RANK, ROW_NUMBER)
display(
    spark.sql(
        """
        WITH zone_totals AS (
            SELECT
                PULocationID,
                pickup_borough,
                pickup_zone,
                SUM(total_trips) AS total_trips,
                ROUND(SUM(total_revenue), 2) AS total_revenue
            FROM v_gold_zone_analysis
            GROUP BY PULocationID, pickup_borough, pickup_zone
        )
        SELECT
            PULocationID,
            pickup_borough,
            pickup_zone,
            total_trips,
            total_revenue,
            RANK() OVER (ORDER BY total_revenue DESC) AS revenue_rank,
            DENSE_RANK() OVER (ORDER BY total_revenue DESC) AS revenue_dense_rank,
            ROW_NUMBER() OVER (ORDER BY total_trips DESC) AS trip_volume_row_num
        FROM zone_totals
        ORDER BY revenue_rank
        LIMIT 20
        """
    )
)

# COMMAND ----------

# Q2 & Q3: Busiest pickup hours & weekdays by trip volume and revenue
display(
    spark.sql(
        """
        SELECT
            pickup_hour,
            SUM(total_trips) AS total_trips,
            ROUND(SUM(total_revenue), 2) AS total_revenue,
            ROUND(AVG(avg_duration_minutes), 2) AS avg_duration_minutes
        FROM v_gold_hourly_trips
        GROUP BY pickup_hour
        ORDER BY total_trips DESC
        """
    )
)

display(
    spark.sql(
        """
        SELECT
            pickup_day,
            SUM(total_trips) AS total_trips,
            ROUND(SUM(total_revenue), 2) AS total_revenue,
            ROUND(AVG(avg_fare_per_trip), 2) AS avg_fare_per_trip
        FROM v_gold_daily_revenue
        GROUP BY pickup_day
        ORDER BY total_trips DESC
        """
    )
)

# COMMAND ----------

# Q4, Q5, Q6: Average trip duration, payment distribution, and average credit card tip
display(
    spark.sql(
        """
        SELECT
            ROUND(SUM(avg_duration_minutes * total_trips) / SUM(total_trips), 2) AS weighted_avg_duration_minutes,
            ROUND(SUM(avg_distance * total_trips) / SUM(total_trips), 2) AS weighted_avg_distance_miles,
            SUM(total_trips) AS total_trips,
            ROUND(SUM(total_revenue), 2) AS total_revenue
        FROM v_gold_trip_metrics
        """
    )
)

display(
    spark.sql(
        """
        SELECT
            payment_type,
            payment_type_name,
            total_trips,
            ROUND(total_trips * 100.0 / SUM(total_trips) OVER (), 2) AS trip_share_pct,
            total_revenue,
            avg_tip_amount
        FROM v_gold_payment_analysis
        ORDER BY total_trips DESC
        """
    )
)

# COMMAND ----------

# Q7 & Q8: Borough taxi demand & monthly revenue progression (January to March)
display(
    spark.sql(
        """
        SELECT
            COALESCE(pickup_borough, 'Unknown') AS pickup_borough,
            SUM(total_trips) AS total_trips,
            ROUND(SUM(total_revenue), 2) AS total_revenue,
            RANK() OVER (ORDER BY SUM(total_trips) DESC) AS demand_rank
        FROM v_gold_zone_analysis
        GROUP BY COALESCE(pickup_borough, 'Unknown')
        ORDER BY total_trips DESC
        """
    )
)

display(
    spark.sql(
        """
        SELECT
            pickup_month,
            total_trips,
            total_revenue,
            avg_fare_amount,
            avg_duration_minutes,
            avg_distance
        FROM v_gold_trip_metrics
        ORDER BY pickup_month
        """
    )
)
