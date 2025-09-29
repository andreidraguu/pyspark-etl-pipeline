# PySpark ETL Pipeline with Postgres (Dockerized)

This project demonstrates an **end-to-end ETL pipeline**:
- Ingests **1M+ sales records (CSV)**
- Transforms data in **PySpark** (filter, aggregate, window functions)
- Loads results into **Postgres** using JDBC
- Fully reproducible with **Docker Compose**

## Quick Start
```bash
# Start Postgres
docker compose up -d postgres

# Generate dummy sales data
python generate_data.py

# Run PySpark ETL (in container)
docker compose run --rm spark-job

# Verify in Postgres
docker compose exec postgres psql -U demo -d demo -c "SELECT COUNT(*) FROM public.sales_agg_daily;"
