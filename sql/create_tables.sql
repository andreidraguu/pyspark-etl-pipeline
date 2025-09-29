CREATE TABLE IF NOT EXISTS sales_agg_daily (
  day DATE,
  region TEXT,
  orders INT,
  items BIGINT,
  revenue NUMERIC(18,2),
  top_customer_id BIGINT,
  top_customer_revenue NUMERIC(18,2)
);


