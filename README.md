# Amazon Sales - Skewness Fix & Broadcast Join | PySpark

## Problem
The Amazon `sales.csv` file (1465 records) has Data Skewness in the `category` column.
`Electronics` has a very high number of products, while some categories have very few products.
Because of this, one Spark worker gets heavy load and others remain idle, which makes the job slow.

## Solution
1.  **Skewness Check:** Used `groupBy("category").count()` to find where the skew exists.
2.  **Skewness Fix (Salting):** Created a `salted_key` using `category + "_" + random(0-9)` and used `repartition(10)`. This split the large partition into 10 small partitions.
3.  **Broadcast Join:** Used `broadcast()` on the small table (3 rows - Category, Priority) and sent its copy to all workers. This avoids shuffle and makes the join fast.
4.  **AQE Enabled:** Enabled `spark.sql.adaptive.enabled = true` and `spark.sql.adaptive.skewJoin.enabled = true` so Spark can handle skew automatically.

## Tech Stack
- Python, PySpark, Spark SQL

## How to Run
```bash
python main.py