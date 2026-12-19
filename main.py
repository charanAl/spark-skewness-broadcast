from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, broadcast, rand, concat, lit

spark = SparkSession.builder \deactivate
    .appName("Amazon-Skewness-Assignment") \
    .master("local[*]") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.skewJoin.enabled", "true") \
    .getOrCreate()

# 1. Data Load - sales.csv
df = spark.read.option("header", "true").csv("sales.csv")
print("Total Records:", df.count())
df.printSchema()

# 2. SKEWNESS CHECK - Category meeda
print("=== BEFORE FIX - Skewness ===")
df.groupBy("category").agg(count("*").alias("count")).orderBy(col("count").desc()).show(10)

# 3. SKEWNESS FIX - Salting + Repartition
df_fixed = df.withColumn("salted_key", concat(col("category"), lit("_"), (rand()*10).cast("int")))
df_fixed = df_fixed.repartition(10, "salted_key")
print("Partitions after fix:", df_fixed.rdd.getNumPartitions())

# 4. BROADCAST JOIN
small_data = [("Electronics", "High"), ("Computers&Accessories", "High"), ("MusicalInstruments", "Low")]
small_df = spark.createDataFrame(small_data, ["category", "Priority"])
result = df.join(broadcast(small_df), "category")
print("=== AFTER BROADCAST JOIN ===")
result.show(5)

spark.stop()
print("Assignment Completed!")