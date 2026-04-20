from pyspark.sql import SparkSession
from pyspark.sql.functions import sum

spark = SparkSession.builder \
    .appName("Choco Pipeline") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.7.3") \
            .getOrCreate()

# Read from Postgres
df_sales = spark.read.format("jdbc") \
    .option("url", "jdbc:postgresql://localhost:5434/choco_pipeline") \
    .option("dbtable", "sales") \
    .option("user", "user") \
    .option("password", "choco") \
    .option("driver", "org.postgresql.Driver") \
    .load()

df_products = spark.read.format("jdbc") \
    .option("url", "jdbc:postgresql://localhost:5434/choco_pipeline") \
    .option("dbtable", "products") \
    .option("user", "user") \
    .option("password", "choco") \
    .option("driver", "org.postgresql.Driver") \
    .load()

# Join sales and products
df_sales_products = df_sales.join(df_products, "product_id", "inner")

# Aggregate by date and product
df_sales_products_agg = df_sales_products.groupBy("order_date", "product_id").agg(
    sum("profit").alias("total_profit"),
    sum("quantity").alias("total_quantity")
)

# Write back to Postgres
df_sales_products_agg.write.format("jdbc") \
    .option("url", "jdbc:postgresql://localhost:5434/choco_pipeline") \
    .option("dbtable", "sales_products_agg") \
    .option("user", "user") \
    .option("password", "choco") \
    .option("driver", "org.postgresql.Driver") \
    .mode("overwrite") \
    .save()

spark.stop()