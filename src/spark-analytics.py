from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, year, month, dayofmonth, sum

# Initialize Spark session
spark = SparkSession.builder \
    .appName("Analytics on Dimensional Model") \
    .config("spark.jars", "/opt/bitnami/spark/jars/postgresql-42.6.0.jar") \
    .getOrCreate()

jdbc_url = "jdbc:postgresql://postgres-container:5432/dvdrental"
properties = {
    "user": "postgres",
    "password": "postgres",
    "driver": "org.postgresql.Driver"
}

# Load tables from PostgreSQL into DataFrames
fact_rental_df = spark.read.jdbc(jdbc_url, '"public"."fact_rental"', properties=properties)
dim_film_df = spark.read.jdbc(jdbc_url, '"public"."dim_film"', properties=properties)
dim_customer_df = spark.read.jdbc(jdbc_url, '"public"."dim_customer"', properties=properties)
dim_store_df = spark.read.jdbc(jdbc_url, '"public"."dim_store"', properties=properties)
dim_date_df = spark.read.jdbc(jdbc_url, '"public"."dim_date"', properties=properties)

# Top Rented Films (Based on rental count)
top_rented_films = fact_rental_df.groupBy("film_id") \
    .count() \
    .join(dim_film_df, fact_rental_df.film_id == dim_film_df.film_id) \
    .orderBy("count", ascending=False)

top_rented_films.select("title", "count").show(5, truncate=False)

# Rentals Per Customer (How many rentals per customer)
rentals_per_customer = fact_rental_df.groupBy("customer_id") \
    .count() \
    .join(dim_customer_df, fact_rental_df.customer_id == dim_customer_df.customer_id) \
    .orderBy("count", ascending=False)

rentals_per_customer.select("first_name", "last_name", "count").show(5, truncate=False)

# Rentals by Store (Performance of each store)
rentals_per_store = fact_rental_df.groupBy("store_id") \
    .count() \
    .join(dim_store_df, fact_rental_df.store_id == dim_store_df.store_id) \
    .orderBy("count", ascending=False)

rentals_per_store.show(5)

# Monthly Rental Trends (Rental trends over time)
monthly_trends = fact_rental_df.groupBy("date_id") \
    .count() \
    .join(dim_date_df, fact_rental_df.date_id == dim_date_df.date_id) \
    .groupBy("year", "month") \
    .sum("count") \
    .orderBy("year", "month")

monthly_trends.show(5)

# Rentals by Year
rentals_by_year = fact_rental_df.groupBy("date_id") \
    .count() \
    .join(dim_date_df, fact_rental_df.date_id == dim_date_df.date_id) \
    .groupBy("year") \
    .sum("count") \
    .orderBy("year")

rentals_by_year.show(5)

# Stop Spark session
spark.stop()
