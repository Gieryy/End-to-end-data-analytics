from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, year, month, dayofmonth, quarter, date_format

# initialize spark session
spark = SparkSession.builder \
    .appName("Docker and postgres interaction on spark") \
    .config("spark.jars", "/opt/bitnami/spark/jars/postgresql-42.6.0.jar") \
    .getOrCreate()
    
jdbc_url = "jdbc:postgresql://postgres-container:5432/dvdrental"
properties  = {
    "user": "postgres",
    "password": "postgres",
    "driver": "org.postgresql.Driver"
}

# Load tables from PostgreSQL into DataFrames
film_df = spark.read.jdbc(jdbc_url, '"public"."film"', properties=properties)
inventory_df = spark.read.jdbc(jdbc_url, '"public"."inventory"', properties=properties)
rental_df = spark.read.jdbc(jdbc_url, '"public"."rental"', properties=properties)
customer_df = spark.read.jdbc(jdbc_url, '"public"."customer"', properties=properties)
store_df = spark.read.jdbc(jdbc_url, '"public"."store"', properties=properties)

# # Join rental -> inventory on inventory_id
# rental_inventory_df = rental_df.join(inventory_df, rental_df.inventory_id == inventory_df.inventory_id, "inner")

# # Join the result with film on film_id
# rented_films_df = rental_inventory_df.join(film_df, rental_inventory_df.film_id == film_df.film_id, "inner")

# # Select distinct rented films
# distinct_rented_films = rented_films_df.select(film_df.film_id, film_df.title).distinct()

# # Show rented films
# distinct_rented_films.show(truncate=False)

# Dimension Table
# Dim Film
dim_film = film_df.select("film_id", "title", "description", "release_year", "rental_duration", "rental_rate", "length", "replacement_cost", "rating")

# Dim Customer
dim_customer = customer_df.select("customer_id", "first_name", "last_name", "email", "create_date", "active")

# Dim Store
dim_store = store_df.select("store_id")

# Dim Date (from rental_date)
rental_dates = rental_df.select(to_date("rental_date").alias("full_date")).distinct()

dim_date = rental_dates.withColumn("date_id", date_format("full_date", "yyyyMMdd").cast("int")) \
    .withColumn("day", dayofmonth("full_date")) \
    .withColumn("month", month("full_date")) \
    .withColumn("quarter", quarter("full_date")) \
    .withColumn("year", year("full_date"))
    

# Fact Table
# Join rental → inventory
rental_inventory_df = rental_df.alias("r") \
    .join(inventory_df.alias("i"), col("r.inventory_id") == col("i.inventory_id")) \
    .join(film_df.alias("f"), col("i.film_id") == col("f.film_id")) \
    .join(customer_df.alias("c"), col("r.customer_id") == col("c.customer_id")) \
    .join(store_df.alias("s"), col("c.store_id") == col("s.store_id"))


# Create Fact Table
fact_rental = rental_inventory_df \
    .withColumn("date_id", date_format(to_date("r.rental_date"), "yyyyMMdd").cast("int")) \
    .select(
        col("r.rental_id").alias("rental_id"),
        col("c.customer_id").alias("customer_id"),
        col("i.film_id").alias("film_id"),
        col("s.store_id").alias("store_id"),
        col("date_id"),
        col("r.rental_date").alias("rental_date"),
        col("r.return_date").alias("return_date")
    )
    
print("===== DIM FILM =====")
dim_film.show(5, truncate=False)

print("===== DIM CUSTOMER =====")
dim_customer.show(5, truncate=False)

print("===== DIM STORE =====")
dim_store.show()

print("===== DIM DATE =====")
dim_date.show(5)

print("===== FACT RENTAL =====")
fact_rental.show(5)

# Write to DB
dim_film.write.jdbc(url=jdbc_url, table="dim_film", mode="overwrite", properties=properties)
dim_customer.write.jdbc(url=jdbc_url, table="dim_customer", mode="overwrite", properties=properties)
dim_store.write.jdbc(url=jdbc_url, table="dim_store", mode="overwrite", properties=properties)
dim_date.write.jdbc(url=jdbc_url, table="dim_date", mode="overwrite", properties=properties)
fact_rental.write.jdbc(url=jdbc_url, table="fact_rental", mode="overwrite", properties=properties)


print("Dimensional model successfully written to PostgreSQL.")

# Stop SparkSession
spark.stop()