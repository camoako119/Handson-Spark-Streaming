from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, avg, sum
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# Create a Spark session

spark = SparkSession.builder.appName("RideShareProcessing").getOrCreate()

# Define the schema for incoming JSON data

schema = StructType([
    StructField("trip_id", StringType(), True),
    StructField("driver_id", StringType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("fare_amount", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

# Read streaming data from socket

ride_share_df = spark.readStream.format("socket")\
    .option ("host", "localhost")\
    .option("port", 9999)\
    .load()

# Parse JSON data into columns using the defined schema

parsed_df = ride_share_df\
    .withColumn("temp_data", from_json(col("value"), schema))\
    .select("temp_data.*")

# Convert timestamp column to TimestampType and add a watermark

parsed_df = parsed_df.withColumn("event_time", col("timestamp").cast(TimestampType()))\
    .withWatermark("event_time", "10 minute")

# Compute aggregations: total fare and average distance grouped by driver_id

agg_df = parsed_df.groupBy("driver_id").agg(sum("fare_amount").alias("total_fare"),
                                               avg("distance_km").alias("average_distance_km"))

# Define a function to write each batch to a CSV file

# Save the batch DataFrame as a CSV file with the batch ID in the filename
def write_each_batch_to_csv(batch_df, batch_id):
    batch_df.write.mode("overwrite")\
        .option("header", True).csv(f"outputs/task2/{batch_id}")


# Use foreachBatch to apply the function to each micro-batch
query = agg_df.writeStream \
    .foreachBatch(write_each_batch_to_csv) \
    .outputMode("complete") \
    .option("checkpointLocation", "checkpoints/task2")\
    .start()

query.awaitTermination()
