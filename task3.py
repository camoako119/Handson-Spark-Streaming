# import the necessary libraries.
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
from pyspark.sql.functions import from_json, col, avg, sum, window

# Create a Spark session
spark = SparkSession.builder.appName("WindowAggregation").getOrCreate()

# Define the schema for incoming JSON data

schema = StructType([
        StructField("trip_id", StringType(), True),
         StructField("driver_id", StringType(), True),
        StructField("distance_km", DoubleType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("timestamp", StringType(), True)]

)

# Read streaming data from socket

ride_share_df = spark.readStream.format("socket")\
    .option("host", "localhost")\
    .option("port", 9999).load()

# Parse JSON data into columns using the defined schema

parsed_df = ride_share_df.withColumn("temp_data", from_json(col("value"), schema))\
    .select("temp_data.*")

# Convert timestamp column to TimestampType and add a watermark
parsed_df = parsed_df.withColumn("event_time", col("timestamp")\
                                 .cast(TimestampType()))

# Perform windowed aggregation: sum of fare_amount over a 5-minute window sliding by 1 minute

window_df = parsed_df.withWatermark("event_time", "1 minutes")\
    .groupBy(window(col("event_time"), "5 minutes", "1 minute")) \
    .agg(sum("fare_amount").alias("total_fare"))

# Extract window start and end times as separate columns
final_df = window_df.select(col("window.start").alias("window_start"),
                            col("window.end").alias("window_end"),
                            col("total_fare"))

# Define a function to write each batch to a CSV file with column names

    # Save the batch DataFrame as a CSV file with headers included

def write_each_batch_to_csv(batch_df, batch_id):
    batch_df.write.mode("overwrite")\
        .option("header", True).csv(f"outputs/task3/{batch_id}")
    
# Use foreachBatch to apply the function to each micro-batch

query = final_df.writeStream \
    .foreachBatch(write_each_batch_to_csv) \
    .outputMode("append") \
    .option("checkpointLocation", "checkpoints/task3")\
    .start()


query.awaitTermination()
