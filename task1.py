from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# Create a Spark session
spark = SparkSession.builder.appName("RideSharingAnalytics").getOrCreate()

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
    .option("host", "localhost")\
    .option("port", 9999)\
    .load()

# Parse JSON data into columns using the defined schema

parsed_df = ride_share_df\
    .withColumn("temp_data", from_json(col("value"), schema))\
    .select("temp_data.*")

# Print parsed data to the CSV files

# Print parsed data to the console
print_query = parsed_df.writeStream \
    .format("console") \
    .outputMode("append") \
    .option("truncate", False) \
    .start()


write_query = parsed_df.writeStream \
    .format("csv") \
    .outputMode("append") \
    .option("header", True) \
    .option("path", "outputs/tasks1") \
    .option("checkpointLocation", "checkpoints/task1") \
    .start()

spark.streams.awaitAnyTermination()
