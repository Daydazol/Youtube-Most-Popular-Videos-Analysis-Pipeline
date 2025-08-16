from pyspark.sql import SparkSession

# Create SparkSession with Hive support enabled

spark = SparkSession.builder \
    .appName("TestApp") \
    .master("local[*]").enableHiveSupport() \
    .getOrCreate()
# Show all databases
databases = spark.sql("SHOW DATABASES")

# Display the result
databases.show()

# Optional: stop the session
spark.stop()
