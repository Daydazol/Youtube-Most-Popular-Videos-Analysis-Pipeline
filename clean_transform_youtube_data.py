from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = SparkSession.builder \
    .appName("YouTubeCleanTransform") \
    .enableHiveSupport() \
    .master("local[*]") \
    .getOrCreate()

spark.sql("SET hive.exec.dynamic.partition = true")
spark.sql("SET hive.exec.dynamic.partition.mode = nonstrict")

df_raw = spark.read.option("header", True).csv("data/raw/*.csv")

# to trim whitespace from string columns
df_trimmed = df_raw.select([
    trim(col(c)).alias(c) if t == "string" else col(c)
    for c, t in df_raw.dtypes
])


# to cast numeric columns to long
df_casted = (
    df_trimmed
    .withColumn("views", col("views").cast("long"))
    .withColumn("likes", col("likes").cast("long"))
    .withColumn("comments", col("comments").cast("long"))
)

# to convert date columns to date type
df_dates = (
    df_casted
    .withColumn("published_date", to_date(col("published_date")))
    .withColumn("fetched_on", to_date(col("fetched_on")))
)

# to convert region names to lowercase
df_lower_case = df_dates.withColumn("region", lower(col("region")))

# to handle null values of title and channel_name
df_filled = df_lower_case.fillna({
    "title": "Unknown Title",
<<<<<<< HEAD
    "channel": "Unknown Channel"
=======
    "channel_name": "Unknown Channel"
>>>>>>> 36129cc55edc461773dc52beb7ed44bda1eb913e
})

# dropping rows with null values
df_nonull = df_filled.dropna(subset=["views", "region", "video_id", "published_date"])

# to filter invalid metrics
df_valid = df_nonull.filter(
    (col("views") >= 0) & (col("likes") >= 0) & (col("comments") >= 0)
)

# remobing duplicates
df_nodups = df_valid.dropDuplicates(["video_id", "region", "fetched_on"])

# calculating days since publish and days trending
df_dates_metrics = (
    df_nodups
    .withColumn("days_since_publish", datediff(current_date(), col("published_date")))
    .withColumn("days_trending", datediff(col("fetched_on"), col("published_date")))
)

# calculating engagement metrics
df_engagement = (
    df_dates_metrics
    .withColumn("engagement_rate", expr("CASE WHEN views > 0 THEN (likes + comments) / views ELSE 0 END"))
    .withColumn("like_rate", expr("CASE WHEN views > 0 THEN likes / views ELSE 0 END"))
    .withColumn("comment_rate", expr("CASE WHEN views > 0 THEN comments / views ELSE 0 END"))
    .withColumn("views_per_day", expr("CASE WHEN days_trending > 0 THEN views / days_trending ELSE views END"))
)

# calculating title metrics
df_title_metrics = (
    df_engagement
    .withColumn("title_length", length(col("title")))
    .withColumn("title_word_count", size(split(col("title"), "\\s+")))
)

# final df.
df_final = (
    df_title_metrics
    .withColumn("publish_year", year(col("published_date")))
    .withColumn("publish_month_name", date_format(col("published_date"), "MMMM"))
    .withColumn("publish_day", dayofmonth(col("published_date")))
    .withColumn("publish_day_of_week", dayofweek(col("published_date")))  # 1=Sunday
    .withColumn("publish_month", month(col("published_date")))
    .withColumn("is_weekend_publish", when(dayofweek(col("published_date")).isin(1, 7), lit(True)).otherwise(lit(False)))
)

<<<<<<< HEAD
# ======= Saving to Single CSV ======= for tableau
output_path = "transformed_data/trending_videos.csv" 
df_final.coalesce(1).write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv(output_path)

print(f"CSV saved at: {output_path}")
=======

>>>>>>> 36129cc55edc461773dc52beb7ed44bda1eb913e


# ======= Saving to Hive =======
spark.sql("CREATE DATABASE IF NOT EXISTS youtube_data1")
df_final.write.mode("overwrite") \
    .partitionBy("region") \
    .format("hive") \
    .saveAsTable("youtube_data1.trending_videos")

print("Data written to Hive table: youtube_data1.trending_videos")
spark.sql("SELECT * FROM youtube_data1.trending_videos LIMIT 10").show()


<<<<<<< HEAD
=======
# ======= Saving to Single CSV ======= for tableau
output_path = "transformed_data/trending_videos.csv" 
df_final.coalesce(1).write \
    .mode("overwrite") \
    .option("header", "true") \
    .csv(output_path)

print(f"CSV saved at: {output_path}")

>>>>>>> 36129cc55edc461773dc52beb7ed44bda1eb913e
spark.stop()
