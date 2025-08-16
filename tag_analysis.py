from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split, col, lower, regexp_replace, count, avg, size

spark = SparkSession.builder \
    .appName("YouTubeTagAnalysis") \
    .getOrCreate()


df = spark.read.option("header", True).csv("transformed_data/trending_videos/*.csv")

df = df.withColumn("tags", regexp_replace(col("tags"), r"\|", ", "))
df = df.withColumn("tags", col("tags"))  


df = df.withColumn("tag_array", split(col("tags"), ",\s*"))

df_exploded = df.select(col("video_id"), col("region"), col("category"), col("views"),
                         col("likes"), col("comments"), explode(col("tag_array")).alias("tag"))



# ================ CSV 1: Top tags overall =================
top_tags = df_exploded.groupBy("tag").agg(count("*").alias("count")) \
    .orderBy(col("count").desc())

top_tags.coalesce(1).write.mode("overwrite").option("header", True) \
    .csv("transformed_data/trending_videos/pre_aggregated_tags_data/top_tags_overall")

# ========================= csv 2: Top tags per region ===================
top_tags_region = df_exploded.groupBy("region", "tag").agg(count("*").alias("count")) \
    .orderBy("region", col("count").desc())

top_tags_region.coalesce(1).write.mode("overwrite").option("header", True) \
    .csv("transformed_data/trending_videos/pre_aggregated_tags_data/top_tags_region")

# =================== csv 3: Tag engagement metrics ====================
tag_engagement = df_exploded.groupBy("tag").agg(
    avg("views").alias("avg_views"),
    avg((col("likes") + col("comments")) / col("views")).alias("avg_engagement_rate"),
    avg("likes").alias("avg_likes"),
    avg("comments").alias("avg_comments")
).orderBy(col("avg_views").desc())

tag_engagement.coalesce(1).write.mode("overwrite").option("header", True) \
    .csv("transformed_data/trending_videos/pre_aggregated_tags_data/tag_engagement")

print("all csvs saved ")

spark.stop()
