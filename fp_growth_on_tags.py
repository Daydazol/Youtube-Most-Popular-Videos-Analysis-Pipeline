from pyspark.ml.fpm import FPGrowth
from pyspark.sql import SparkSession
from pyspark.sql.functions import split, col, regexp_replace

spark = SparkSession.builder.appName("YouTubeTagAssociation").getOrCreate()

df = spark.read.option("header", True).csv("transformed_data/trending_videos/*.csv")

df = df.withColumn("tags_clean", regexp_replace(col("tags"), r"\|", ","))
df = df.withColumn("tag_array", split(col("tags_clean"), ",\s*"))

df_items = df.select(col("tag_array").alias("items"))

fpGrowth = FPGrowth(itemsCol="items", minSupport=0.01, minConfidence=0.5)
model = fpGrowth.fit(df_items)

model.freqItemsets.show(20, truncate=False)

model.associationRules.show(20, truncate=False)

model.transform(df_items).show(10, truncate=False)

spark.stop()
