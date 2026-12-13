from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import *

@dp.table(comment="raw review from landing.One row per json object")
def bronze_review():
    return ( spark.readStream.format("cloudFiles")
    .option("cloudFiles.format","json")
    .option("cloudFiles.inferColumnTypes","true")
    .option("cloudFiles.schemaEvolutionMode","rescue")
    .load("/Volumes/workspace/dev/reviews_landing")
    .withColumn("source_file",col("_metadata.file_path"))
    .withColumn("ingest_time",current_timestamp())
    )

@dp.materialized_view(comment="Review missing the join keys")
def bronze_reviews_bad():
    return spark.read.table("bronze_review")\
        .where("user_id is null or parent_asin is null")

@dp.materialized_view(comment="One raw product from the snapshot file")
def bronze_products():
    return spark.read.text("/Volumes/workspace/dev/products")