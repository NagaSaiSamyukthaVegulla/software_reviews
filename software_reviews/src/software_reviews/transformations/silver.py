from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *

@dp.materialized_view(comment="bronze_review_clean up")
def silver_review():
    df_review = spark.read.table("workspace.dev.bronze_review")\
        .where("user_id is not null and parent_asin is not null")\
            .withColumn("review_ts",to_timestamp(col("timestamp")/1000))\
            .withColumn("title_clean",trim(col('title')))\
            .withColumn("text_clean",trim(col("text")))\
            .withColumn("blank_text",col("text_clean").isNull() | (col("text_clean") == ""))
    df_review = df_review.drop("text","title","timestamp")
    return df_review

@dp.materialized_view(comment="bronze_product_clean_up")
def silver_product():
    df_product = spark.read.table("workspace.dev.bronze_products")\
        .select(get_json_object(col("value"), "$.parent_asin").alias("parent_asin"),
        get_json_object(col("value"), "$.title").alias("title"),
        get_json_object(col("value"), "$.main_category").alias("main_category"),
        get_json_object(col("value"), "$.average_rating").alias("average_rating"),
        get_json_object(col("value"), "$.rating_number").alias("rating_number"),
        get_json_object(col("value"), "$.price").alias("price"),
        get_json_object(col("value"), "$.store").alias("store"),
        get_json_object(col("value"), "$.bought_together").alias("bought_together"),
        get_json_object(col("value"), "$.features").alias("features"),
        get_json_object(col("value"), "$.description").alias("description"),
        get_json_object(col("value"), "$.images").alias("images"),
        get_json_object(col("value"), "$.videos").alias("videos"),
        get_json_object(col("value"), "$.categories").alias("categories"),
        get_json_object(col("value"), "$.details").alias("details"),
    )
    return df_product

@dp.materialized_view(comment="category")
def silver_product_category():
    df_category = spark.read.table("workspace.dev.silver_product")\
        .select("parent_asin",explode_outer(from_json(col("categories"),ArrayType(StringType()))).alias("category"))
    return df_category

@dp.materialized_view(comment="features")
def silver_features():
    df_features = spark.read.table("workspace.dev.silver_product")\
        .select("parent_asin",explode_outer(from_json(col("features"),ArrayType(StringType()))).alias("features"))
    return df_features