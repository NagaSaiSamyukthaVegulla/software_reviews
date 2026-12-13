from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark import pipelines as dp
from pyspark.sql.window import Window

@dp.materialized_view(comment="one review with its product")
def gold_review():
    review = spark.read.table("workspace.dev.silver_review")
    product = spark.read.table("workspace.dev.silver_product")\
        .select("parent_asin","title","main_category","average_rating","rating_number","price","store")
    return review.join(product,"parent_asin","left")

@dp.materialized_view(comment="one product with review_count and avg_review_rating")
def gold_product_summary():
    product = spark.read.table("workspace.dev.silver_product")\
        .select("parent_asin","title","main_category","store","price","average_rating","rating_number")
    review_stats = spark.read.table("workspace.dev.silver_review")\
        .groupby("parent_asin")\
            .agg(count("*").alias("review_count"),avg("rating").alias("avg_review_rating"))
    return product.join(review_stats,"parent_asin","left")