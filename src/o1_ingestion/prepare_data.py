"""
O1 - Pregătirea datelor pentru stocare (Data preparation with Apache Spark)
==========================================================================

Reads the raw CSV files produced by download_dataset.py (one CSV per
subreddit, ~2.5M posts in total), cleans and enriches them, and writes
analysis-ready Parquet files that O2 loads into HDFS / Hive.

Input  (raw landing zone):
    data/raw/csv/<subreddit>.csv     - 2,499 files, 21 columns, multi-line text
    data/raw/manifest.json           - subreddit list with subscriber counts
Output (curated zone):
    data/processed/posts/            - Parquet, partitioned by year
    data/processed/subreddits/       - Parquet, one row per subreddit
    data/processed/rejected/         - rows that failed validation (for audit)
    data/processed/_quality_report.json

Cleaning rules:
  * All columns are read as strings, then cast explicitly; a failed cast
    becomes NULL instead of failing the job.
  * The subreddit name comes from the file name (it is not a CSV column).
  * Rows without a valid id, created_utc or score are rejected, and so are
    truncated rows (is_self missing; one such line exists in the source).
  * Duplicate post ids are removed (the row with the highest score is kept).
  * Empty strings become NULL; "True"/"False" become booleans.
  * `edited` holds either "True"/"False" or an edit timestamp: it is split
    into is_edited (boolean) and edited_utc (timestamp).
  * Redundant / low-value columns are dropped: `name` (= "t3_" + id) and
    `thumbnail` (image URL or a placeholder word).

Derived features (used by the O3 analyses):
  created_ts, year, month, day_of_week, hour_utc, title_len, title_words,
  title_is_question, selftext_len, upvote_ratio, content_type,
  subreddit_subscribers.

Run (inside the Spark container, see README.md):
    spark-submit src/o1_ingestion/prepare_data.py
"""

import json
import os
import sys
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
RAW_CSV = os.path.join(PROJECT_ROOT, "data", "raw", "csv")
MANIFEST = os.path.join(PROJECT_ROOT, "data", "raw", "manifest.json")
OUT = os.path.join(PROJECT_ROOT, "data", "processed")

RAW_COLUMNS = [
    "created_utc", "score", "domain", "id", "title", "ups", "downs",
    "num_comments", "permalink", "selftext", "link_flair_text", "over_18",
    "thumbnail", "subreddit_id", "edited", "link_flair_css_class",
    "author_flair_css_class", "is_self", "name", "url", "distinguished",
]

IMAGE_DOMAINS = ["imgur.com", "i.imgur.com", "m.imgur.com", "flickr.com", "i.minus.com", "quickmeme.com", "qkme.me"]
VIDEO_DOMAINS = ["youtube.com", "youtu.be", "m.youtube.com", "vimeo.com", "liveleak.com", "gfycat.com"]


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("TBD-O1-reddit-prepare")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )


def read_raw(spark: SparkSession):
    """Read every CSV as strings. multiLine is required because selftext contains newlines."""
    schema = T.StructType([T.StructField(c, T.StringType()) for c in RAW_COLUMNS])
    return (
        spark.read.option("header", True)
        .option("multiLine", True)
        .option("quote", '"')
        .option("escape", '"')
        .option("mode", "PERMISSIVE")
        .schema(schema)
        .csv(RAW_CSV)
        # subreddit = file name without extension
        .withColumn("source_file", F.input_file_name())
        .withColumn("subreddit", F.regexp_extract("source_file", r"([^/]+)\.csv$", 1))
    )


def nullify_empty(df, cols):
    for c in cols:
        df = df.withColumn(c, F.when(F.trim(F.col(c)) == "", None).otherwise(F.col(c)))
    return df


def to_bool(col):
    return F.when(F.col(col) == "True", True).when(F.col(col) == "False", False)


def clean(df):
    text_cols = ["domain", "title", "selftext", "link_flair_text", "link_flair_css_class",
                 "author_flair_css_class", "distinguished", "url", "permalink", "subreddit_id"]
    df = nullify_empty(df, text_cols + ["id", "created_utc"])

    df = (
        df.withColumn("created_ts", F.col("created_utc").cast("double").cast("timestamp"))
        .withColumn("score", F.col("score").cast("int"))
        .withColumn("ups", F.col("ups").cast("int"))
        .withColumn("downs", F.col("downs").cast("int"))
        .withColumn("num_comments", F.col("num_comments").cast("int"))
        .withColumn("over_18", to_bool("over_18"))
        .withColumn("is_self", to_bool("is_self"))
        # edited: "False" | "True" | "<unix timestamp>"
        .withColumn("is_edited", F.col("edited") != "False")
        .withColumn("edited_utc", F.col("edited").cast("double").cast("timestamp"))
        .withColumn("domain", F.lower(F.trim("domain")))
        .withColumn("title", F.trim("title"))
        .drop("created_utc", "edited", "name", "thumbnail", "source_file")
    )
    return df


def enrich(df, subreddits):
    words = F.size(F.split(F.col("title"), r"\s+"))
    content_type = (
        F.when(F.col("is_self"), "self")
        .when(F.col("domain").isin(IMAGE_DOMAINS) | F.lower("url").rlike(r"\.(jpg|jpeg|png|gif)(\?.*)?$"), "image")
        .when(F.col("domain").isin(VIDEO_DOMAINS), "video")
        .otherwise("link")
    )
    df = (
        df.withColumn("year", F.year("created_ts"))
        .withColumn("month", F.month("created_ts"))
        .withColumn("day_of_week", F.date_format("created_ts", "E"))   # Mon, Tue, ...
        .withColumn("hour_utc", F.hour("created_ts"))
        .withColumn("title_len", F.length("title"))
        .withColumn("title_words", F.when(F.col("title").isNull(), 0).otherwise(words))
        .withColumn("title_is_question", F.col("title").rlike(r"\?\s*$"))
        .withColumn("selftext_len", F.coalesce(F.length("selftext"), F.lit(0)))
        .withColumn("upvote_ratio",
                    F.when((F.col("ups") + F.col("downs")) > 0,
                           F.round(F.col("ups") / (F.col("ups") + F.col("downs")), 4)))
        .withColumn("content_type", content_type)
        .withColumn("subreddit_key", F.lower("subreddit"))
    )
    df = df.join(F.broadcast(subreddits.select("subreddit_key", "subscribers")), "subreddit_key", "left")
    return df.withColumnRenamed("subscribers", "subreddit_subscribers").drop("subreddit_key")


def load_subreddits(spark: SparkSession):
    """manifest.json -> (subreddit, subscribers, description, rank_by_subscribers)."""
    with open(MANIFEST, encoding="utf-8") as fh:
        manifest = json.load(fh)
    rows = []
    for rank, m in enumerate(sorted(manifest, key=lambda x: -x["subscribers"]), start=1):
        name = m["uri"].rstrip("/").split("/r/")[-1]
        # "name" looks like "/r/funny: funny" -> keep the part after the colon
        desc = m["name"].split(":", 1)[1].strip() if ":" in m["name"] else m["name"]
        rows.append((name, name.lower(), int(m["subscribers"]), desc, rank))
    schema = "subreddit string, subreddit_key string, subscribers long, description string, subscriber_rank int"
    return spark.createDataFrame(rows, schema)


def main() -> int:
    t0 = time.time()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    raw = read_raw(spark).cache()
    raw_count = raw.count()
    print(f"[read] {raw_count:,} raw rows from {RAW_CSV}")

    subreddits = load_subreddits(spark)
    cleaned = clean(raw)

    # --- validation -------------------------------------------------------------
    # id, created_ts and score are mandatory. is_self is checked too: it is
    # always "True"/"False" in a complete row, so NULL means the source line was
    # truncated (Spark pads missing trailing columns with NULL in PERMISSIVE mode).
    valid_cond = (F.col("id").isNotNull() & F.col("created_ts").isNotNull()
                  & F.col("score").isNotNull() & F.col("is_self").isNotNull())
    rejected = cleaned.filter(~valid_cond)
    valid = cleaned.filter(valid_cond)

    # --- de-duplication on post id (keep highest score) -----------------------
    w = Window.partitionBy("id").orderBy(F.col("score").desc())
    deduped = valid.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

    posts = enrich(deduped, subreddits).cache()

    # --- write curated zone ----------------------------------------------------
    posts.repartition("year").write.mode("overwrite").partitionBy("year").parquet(os.path.join(OUT, "posts"))
    subreddits.drop("subreddit_key").coalesce(1).write.mode("overwrite").parquet(os.path.join(OUT, "subreddits"))
    rejected.write.mode("overwrite").parquet(os.path.join(OUT, "rejected"))

    # --- quality report -------------------------------------------------------
    n_valid, n_rejected, n_posts = valid.count(), rejected.count(), posts.count()
    null_counts = posts.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in posts.columns]).first().asDict()
    stats = posts.agg(
        F.countDistinct("subreddit").alias("subreddits"),
        F.min("created_ts").alias("first_post"),
        F.max("created_ts").alias("last_post"),
        F.max("score").alias("max_score"),
        F.avg("score").alias("avg_score"),
    ).first().asDict()
    with_posts = posts.select(F.lower("subreddit").alias("subreddit_key")).distinct()
    no_posts = sorted(r["subreddit"] for r in subreddits.join(with_posts, "subreddit_key", "left_anti").collect())
    report = {
        "raw_rows": raw_count,
        "rejected_rows": n_rejected,
        "duplicate_ids_removed": n_valid - n_posts,
        "final_rows": n_posts,
        "subreddits": stats["subreddits"],
        "subreddits_without_posts": no_posts,
        "first_post_utc": str(stats["first_post"]),
        "last_post_utc": str(stats["last_post"]),
        "max_score": stats["max_score"],
        "avg_score": round(stats["avg_score"], 2),
        "posts_per_year": {str(r["year"]): r["count"] for r in posts.groupBy("year").count().orderBy("year").collect()},
        "content_type": {r["content_type"]: r["count"] for r in posts.groupBy("content_type").count().collect()},
        "null_counts": {k: v for k, v in null_counts.items() if v},
        "schema": [f"{f.name}: {f.dataType.simpleString()}" for f in posts.schema.fields],
        "runtime_seconds": round(time.time() - t0, 1),
    }
    with open(os.path.join(OUT, "_quality_report.json"), "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2)
    print(json.dumps(report, indent=2))

    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
