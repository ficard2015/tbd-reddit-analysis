-- Create the Hive database for the Reddit datasets.
CREATE DATABASE IF NOT EXISTS reddit
COMMENT 'Reddit posts and subreddit metadata'
LOCATION 'hdfs://namenode:8020/warehouse/external/reddit.db'
MANAGEDLOCATION 'hdfs://namenode:8020/warehouse/managed/reddit.db';

USE reddit;

-- Create an external table for the processed Reddit posts.
CREATE EXTERNAL TABLE IF NOT EXISTS posts (
    score INT,
    domain STRING,
    id STRING,
    title STRING,
    ups INT,
    downs INT,
    num_comments INT,
    permalink STRING,
    selftext STRING,
    link_flair_text STRING,
    over_18 BOOLEAN,
    subreddit_id STRING,
    link_flair_css_class STRING,
    author_flair_css_class STRING,
    is_self BOOLEAN,
    url STRING,
    distinguished STRING,
    subreddit STRING,
    created_ts TIMESTAMP,
    is_edited BOOLEAN,
    edited_utc TIMESTAMP,
    month INT,
    day_of_week STRING,
    hour_utc INT,
    title_len INT,
    title_words INT,
    title_is_question BOOLEAN,
    selftext_len INT,
    upvote_ratio DOUBLE,
    content_type STRING,
    subreddit_subscribers BIGINT
)
PARTITIONED BY (year INT)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/reddit/posts';

-- Create an external table for subreddit metadata.
CREATE EXTERNAL TABLE IF NOT EXISTS subreddits (
    subreddit STRING,
    subscribers BIGINT,
    description STRING,
    subscriber_rank INT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/reddit/subreddits';

-- Discover and register existing year partitions in Hive Metastore.
MSCK REPAIR TABLE posts;