-- Create the Hive database for the Reddit datasets.
CREATE DATABASE IF NOT EXISTS reddit
COMMENT 'Reddit posts and subreddit metadata'
LOCATION 'hdfs://namenode:8020/warehouse/external/reddit.db'
MANAGEDLOCATION 'hdfs://namenode:8020/warehouse/managed/reddit.db';

USE reddit;
