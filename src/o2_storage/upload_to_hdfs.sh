#!/usr/bin/env bash

# Upload the processed Reddit datasets to HDFS.

set -euo pipefail

LOCAL_DIR="/opt/project/data/processed"
HDFS_DIR="${1:-/reddit}"

# Check that the processed datasets exist.
for dataset in posts subreddits; do
    if [ ! -d "$LOCAL_DIR/$dataset" ]; then
        echo "ERROR: Missing dataset: $LOCAL_DIR/$dataset"
        exit 1
    fi
    if [ ! -f "$LOCAL_DIR/$dataset/_SUCCESS" ]; then
        echo "ERROR: Dataset is not marked as complete: $dataset"
        exit 1
    fi
done

# Wait until HDFS leaves safe mode.
echo "Waiting for HDFS..."
hdfs dfsadmin -safemode wait

# Create the root directory for the Reddit datasets in HDFS.
hdfs dfs -mkdir -p "$HDFS_DIR"

# Check if the datasets already exist in HDFS.
for dataset in posts subreddits; do
    if hdfs dfs -test -e "$HDFS_DIR/$dataset"; then
        if hdfs dfs -test -f "$HDFS_DIR/$dataset/_SUCCESS"; then
            echo "Skipping $dataset: already exists in HDFS."
        else
            echo "ERROR: Possibly incomplete dataset in HDFS: $dataset"
            exit 1
        fi
    else
        TEMP_DIR="$HDFS_DIR/.${dataset}.uploading"

        if hdfs dfs -test -e "$TEMP_DIR"; then
            echo "ERROR: Previous incomplete upload exists: $TEMP_DIR"
            exit 1
        fi

        echo "Uploading $dataset..."
        hdfs dfs -put "$LOCAL_DIR/$dataset" "$TEMP_DIR"
        hdfs dfs -mv "$TEMP_DIR" "$HDFS_DIR/$dataset"
        echo "Upload completed: $dataset"
    fi
done

# Display the datasets stored in HDFS.
echo "HDFS directory contents:"
hdfs dfs -ls "$HDFS_DIR"

# Display the size of each dataset.
echo "Dataset sizes:"
hdfs dfs -du -s -h "$HDFS_DIR/*"

# Check HDFS health.
echo "Checking HDFS health..."
hdfs fsck "$HDFS_DIR"
