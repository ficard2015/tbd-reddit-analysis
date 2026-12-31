#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
QUERIES_DIR="$SCRIPT_DIR/queries"
OUTPUT_DIR="/opt/project/data/analysis/scenario_a"

JDBC_URL="jdbc:hive2://localhost:10000/reddit"
HIVE_USER="hive"

mkdir -p "$OUTPUT_DIR"

# Configure JLine for non-interactive execution.
export JDK_JAVA_OPTIONS="${JDK_JAVA_OPTIONS:-} -Dorg.jline.terminal.provider=exec -Dorg.jline.terminal.type=dumb -Dorg.jline.terminal.dumb=true"

# Export each Hive query result as CSV.
for query in "$QUERIES_DIR"/*.hql; do
    filename="$(basename "$query" .hql)"
    output="$OUTPUT_DIR/$filename.csv"

    echo "Exporting $filename..."

    beeline \
        -u "$JDBC_URL" \
        -n "$HIVE_USER" \
        --outputformat=csv2 \
        --showHeader=true \
        --silent=true \
        --force=false \
        -f "$query" > "$output.tmp"

    mv "$output.tmp" "$output"

    echo "Saved: $output"
done

echo "CSV export completed."