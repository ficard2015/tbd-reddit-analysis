#!/usr/bin/env bash

# Execute HiveQL scripts using Beeline in non-interactive mode.
#
# During testing with Apache Hive 4.2.1, executing HiveQL files
# through Beeline's -f option inside Docker caused terminal
# initialization issues related to the JLine library.
#
# With a pseudo-terminal allocated, Beeline displayed the SQL
# statements without executing them. Disabling pseudo-terminal
# allocation with Docker Compose's -T option resulted in an
# "Unable to create a terminal" exception.
#
# Enabling Java preview features and native access did not
# resolve the terminal initialization issue.
#
# The tested solution was to configure JLine to use the exec
# terminal provider and enable dumb terminal support through
# the JDK_JAVA_OPTIONS environment variable.
#
# This wrapper encapsulates the workaround to ensure consistent
# execution without modifying the HiveServer2 configuration
# or requiring users to specify Java options manually.
#
# Usage (from the project root):
# docker compose exec -T hive-server2 bash /opt/project/src/o2_storage/run_hive.sh /opt/project/src/o2_storage/create_tables.hql

set -euo pipefail

# Configure the HiveServer2 connection.
JDBC_URL="jdbc:hive2://localhost:10000/default"
HIVE_USER="hive"

# Check that a HiveQL script was provided.
if [ "$#" -ne 1 ]; then
    echo "Usage: $0 <hiveql_file>"
    exit 1
fi

HIVEQL_FILE="$1"

# Check that the HiveQL file exists and is a regular file.
if [ ! -f "$HIVEQL_FILE" ]; then
    echo "ERROR: HiveQL file not found or not a regular file: $HIVEQL_FILE" >&2
    exit 1
fi
# Check that the HiveQL file is readable.
if [ ! -r "$HIVEQL_FILE" ]; then
    echo "ERROR: HiveQL file is not readable: $HIVEQL_FILE" >&2
    exit 1
fi

# Configure JLine for non-interactive Beeline execution.
export JDK_JAVA_OPTIONS="${JDK_JAVA_OPTIONS:-} -Dorg.jline.terminal.provider=exec -Dorg.jline.terminal.type=dumb -Dorg.jline.terminal.dumb=true"

# Execute the HiveQL script using Beeline.
exec beeline -u "$JDBC_URL" -n "$HIVE_USER" --force=false -f "$HIVEQL_FILE"
