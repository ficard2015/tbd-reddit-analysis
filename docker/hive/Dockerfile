# Extend the official Apache Hive image with PostgreSQL JDBC support.
FROM apache/hive:4.2.1
ARG POSTGRES_JDBC_VERSION=42.7.5

# Download the PostgreSQL JDBC driver from Maven Central.
ADD --chmod=644 https://repo.maven.apache.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar /opt/hive/lib/postgresql-${POSTGRES_JDBC_VERSION}.jar
