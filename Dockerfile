ARG DEBEZIUM_VERSION=3.4.1
ARG CONFLUENT_VERSION=8.0.0
ARG CLICKHOUSE_KAFKA_CONNECT_VERSION=1.3.1
ARG CONFLUENT_JDBC_CONNECTOR_VERSION=10.8.4
ARG JDBC_SINK_VERSION=3.4.1.Final
ARG OPENLINEAGE_VERSION=3.4.1.Final
ARG CLICKHOUSE_JDBC_VERSION=0.9.7

FROM confluentinc/cp-kafka-connect:${CONFLUENT_VERSION} AS cp
ARG CLICKHOUSE_KAFKA_CONNECT_VERSION
ARG CONFLUENT_JDBC_CONNECTOR_VERSION

RUN confluent-hub install --no-prompt clickhouse/clickhouse-kafka-connect:v${CLICKHOUSE_KAFKA_CONNECT_VERSION}
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-jdbc:${CONFLUENT_JDBC_CONNECTOR_VERSION}

FROM quay.io/debezium/connect:${DEBEZIUM_VERSION}
ARG JDBC_SINK_VERSION
ARG OPENLINEAGE_VERSION
ARG CLICKHOUSE_JDBC_VERSION

USER root

# PostgreSQL JDBC driver for JDBC sink use cases already present in this repo.
RUN mkdir -p /kafka/connect/jdbc-sink && \
    cd /kafka/connect/jdbc-sink && \
    curl -fsSL -o postgresql.jar https://jdbc.postgresql.org/download/postgresql-42.7.4.jar

# Debezium JDBC sink connector jar used by existing sink configs.
RUN cd /kafka/libs && \
    curl -fsSL -o debezium-connector-jdbc-${JDBC_SINK_VERSION}.jar \
    https://repo1.maven.org/maven2/io/debezium/debezium-connector-jdbc/${JDBC_SINK_VERSION}/debezium-connector-jdbc-${JDBC_SINK_VERSION}.jar

# OpenLineage integration libs copied into Debezium plugins and shared libs.
RUN cd /tmp && \
    curl -fsSL -o debezium-openlineage-core-libs.tar.gz \
    https://repo1.maven.org/maven2/io/debezium/debezium-openlineage-core/${OPENLINEAGE_VERSION}/debezium-openlineage-core-${OPENLINEAGE_VERSION}-libs.tar.gz && \
    mkdir -p /tmp/debezium-openlineage && \
    tar -xzf debezium-openlineage-core-libs.tar.gz -C /tmp/debezium-openlineage && \
    copied=0; \
    plugin_copied=0; \
    for jar in /tmp/debezium-openlineage/*.jar /tmp/debezium-openlineage/*/*.jar /tmp/debezium-openlineage/*/*/*.jar /tmp/debezium-openlineage/*/*/*/*.jar; do \
      if [ -f "$jar" ]; then \
        cp "$jar" /kafka/libs/; \
        for plugin_dir in /kafka/connect/debezium-connector-* /kafka/connect/jdbc-sink; do \
          if [ -d "$plugin_dir" ]; then \
            cp "$jar" "$plugin_dir/"; \
            plugin_copied=$((plugin_copied + 1)); \
          fi; \
        done; \
        copied=$((copied + 1)); \
      fi; \
    done; \
    test "$copied" -gt 0 && \
    test "$plugin_copied" -gt 0 && \
    rm -rf /tmp/debezium-openlineage /tmp/debezium-openlineage-core-libs.tar.gz

# SQL Server JDBC driver used by Debezium SQL Server connector.
RUN cd /kafka/libs && \
    curl -fsSL -o mssql-jdbc.jar https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre11/mssql-jdbc-12.4.2.jre11.jar

RUN cd /kafka/connect/debezium-connector-sqlserver && \
    curl -fsSL -o mssql-jdbc.jar https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre11/mssql-jdbc-12.4.2.jre11.jar

# ClickHouse sink plugin from Confluent Hub stage.
COPY --from=cp --chown=kafka:kafka /usr/share/confluent-hub-components/clickhouse-clickhouse-kafka-connect /kafka/connect/clickhouse

# Confluent JDBC source/sink plugin that provides io.confluent.connect.jdbc.JdbcSourceConnector.
COPY --from=cp --chown=kafka:kafka /usr/share/confluent-hub-components/confluentinc-kafka-connect-jdbc /kafka/connect/confluentinc-kafka-connect-jdbc

# ClickHouse JDBC driver for the Confluent JDBC connector.
# Use the "all" artifact so the plugin gets a self-contained driver with its required dependencies.
RUN cd /kafka/connect/confluentinc-kafka-connect-jdbc && \
    curl -fsSL -o clickhouse-jdbc-${CLICKHOUSE_JDBC_VERSION}-all.jar \
    https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/${CLICKHOUSE_JDBC_VERSION}/clickhouse-jdbc-${CLICKHOUSE_JDBC_VERSION}-all.jar

USER kafka
