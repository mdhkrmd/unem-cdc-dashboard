import { useState } from "react";
import { Header } from "@/components/cdc/Header";
import { Accordion, AccordionContent, AccordionItem, AccordionTrigger } from "@/components/ui/accordion";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { toast } from "@/hooks/use-toast";
import { BookOpenText, Check, Copy, Database, ShieldCheck, Workflow } from "lucide-react";

type CDCGuidanceItem = {
  id: string;
  title: string;
  description: string;
  bullets: string[];
  comparisonTable?: {
    leftTitle: string;
    rightTitle: string;
    rows: { left: string; right: string }[];
    note?: string[];
  };
  codeTitle?: string;
  code?: string;
  codeBlocks?: { title: string; language: string; content: string }[];
  references?: string[];
};

type CommandBlock = {
  title: string;
  sql: string;
  status: "required" | "optional";
};

type DocSection = {
  id: string;
  title: string;
  summary: string;
  steps: string[];
  blocks: CommandBlock[];
  notes: string[];
};

const sections: DocSection[] = [
  {
    id: "postgresql",
    title: "PostgreSQL",
    summary: "Gunakan role khusus Debezium untuk memastikan akses CDC terkontrol, aman, dan mudah diaudit.",
    steps: [
      "Buat role Debezium dan berikan akses minimum untuk koneksi, schema, dan membaca tabel.",
      "Sesuaikan parameter WAL untuk kebutuhan CDC dan pastikan wal_level bernilai logical.",
      "Setelah mengubah parameter yang butuh restart, restart service PostgreSQL agar konfigurasi aktif.",
      "Jika publication dibuat otomatis oleh Debezium, tambahkan hak CREATE di level database.",
    ],
    blocks: [
      {
        title: "Runtime minimum",
        status: "required",
        sql: `CREATE ROLE debezium WITH LOGIN PASSWORD '***' REPLICATION;
GRANT CONNECT ON DATABASE <nama_db> TO debezium;
GRANT USAGE ON SCHEMA public TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO debezium;

GRANT ALL PRIVILEGES ON DATABASE <nama_db> TO debezium;`,
      },
      {
        title: "Ubah WAL Size",
        status: "required",
        sql: `ALTER SYSTEM SET max_wal_senders = 35;
ALTER SYSTEM SET wal_level = 'logical';
ALTER SYSTEM SET log_statement = 'all';
ALTER SYSTEM SET log_min_duration_statement = 0;
ALTER SYSTEM SET max_wal_size = '5GB';
ALTER SYSTEM SET wal_keep_size = '2GB';

SHOW wal_level;
-- harus menghasilkan: logical
-- restart PostgreSQL diperlukan setelah perubahan parameter tertentu`,
      },
      {
        title: "Grant privileges",
        status: "required",
        sql: `GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO debezium;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO debezium;
GRANT USAGE ON SCHEMA public TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO debezium;`,
      },
      {
        title: "Create publication",
        status: "required",
        sql: `CREATE PUBLICATION <nama_publikasi> FOR TABLE <schema.table>;`,
      },
      {
        title: "Jika Debezium membuat publication",
        status: "optional",
        sql: `GRANT CREATE ON DATABASE appdb TO debezium;`,
      },
    ],
    notes: [
      "Butuh REPLICATION untuk replication slot dan stream WAL.",
      "Jika publication dibuat manual oleh admin, hak CREATE bisa dihindari.",
    ],
  },
  {
    id: "mysql",
    title: "MySQL",
    summary: "Pastikan user Debezium memiliki akses snapshot awal serta kemampuan membaca binlog secara berkelanjutan.",
    steps: [
      "Buat user Debezium khusus, lalu beri privilege runtime minimum global.",
      "Berikan akses tabel sumber yang akan dipantau CDC.",
      "Setelah grant selesai, lakukan FLUSH PRIVILEGES agar perubahan aktif.",
    ],
    blocks: [
      {
        title: "Runtime minimum umum",
        status: "required",
        sql: `CREATE USER 'debezium'@'%' IDENTIFIED BY '***';
GRANT SELECT, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
GRANT ALL PRIVILEGES ON test_cdc_source.orders TO 'debezium'@'%';

GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
GRANT REPLICATION CLIENT ON *.* TO 'debezium'@'%';

FLUSH PRIVILEGES;`,
      },
    ],
    notes: ["Debezium membaca binlog dan melakukan SELECT saat initial snapshot."],
  },
  {
    id: "mariadb",
    title: "MariaDB",
    summary: "Skema hak akses sejalan dengan MySQL: membaca snapshot awal dan log replikasi untuk perubahan data.",
    steps: [
      "Buat user Debezium dan berikan privilege minimum global.",
      "Berikan akses pada tabel yang menjadi sumber CDC.",
      "Aktifkan perubahan grant melalui FLUSH PRIVILEGES.",
    ],
    blocks: [
      {
        title: "Runtime minimum umum",
        status: "required",
        sql: `CREATE USER 'debezium'@'%' IDENTIFIED BY '***';
GRANT SELECT, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
GRANT ALL PRIVILEGES ON test_cdc_source.orders TO 'debezium'@'%';

GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
GRANT REPLICATION CLIENT ON *.* TO 'debezium'@'%';

FLUSH PRIVILEGES;`,
      },
    ],
    notes: ["Sama prinsipnya dengan MySQL: binlog + snapshot read."],
  },
  {
    id: "sql-server",
    title: "SQL Server",
    summary: "CDC SQL Server memerlukan aktivasi awal oleh sysadmin, kemudian akun Debezium diberi hak baca yang relevan.",
    steps: [
      "Lakukan enable CDC pada database dan tabel satu kali dari akun berprivilege tinggi.",
      "Siapkan login/user Debezium dan grant hak server-level + database-level.",
      "Verifikasi status CDC, tracking table, dan SQL Server Agent sebelum konektor dijalankan.",
    ],
    blocks: [
      {
        title: "Setup/admin (sekali, oleh sysadmin)",
        status: "required",
        sql: `EXEC sys.sp_cdc_enable_db;
EXEC sys.sp_cdc_enable_table 
  @source_schema = 'dbo',
  @source_name   = 'orders',
  @role_name     = 'dbz_reader';`,
      },
      {
        title: "Runtime akun Debezium",
        status: "required",
        sql: `GRANT VIEW SERVER STATE TO [debezium_login];

CREATE USER [debezium_user] FOR LOGIN [debezium_login];
GRANT VIEW DATABASE STATE TO [debezium_user];
GRANT SELECT ON SCHEMA::dbo TO [debezium_user];
GRANT SELECT ON SCHEMA::cdc TO [debezium_user];
EXEC sp_addrolemember N'dbz_reader', N'debezium_user';`,
      },
      {
        title: "Cek CDC enabled dan status tabel",
        status: "required",
        sql: `SELECT name, is_cdc_enabled FROM sys.databases 
WHERE name = 'TestDatabase'

SELECT name, is_cdc_enabled FROM sys.databases 
WHERE name = 'sink_mssql'

select name,type,type_desc,is_tracked_by_cdc from sys.tables 
WHERE name = 'orders_sink'`,
      },
      {
        title: "Enable SQL Agent dan validasi akhir",
        status: "optional",
        sql: `EXEC xp_servicecontrol 'QUERYSTATE', 'SQLServerAgent';

SELECT servicename, status_desc FROM sys.dm_server_services 
WHERE servicename = 'SQL Server Agent (MSSQLSERVER)';

SELECT name, is_cdc_enabled
FROM sys.databases
WHERE name = 'TestDatabase';

SELECT s.name AS schema_name, t.name AS table_name, t.is_tracked_by_cdc
FROM sys.tables t
JOIN sys.schemas s ON s.schema_id = t.schema_id
WHERE s.name = 'dbo' AND t.name = 'orders_sink';

EXEC sys.sp_cdc_help_change_data_capture;`,
      },
    ],
    notes: [
      "Enable CDC wajib dilakukan dulu oleh akun dengan hak akses tinggi.",
      "Runtime Debezium cukup baca CDC artifacts dan tabel sumber.",
    ],
  },
  {
    id: "oracle",
    title: "Oracle (umum: LogMiner)",
    summary: "Oracle memerlukan konfigurasi lebih rinci karena sensitif terhadap arsitektur CDB/PDB dan mekanisme LogMiner.",
    steps: [
      "Buat user connector, berikan session/object privilege dasar, dan atur quota.",
      "Jalankan grant CDC sebagai SYSTEM/SYS pada container yang sesuai.",
      "Aktifkan supplemental logging agar perubahan row dapat ditangkap secara lengkap.",
      "Jika memakai common user (root), pastikan grant CONTAINER=ALL dan lanjutkan grant pada PDB.",
    ],
    blocks: [
      {
        title: "Runtime minimum praktis (LogMiner)",
        status: "required",
        sql: `CREATE USER ORACLECDC IDENTIFIED BY "YourPassword123";
GRANT CREATE SESSION, CREATE TABLE, CREATE TRIGGER TO ORACLECDC;
ALTER USER ORACLECDC QUOTA UNLIMITED ON USERS;`,
      },
      {
        title: "Grant akses CDC (jalankan sebagai SYSTEM/SYS)",
        status: "required",
        sql: `ALTER SESSION SET CONTAINER = XEPDB1;

GRANT CREATE SESSION TO ORACLECDC;
GRANT CREATE TABLE TO ORACLECDC;
GRANT CREATE TRIGGER TO ORACLECDC;
GRANT UNLIMITED TABLESPACE TO ORACLECDC;

GRANT SELECT_CATALOG_ROLE TO ORACLECDC;
GRANT EXECUTE_CATALOG_ROLE TO ORACLECDC;
GRANT LOGMINING TO ORACLECDC;
GRANT SELECT ANY TRANSACTION TO ORACLECDC;
GRANT FLASHBACK ANY TABLE TO ORACLECDC;
GRANT SELECT ANY TABLE TO ORACLECDC;`,
      },
      {
        title: "Supplemental logging (wajib CDC)",
        status: "required",
        sql: `ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;
ALTER TABLE ORACLECDC.ORDERS ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;`,
      },
      {
        title: "Root (common user) + grant di PDB",
        status: "optional",
        sql: `SHOW CON_NAME;
CREATE USER C##DBZ IDENTIFIED BY "StrongPass123";
GRANT CREATE SESSION, SET CONTAINER, LOGMINING TO C##DBZ CONTAINER=ALL;
GRANT SELECT_CATALOG_ROLE TO C##DBZ CONTAINER=ALL;
GRANT EXECUTE_CATALOG_ROLE TO C##DBZ CONTAINER=ALL;
GRANT SELECT ANY TRANSACTION TO C##DBZ CONTAINER=ALL;
GRANT FLASHBACK ANY TABLE TO C##DBZ CONTAINER=ALL;
GRANT SELECT ANY TABLE TO C##DBZ CONTAINER=ALL;

ALTER SESSION SET CONTAINER = XEPDB1;
GRANT CREATE SESSION TO C##DBZ;
GRANT SELECT ON ORACLECDC.ORDERS TO C##DBZ;`,
      },
    ],
    notes: [
      "Oracle lebih rumit dan sensitif terhadap versi serta arsitektur (CDB/PDB, LogMiner).",
      "Untuk beberapa kasus, lebih baik menjalankan query akses dari console: sqlplus / as sysdba.",
    ],
  },
  {
    id: "clickhouse",
    title: "ClickHouse (OLAP target/sink)",
    summary: "Dalam arsitektur Debezium, ClickHouse umumnya digunakan sebagai sink untuk kebutuhan analitik.",
    steps: [
      "Jika ClickHouse sebagai target ingest, beri hak INSERT dan hak DDL bila auto-create/evolve aktif.",
      "Jika untuk analitik read-only, cukup beri hak SELECT.",
      "Alternatif lain: gunakan user CDC khusus dan cek hasil grant setelah konfigurasi.",
    ],
    blocks: [
      {
        title: "ClickHouse sebagai target ingest",
        status: "required",
        sql: `CREATE USER debezium_sink IDENTIFIED WITH sha256_password BY '***';
GRANT INSERT ON analytics.* TO debezium_sink;
GRANT CREATE TABLE, ALTER TABLE, DROP TABLE ON analytics.* TO debezium_sink;
GRANT SELECT ON analytics.* TO debezium_sink;

GRANT SELECT ON analytics.* TO analyst_ro;`,
      },
      {
        title: "Alternatif user CDC",
        status: "optional",
        sql: `CREATE USER IF NOT EXISTS cdc_user IDENTIFIED WITH plaintext_password BY 'strong_password';
GRANT SELECT, INSERT, UPDATE, DELETE ON clickhouse_cdc.orders TO cdc_user;
GRANT SELECT, INSERT, UPDATE, DELETE ON clickhouse_cdc.orders_cdc TO cdc_user;
GRANT SHOW TABLES, CREATE TABLE ON clickhouse_cdc.* TO cdc_user;
SHOW GRANTS FOR cdc_user;`,
      },
    ],
    notes: ["Debezium bukan source connector ClickHouse; biasanya ClickHouse dipakai sebagai sink via Kafka Connect sink connector."],
  },
  {
    id: "citus",
    title: "Citus",
    summary: "Untuk mengaktifkan fitur CDC pada Citus, terapkan konfigurasi PostgreSQL di semua node Citus: coordinator dan seluruh worker.",
    steps: [
      "Terapkan konfigurasi CDC pada semua node Citus, bukan hanya satu node: coordinator dan seluruh worker.",
      "Konfigurasi bisa dilakukan lewat ALTER SYSTEM atau dengan mengubah postgresql.conf secara langsung.",
      "Setelah parameter diubah, PostgreSQL harus direstart agar konfigurasi aktif. Reload saja tidak cukup untuk perubahan ini.",
    ],
    blocks: [
      {
        title: "Aktifkan CDC pada Citus (ALTER SYSTEM, jalankan di semua node)",
        status: "required",
        sql: `ALTER SYSTEM SET wal_level = 'logical';
ALTER SYSTEM SET citus.enable_change_data_capture = 'on';`,
      },
      {
        title: "Aktifkan CDC pada Citus (postgresql.conf, di semua node)",
        status: "required",
        sql: `wal_level = 'logical'
citus.enable_change_data_capture = 'on'`,
      },
    ],
    notes: [
      "Konfigurasi ini harus diterapkan konsisten di semua node Citus, termasuk coordinator dan seluruh worker.",
      "Jika ingin lebih cepat, perubahan bisa langsung dilakukan di postgresql.conf daripada menjalankan ALTER SYSTEM satu per satu.",
      "Perubahan wal_level dan citus.enable_change_data_capture baru berlaku setelah PostgreSQL restart, sehingga restart bersifat wajib.",
    ],
  },
];

const preExecutionChecklist = [
  "Konfirmasi database mana yang digunakan (source/sink) dan versi engine database-nya.",
  "Siapkan akun admin/sysadmin bila ada langkah setup yang membutuhkan privilege tinggi.",
  "Ganti placeholder seperti <nama_db>, nama schema, nama tabel, dan password sesuai environment client.",
  "Pastikan perubahan dilakukan di environment yang benar (dev / staging / production).",
  "Simpan hasil query grant dan screenshot/verifikasi sebagai bukti implementasi.",
];

const safetyTips = [
  "Utamakan akun khusus Debezium/CDC, jangan memakai akun aplikasi utama.",
  "Gunakan password kuat dan rotasi credential sesuai kebijakan keamanan client.",
  "Berikan privilege minimum terlebih dahulu, lalu tambahkan hanya jika konektor memang memerlukan.",
  "Lakukan uji koneksi dan snapshot pada data non-kritis sebelum aktivasi penuh di production.",
];

const cdcOperationalGuidance: CDCGuidanceItem[] = [
  {
    id: "oracle-pk-case",
    title: "1) Case sensitif ID pada Oracle -> Sink",
    description:
      "Oracle sering menuliskan nama kolom ke uppercase. Akibatnya, field primary key di sink harus mengikuti nama aktual kolom hasil CDC.",
    bullets: [
      "Jika kolom di source Oracle terbaca sebagai ID (uppercase), maka sink juga harus memakai ID.",
      "Hindari asumsi id lowercase saat mapping primary key, karena bisa membuat upsert gagal mengenali key.",
      "Contoh valid sudah ada pada konfigurasi sink MariaDB.",
    ],
    codeTitle: "Contoh konfigurasi sink",
    code: `"primary.key.fields": "ID"`,
    references: ["config-debezium/sink-mariadb.json"],
  },
  {
    id: "clickhouse-materialized-op",
    title: "2) Materialized action pada ClickHouse",
    description:
      "Kolom operasi Debezium berisi kode singkat c/u/d/r. Agar lebih mudah dibaca user bisnis, buat kolom materialized berisi aksi lengkap.",
    bullets: [
      "Nilai op dari log Debezium adalah c, u, d, r (bukan create, update, delete, read).",
      "Buat kolom turunan seperti action dari action_code agar query analitik lebih jelas.",
      "Pendekatan ini menjaga data mentah tetap ringkas, namun output dashboard tetap human-readable.",
    ],
    codeTitle: "Contoh kolom materialized",
    code: `action String MATERIALIZED multiIf(
    action_code = 'c', 'create',
    action_code = 'u', 'update',
    action_code = 'd', 'delete',
    action_code = 'r', 'read',
    ifNull(action_code, '')
)`,
  },
  {
    id: "schema-evolution-snapshot",
    title: "3) Schema Evolution dan Snapshot Mode",
    description:
      "Dua pengaturan ini menentukan seberapa fleksibel sink menangani perubahan struktur data, dan bagaimana data awal pertama kali diambil.",
    bullets: [
      "schema.evolution = basic: sink boleh menambah/menyesuaikan kolom tertentu saat schema source berubah.",
      "schema.evolution = none: sink tidak mengubah schema; perubahan kolom di source harus ditangani manual.",
      "snapshot.mode = initial: ambil data awal + lanjut stream perubahan CDC.",
      "snapshot.mode = initial_only: ambil data awal saja, lalu berhenti tanpa stream perubahan lanjutan.",
      "snapshot.mode = never: tidak snapshot; hanya baca perubahan baru setelah connector aktif.",
    ],
  },
  {
    id: "sqlserver-restart-agent",
    title: "4) Restart Agent SQL Server saat CDC bermasalah",
    description:
      "Beberapa kasus CDC SQL Server belum berjalan walau konfigurasi benar. Restart job CDC/agent sering menjadi langkah pemulihan yang diperlukan.",
    bullets: [
      "Cek dulu status SQLServerAgent dan CDC jobs.",
      "Jika perlu, disable lalu enable kembali table CDC sesuai schema dan table yang dipakai.",
      "Terakhir, stop lalu start job capture agar pipeline CDC kembali aktif.",
    ],
    codeTitle: "Langkah SQL yang direkomendasikan",
    code: `-- Restart Agent

-- status agent service
EXEC xp_servicecontrol 'QUERYSTATE', 'SQLServerAgent';

-- status jobs CDC
EXEC sys.sp_cdc_help_jobs;

EXEC sys.sp_cdc_disable_table
  @source_schema = N'<source_schema_name>',
  @source_name   = N'<source_name>',
  @capture_instance = N'<source_schema_name>_<source_name>';

EXEC sys.sp_cdc_enable_table
  @source_schema = N'<source_schema_name>',
  @source_name   = N'<source_name>',
  @role_name     = NULL,
  @supports_net_changes = 1;

EXEC sys.sp_cdc_stop_job  @job_type = 'capture';
EXEC sys.sp_cdc_start_job @job_type = 'capture';`,
  },
  {
    id: "kafka-to-kafka",
    title: "5) Sink ke Kafka lain membutuhkan Kafka Connect",
    description:
      "Untuk meneruskan topic ke cluster Kafka lain (another Kafka), gunakan Kafka Connect (MirrorSourceConnector), bukan hanya broker Kafka saja.",
    bullets: [
      "Environment utama Connect dapat mengacu ke image build dan compose pada engine lineage.",
      "Environment sink Kafka dapat langsung memakai compose khusus sink-kafka.",
      "Pastikan source bootstrap servers dan target bootstrap servers terisi benar saat membuat connector.",
    ],
    references: [
      "cdc-engine-lineage/Dockerfile",
      "cdc-engine-lineage/docker-compose.yml",
      "cdc-sink-kafka/docker-compose.yml",
    ],
    codeBlocks: [
      {
        title: "cdc-engine-lineage/Dockerfile",
        language: "dockerfile",
        content: `# ARG DEBEZIUM_VERSION=3.2.1

# FROM quay.io/debezium/connect:\${DEBEZIUM_VERSION}

# # Install PostgreSQL JDBC Driver
# USER root
# RUN cd /kafka/connect && \
#     mkdir -p jdbc-sink && \
#     cd jdbc-sink && \
#     curl -o postgresql.jar https://jdbc.postgresql.org/download/postgresql-42.7.4.jar

# # Install Debezium JDBC Sink Connector (compatible version)
# RUN cd /kafka/libs && \
#     curl -L -o debezium-connector-jdbc-3.2.1.Final.jar \
#     https://repo1.maven.org/maven2/io/debezium/debezium-connector-jdbc/3.2.1.Final/debezium-connector-jdbc-3.2.1.Final.jar

# # Install SQL Server JDBC Driver dan Connector
# RUN cd /kafka/libs && \
#     curl -o mssql-jdbc.jar https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre11/mssql-jdbc-12.4.2.jre11.jar

# # Install SQL Server JDBC Driver dan Connector
# RUN cd /kafka/connect/debezium-connector-sqlserver && \
#     curl -o mssql-jdbc.jar https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre11/mssql-jdbc-12.4.2.jre11.jar

# USER kafka

# ===========

ARG DEBEZIUM_VERSION=3.4.1
ARG CONFLUENT_VERSION=8.0.0
ARG CLICKHOUSE_KAFKA_CONNECT_VERSION=1.3.1
ARG JDBC_SINK_VERSION=3.4.1.Final
ARG OPENLINEAGE_VERSION=3.4.1.Final
FROM confluentinc/cp-kafka-connect:\${CONFLUENT_VERSION} AS cp
ARG CONFLUENT_VERSION
ARG CLICKHOUSE_KAFKA_CONNECT_VERSION
RUN confluent-hub install --no-prompt clickhouse/clickhouse-kafka-connect:v\${CLICKHOUSE_KAFKA_CONNECT_VERSION}
FROM quay.io/debezium/connect:\${DEBEZIUM_VERSION}
ARG JDBC_SINK_VERSION
ARG OPENLINEAGE_VERSION
# Install PostgreSQL JDBC Driver
USER root
RUN cd /kafka/connect && \
    mkdir -p jdbc-sink && \
    cd jdbc-sink && \
    curl -o postgresql.jar https://jdbc.postgresql.org/download/postgresql-42.7.4.jar
# Install Debezium JDBC Sink Connector (compatible version)
RUN cd /kafka/libs && \
    curl -L -o debezium-connector-jdbc-\${JDBC_SINK_VERSION}.jar \
    https://repo1.maven.org/maven2/io/debezium/debezium-connector-jdbc/\${JDBC_SINK_VERSION}/debezium-connector-jdbc-\${JDBC_SINK_VERSION}.jar
# Install Debezium OpenLineage integration libraries
RUN cd /tmp && \
    curl -L -o debezium-openlineage-core-libs.tar.gz \
    https://repo1.maven.org/maven2/io/debezium/debezium-openlineage-core/\${OPENLINEAGE_VERSION}/debezium-openlineage-core-\${OPENLINEAGE_VERSION}-libs.tar.gz && \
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
# Install SQL Server JDBC Driver dan Connector
RUN cd /kafka/libs && \
    curl -o mssql-jdbc.jar https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre11/mssql-jdbc-12.4.2.jre11.jar
# Install SQL Server JDBC Driver dan Connector
RUN cd /kafka/connect/debezium-connector-sqlserver && \
    curl -o mssql-jdbc.jar https://repo1.maven.org/maven2/com/microsoft/sqlserver/mssql-jdbc/12.4.2.jre11/mssql-jdbc-12.4.2.jre11.jar
# Tambahan ClickHouse connector dari stage Confluent Hub
COPY --from=cp --chown=kafka:kafka /usr/share/confluent-hub-components/clickhouse-clickhouse-kafka-connect /kafka/connect/clickhouse
USER kafka`,
      },
      {
        title: "cdc-engine-lineage/docker-compose.yml",
        language: "yaml",
        content: `services:
  kafka:
    image: apache/kafka:3.7.1
    ports:
      - 19092:19092
    environment:
      - KAFKA_NODE_ID=1
      - KAFKA_PROCESS_ROLES=broker,controller

        # LISTEN
      - KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9093,PLAINTEXT_HOST://0.0.0.0:19092,CONTROLLER://0.0.0.0:19093

        # ADVERTISE (INI YANG PENTING)
      - KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9093,PLAINTEXT_HOST://kafka:19092

      - KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER
      - KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      - KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:19093

      - KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1
      - KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1
      - KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1
      - KAFKA_COMPRESSION_TYPE=zstd
      - KAFKA_AUTO_CREATE_TOPICS_ENABLE=true
      - KAFKA_NUM_PARTITIONS=10
      - CLUSTER_ID=test
    networks:
      - knet

  kconnect:
    build:
      context: .
      dockerfile: Dockerfile
    ports:
      - 8083:8083
    environment:
      REST_ADVERTISED_HOST_NAME: connect
      BOOTSTRAP_SERVERS: kafka:19092
      REST_PORT: 8083
      GROUP_ID: connect-cluster
      CONFIG_STORAGE_TOPIC: connect-offsets
      CONFIG_STORAGE_REPLICATION_FACTOR: -1
      OFFSET_STORAGE_TOPIC: connect-configs
      OFFSET_STORAGE_REPLICATION_FACTOR: -1
      STATUS_STORAGE_TOPIC: connect-status
      STATUS_STORAGE_REPLICATION_FACTOR: -1
      KEY_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      VALUE_CONVERTER: org.apache.kafka.connect.json.JsonConverter
    volumes:
      - ./openlineage.yml:/kafka/openlineage.yml:ro
    networks:
      - knet

  marquez-db:
    image: postgres:14
    container_name: marquez-db
    ports:
      - "15432:5432"
    environment:
      POSTGRES_DB: marquez
      POSTGRES_USER: marquez
      POSTGRES_PASSWORD: marquez
    volumes:
      - marquez_db_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U marquez -d marquez"]
      interval: 5s
      timeout: 5s
      retries: 20
    networks:
      - knet

  marquez-api:
    image: marquezproject/marquez:0.51.1
    container_name: marquez-api
    environment:
      MARQUEZ_PORT: 5000
      MARQUEZ_ADMIN_PORT: 5001
      POSTGRES_HOST: marquez-db
      POSTGRES_PORT: 5432
      SEARCH_ENABLED: "false"
    ports:
      - "5000:5000"
      - "5001:5001"
    volumes:
      - marquez_data:/opt/marquez
    depends_on:
      marquez-db:
        condition: service_healthy
    networks:
      - knet

  marquez-web:
    image: marquezproject/marquez-web:0.51.1
    container_name: marquez-web
    environment:
      MARQUEZ_HOST: marquez-api
      MARQUEZ_PORT: 5000
      WEB_PORT: 3000
      REACT_APP_ADVANCED_SEARCH: "false"
    ports:
      - "3000:3000"
    depends_on:
      - marquez-api
    networks:
      - knet

  schema-registry:
    image: confluentinc/cp-schema-registry:8.0.0
    hostname: schema-registry
    ports:
      - "8081:8081"
    depends_on:
      - kafka
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: "kafka:19092"
    networks:
      - knet
  
  kafka-ui:
    image: provectuslabs/kafka-ui:latest
    container_name: kafka-ui
    depends_on:
      - kafka
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: "test"
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: "kafka:19092"
      KAFKA_CLUSTERS_0_SCHEMAREGISTRY: "http://schema-registry:8081"
    networks:
      - knet

networks:
  knet:
    driver: bridge

volumes:
  mssql_data:
  postgres_data:
  marquez_data:
  marquez_db_data:`,
      },
      {
        title: "cdc-sink-kafka/docker-compose.yml",
        language: "yaml",
        content: `services:
  kafka-sink:
    image: apache/kafka:3.7.1
    ports:
      - 29092:29092
    environment:
      - KAFKA_NODE_ID=1
      - KAFKA_PROCESS_ROLES=broker,controller
      - KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:29093,PLAINTEXT_HOST://0.0.0.0:29092,CONTROLLER://0.0.0.0:29094
      - KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka-sink:29093,PLAINTEXT_HOST://localhost:29092
      - KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER
      - KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      - KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka-sink:29094
      - KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1
      - KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1
      - KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1
      - KAFKA_AUTO_CREATE_TOPICS_ENABLE=true
      - KAFKA_NUM_PARTITIONS=10
      - CLUSTER_ID=sink-cluster-01
    networks:
      - sinknet

  kconnect-mirror:
    image: quay.io/debezium/connect:3.4.1
    depends_on:
      - kafka-sink
    ports:
      - 18083:8083
    environment:
      BOOTSTRAP_SERVERS: kafka-sink:29093
      REST_ADVERTISED_HOST_NAME: kconnect-mirror
      REST_PORT: 8083
      GROUP_ID: connect-cluster-sink
      CONFIG_STORAGE_TOPIC: connect-sink-configs
      CONFIG_STORAGE_REPLICATION_FACTOR: 1
      OFFSET_STORAGE_TOPIC: connect-sink-offsets
      OFFSET_STORAGE_REPLICATION_FACTOR: 1
      STATUS_STORAGE_TOPIC: connect-sink-status
      STATUS_STORAGE_REPLICATION_FACTOR: 1
      KEY_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      VALUE_CONVERTER: org.apache.kafka.connect.json.JsonConverter
    extra_hosts:
      - "host.docker.internal:host-gateway"
      - "kafka:\${SOURCE_KAFKA_IP:-76.13.198.32}"
    networks:
      - sinknet

networks:
  sinknet:
    driver: bridge`,
      },
    ],
  },
  {
    id: "cdc-full-row-image",
    title: "6) Pastikan data lama ikut terkirim agar hasil di sink tetap utuh",
    description:
      "Pada beberapa sumber data, event update atau delete bisa saja hanya mengirim sebagian informasi. Akibatnya, saat data diteruskan ke sink seperti ClickHouse, beberapa kolom dapat tampil NULL. Agar data yang dikirim tetap utuh, aktifkan pengaturan yang memastikan nilai lama baris ikut terbawa.",
    bullets: [
      "Tujuan pengaturan ini adalah agar data yang masuk ke sink tetap lengkap, terutama saat update dan delete.",
      "Jika pengaturan ini belum aktif, sink bisa menerima event dengan kolom lama yang kosong sehingga hasilnya terlihat NULL.",
      "Lakukan pengecekan dan pengaturan sesuai jenis database yang dipakai oleh client: PostgreSQL, MySQL, atau MariaDB.",
    ],
    codeBlocks: [
      {
        title: "PostgreSQL",
        language: "sql",
        content: `-- Jalankan pada tabel sumber yang dipakai CDC
ALTER TABLE public.dataset_aggregated_apn_counter REPLICA IDENTITY FULL;`,
      },
      {
        title: "MySQL",
        language: "sql",
        content: `-- Cek pengaturan saat ini
SHOW VARIABLES LIKE 'binlog_format';
SHOW VARIABLES LIKE 'binlog_row_image';

-- Jika belum sesuai, atur agar data baris terkirim lengkap
SET GLOBAL binlog_format = 'ROW';
SET GLOBAL binlog_row_image = 'FULL';`,
      },
      {
        title: "MariaDB",
        language: "sql",
        content: `-- Cek pengaturan saat ini
SHOW VARIABLES LIKE 'binlog_format';
SHOW VARIABLES LIKE 'binlog_row_image';

-- Jika tersedia dan belum sesuai, atur agar data baris terkirim lengkap
SET GLOBAL binlog_format = 'ROW';
SET GLOBAL binlog_row_image = 'FULL';`,
      },
    ],
    references: [
      "PostgreSQL: gunakan REPLICA IDENTITY FULL pada tabel sumber CDC.",
      "MySQL: gunakan binlog_format=ROW dan binlog_row_image=FULL.",
      "MariaDB: gunakan row-based binlog dan, jika tersedia, binlog_row_image=FULL.",
    ],
  },
  {
    id: "clickhouse-mergetree-vs-replacingmergetree",
    title: "7) MergeTree vs ReplacingMergeTree",
    description:
      "Saat event CDC masuk ke ClickHouse, setiap perubahan data bisa tercatat sebagai baris baru. Karena itu, pilihan engine tabel akan memengaruhi apakah data di sink ingin dipertahankan sebagai histori lengkap atau lebih difokuskan ke versi terbaru per id.",
    bullets: [],
    comparisonTable: {
      leftTitle: "MergeTree",
      rightTitle: "ReplacingMergeTree",
      rows: [
        {
          left: "Menyimpan semua event apa adanya.",
          right: "Membantu merapikan beberapa versi data dengan key yang sama.",
        },
        {
          left: "Cocok untuk audit trail dan histori penuh.",
          right: "Cocok untuk melihat kondisi data paling baru.",
        },
        {
          left: "Satu id bisa muncul berkali-kali.",
          right: "Satu id bisa terlihat lebih ringkas setelah proses merge.",
        },
        {
          left: "Lebih mudah untuk analisis jejak perubahan.",
          right: "Lebih mudah untuk pembacaan hasil akhir atau current state.",
        },
        {
          left: "Versi lama tetap tersimpan.",
          right: "Versi lama bisa tergantikan oleh versi terbaru.",
        },
      ],
      note: [
        "ReplacingMergeTree tidak selalu langsung merapikan baris saat data masuk.",
        "Hasil yang lebih rapi biasanya terlihat setelah merge berjalan atau saat query menggunakan FINAL.",
      ],
    },
    codeBlocks: [
      {
        title: "Contoh query CREATE TABLE (MergeTree)",
        language: "sql",
        content: `CREATE TABLE clickhouse_cdc.reference_ds_test
(
    id UInt64,
    activity Nullable(String),
    username Nullable(String),
    timestamp Int64,
    action_code LowCardinality(String),
    gyterminatefailure Nullable(Float64),
    action String MATERIALIZED multiIf(
        action_code = 'c', 'create',
        action_code = 'u', 'update',
        action_code = 'd', 'delete',
        action_code = 'r', 'read',
        ''
    ),
    is_deleted UInt8 MATERIALIZED (action_code = 'd'),
    is_updated UInt8 MATERIALIZED (action_code = 'u')
)
ENGINE = MergeTree(timestamp)
ORDER BY id;`,
      },
      {
        title: "Gambaran event CDC dan hasil di sink",
        language: "text",
        content: `Event CDC yang masuk

| urutan | id | username | activity | action_code | arti event                |
|-------:|---:|----------|----------|-------------|---------------------------|
|      1 |  1 | andi     | login    | c           | data awal dibuat          |
|      2 |  1 | andi     | logout   | u           | activity berubah          |
|      3 |  1 | andi     | logout   | d           | data dihapus dari source  |

Jika memakai MergeTree

| id | username | activity | action_code | kondisi di sink                          |
|---:|----------|----------|-------------|------------------------------------------|
|  1 | andi     | login    | c           | versi insert tetap ada                   |
|  1 | andi     | logout   | u           | versi update ikut tersimpan              |
|  1 | andi     | logout   | d           | event delete juga tersimpan sebagai row  |

Kesimpulan:
MergeTree menyimpan histori apa adanya. Hasilnya lengkap, tetapi satu id bisa muncul beberapa kali karena semua event tetap disimpan.

Jika memakai ReplacingMergeTree

| id | username | activity | action_code | kondisi yang diharapkan untuk pembacaan |
|---:|----------|----------|-------------|-----------------------------------------|
|  1 | andi     | logout   | d atau u    | versi terbaru yang diprioritaskan       |

Kesimpulan:
ReplacingMergeTree membantu merapikan banyak versi data menjadi satu versi terbaru per id.
Ini lebih mudah dibaca client jika tujuan utamanya adalah melihat kondisi data terakhir, bukan seluruh riwayat perubahan.`,
      },
    ],
    references: [
      "MergeTree lebih cocok untuk histori event CDC yang ingin disimpan lengkap.",
      "ReplacingMergeTree lebih cocok untuk kebutuhan tabel sink yang ingin terlihat seperti current state.",
      "Jika client melihat data ganda di ClickHouse, cek dulu apakah tabel sink memang memakai MergeTree biasa.",
    ],
  },
  {
    id: "connector-cli-configuration",
    title: "8) Konfigurasi Connector melalui CLI",
    description:
      "Selain melalui UI, connector Kafka Connect juga bisa dikelola langsung dari terminal atau CLI. Pendekatan ini biasanya dipakai saat ingin cek cepat, deploy ulang connector, atau melakukan tindakan operasional tanpa membuka dashboard.",
    bullets: [
      "CLI cocok dipakai untuk melihat daftar connector, memeriksa konfigurasi, mengecek status, membuat connector baru, dan menghapus connector yang sudah tidak dipakai.",
      "Pastikan host dan port Kafka Connect disesuaikan dengan environment yang sedang digunakan, karena tiap server bisa memakai endpoint yang berbeda.",
      "Gunakan file JSON connector yang sudah disiapkan agar proses POST lebih rapi dan mengurangi risiko salah format saat deploy.",
    ],
    codeBlocks: [
      {
        title: "Perintah CLI yang paling sering dipakai",
        language: "bash",
        content: `# 1. Lihat daftar connector
curl -s 'http://<IP Kafka Connect>:<Port>/connectors' | jq .

# 2. Lihat konfigurasi connector tertentu
curl -s 'http://<IP Kafka Connect>:<Port>/connectors/postgres-source-connector/config' | jq .

# 3. Lihat status connector
curl -s 'http://<IP Kafka Connect>:<Port>/connectors/postgres-source-connector/status' | jq .

# 4. Buat connector baru dari file JSON
curl -X POST http://<IP Kafka Connect>:<Port>/connectors \
  -H "Content-Type: application/json" \
  -d @sink-clickhouse.json

# 5. Hapus connector
curl -X DELETE 'http://<IP Kafka Connect>:<Port>/connectors/<connector_name>'

# 6. Pause, resume, atau restart connector
curl -X PUT 'http://<IP Kafka Connect>:<Port>/connectors/postgres-sink-connector/pause'
curl -X PUT 'http://<IP Kafka Connect>:<Port>/connectors/postgres-sink-connector/resume'
curl -X POST 'http://<IP Kafka Connect>:<Port>/connectors/<connector_name>/restart'`,
      },
    ],
    references: [
      "Secara fungsi, CLI ini melengkapi UI: operasi yang sama bisa dilakukan lewat terminal saat dibutuhkan.",
      "Untuk membuat connector baru, file JSON seperti sink-clickhouse.json atau sink-mariadb.json bisa dipakai langsung saat POST.",
      "Jika ingin aman, biasakan cek config dan status connector lebih dulu sebelum melakukan delete, pause, atau restart.",
    ],
  },
];

const dbVisualMap: Record<string, { short: string; className: string }> = {
  postgresql: { short: "PG", className: "bg-sky-500/15 text-sky-700 dark:text-sky-300" },
  mysql: { short: "MY", className: "bg-orange-500/15 text-orange-700 dark:text-orange-300" },
  mariadb: { short: "MA", className: "bg-amber-500/15 text-amber-700 dark:text-amber-300" },
  "sql-server": { short: "MS", className: "bg-emerald-500/15 text-emerald-700 dark:text-emerald-300" },
  oracle: { short: "OR", className: "bg-rose-500/15 text-rose-700 dark:text-rose-300" },
  clickhouse: { short: "CH", className: "bg-yellow-500/15 text-yellow-700 dark:text-yellow-300" },
  citus: { short: "CT", className: "bg-indigo-500/15 text-indigo-700 dark:text-indigo-300" },
};

function DatabaseGlyph({ id }: { id: string }) {
  const meta = dbVisualMap[id] ?? { short: "DB", className: "bg-muted text-muted-foreground" };

  return (
    <span
      className={`inline-flex h-5 min-w-5 items-center justify-center rounded-full px-1 text-[10px] font-semibold ${meta.className}`}
      aria-hidden="true"
    >
      {meta.short}
    </span>
  );
}

function QueryBlock({ title, sql, status }: CommandBlock) {
  const [isCopied, setIsCopied] = useState(false);

  const copyQuery = async () => {
    try {
      await navigator.clipboard.writeText(sql);
      setIsCopied(true);
      toast({
        title: "Query berhasil disalin",
        description: `${title} siap ditempel di SQL client Anda.`,
      });
      setTimeout(() => setIsCopied(false), 1800);
    } catch {
      toast({
        title: "Gagal menyalin query",
        description: "Silakan salin manual dari blok query.",
        variant: "destructive",
      });
    }
  };

  return (
    <div className="space-y-2">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <p className="text-sm font-semibold text-foreground">{title}</p>
          <Badge
            variant="outline"
            className={
              status === "required"
                ? "border-emerald-500/40 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300"
                : "border-amber-500/40 bg-amber-500/10 text-amber-700 dark:text-amber-300"
            }
          >
            {status === "required" ? "Required" : "Optional"}
          </Badge>
        </div>
        <Button type="button" variant="outline" size="sm" className="h-8 px-2.5 text-xs" onClick={copyQuery}>
          {isCopied ? <Check className="h-3.5 w-3.5" /> : <Copy className="h-3.5 w-3.5" />}
          {isCopied ? "Tersalin" : "Copy Query"}
        </Button>
      </div>
      <pre className="overflow-x-auto rounded-lg border border-border/80 bg-background/80 p-4">
        <code className="font-mono text-xs leading-6 text-foreground sm:text-sm">{sql}</code>
      </pre>
    </div>
  );
}

const Documentation = () => {
  const [activeFilter, setActiveFilter] = useState<string>("all");
  const [openSections, setOpenSections] = useState<string[]>([]);

  const visibleSections = activeFilter === "all" ? sections : sections.filter((section) => section.id === activeFilter);
  const allVisibleExpanded =
    visibleSections.length > 0 && visibleSections.every((section) => openSections.includes(section.id));

  const handleCopyAll = async (section: DocSection) => {
    const mergedQueries = section.blocks.map((block) => `-- ${block.title}\n${block.sql}`).join("\n\n");

    try {
      await navigator.clipboard.writeText(mergedQueries);
      toast({
        title: "Seluruh query berhasil disalin",
        description: `Semua query ${section.title} siap digunakan.`,
      });
    } catch {
      toast({
        title: "Gagal menyalin seluruh query",
        description: "Silakan salin manual dari setiap blok query.",
        variant: "destructive",
      });
    }
  };

  const handleFilterChange = (id: string) => {
    setActiveFilter(id);
    if (id !== "all") {
      setOpenSections((current) => (current.includes(id) ? current : [...current, id]));
      setTimeout(() => {
        const target = document.getElementById(`doc-section-${id}`);
        target?.scrollIntoView({ behavior: "smooth", block: "start" });
      }, 80);
      return;
    }
    setTimeout(() => {
      const target = document.getElementById("documentation-content");
      target?.scrollIntoView({ behavior: "smooth", block: "start" });
    }, 80);
  };

  const toggleVisibleSections = () => {
    if (allVisibleExpanded) {
      const visibleIds = new Set(visibleSections.map((section) => section.id));
      setOpenSections((current) => current.filter((id) => !visibleIds.has(id)));
      return;
    }

    setOpenSections((current) => {
      const merged = new Set([...current, ...visibleSections.map((section) => section.id)]);
      return Array.from(merged);
    });
  };

  return (
    <div className="min-h-screen bg-background">
      <Header />

      <main className="container mx-auto max-w-7xl space-y-8 px-6 py-8">
        <section className="relative overflow-hidden rounded-2xl border border-border/70 bg-card p-6 shadow-sm sm:p-8">
          <div className="pointer-events-none absolute inset-0 bg-[radial-gradient(circle_at_top_right,hsl(var(--primary)/0.16),transparent_46%),radial-gradient(circle_at_bottom_left,hsl(var(--accent)/0.18),transparent_42%)]" />
          <div className="relative space-y-4">
            <Badge variant="secondary" className="gap-1.5 rounded-full px-3 py-1 text-[11px] uppercase tracking-[0.14em]">
              <BookOpenText className="h-3.5 w-3.5" />
              CDC Access Documentation
            </Badge>
            <div className="space-y-2">
              <h2 className="text-2xl font-semibold tracking-tight text-foreground sm:text-3xl">
                Panduan Hak Akses Database untuk CDC
              </h2>
              <p className="max-w-3xl text-sm leading-6 text-muted-foreground sm:text-base">
                Halaman ini merangkum langkah pemberian hak akses untuk berbagai database source dan sink pada implementasi
                CDC. Seluruh query penting dari dokumen asli tetap dipertahankan, lalu disusun ulang agar lebih terstruktur,
                konsisten, dan mudah diikuti oleh tim client.
              </p>
            </div>
          </div>
        </section>

        <section className="grid gap-4 md:grid-cols-3">
          <Card className="border-border/70 bg-card/70 backdrop-blur-sm">
            <CardHeader className="pb-3">
              <CardTitle className="flex items-center gap-2 text-base">
                <ShieldCheck className="h-4 w-4 text-primary" />
                Prinsip Akses
              </CardTitle>
            </CardHeader>
            <CardContent>
              <CardDescription className="text-sm leading-6 text-muted-foreground">
                Terapkan prinsip least privilege: mulai dari akses minimum, lalu tingkatkan hanya jika diperlukan runtime.
              </CardDescription>
            </CardContent>
          </Card>

          <Card className="border-border/70 bg-card/70 backdrop-blur-sm">
            <CardHeader className="pb-3">
              <CardTitle className="flex items-center gap-2 text-base">
                <Database className="h-4 w-4 text-primary" />
                Cakupan Database
              </CardTitle>
            </CardHeader>
            <CardContent>
              <CardDescription className="text-sm leading-6 text-muted-foreground">
                PostgreSQL, MySQL, MariaDB, SQL Server, Oracle, dan ClickHouse.
              </CardDescription>
            </CardContent>
          </Card>

          <Card className="border-border/70 bg-card/70 backdrop-blur-sm">
            <CardHeader className="pb-3">
              <CardTitle className="flex items-center gap-2 text-base">
                <Workflow className="h-4 w-4 text-primary" />
                Cara Pakai
              </CardTitle>
            </CardHeader>
            <CardContent>
              <CardDescription className="text-sm leading-6 text-muted-foreground">
                Pilih database terkait, ikuti urutan langkah, lalu jalankan query sesuai environment yang digunakan.
              </CardDescription>
            </CardContent>
          </Card>
        </section>

        <section className="space-y-4 rounded-2xl border border-border/70 bg-card p-4 shadow-sm sm:p-6">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div>
              <h3 className="text-base font-semibold text-foreground">Navigasi cepat dokumentasi</h3>
              <p className="text-sm text-muted-foreground">Pilih database untuk fokus membaca atau tampilkan semua section.</p>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              <Badge variant="outline" className="border-emerald-500/40 bg-emerald-500/10 text-emerald-700 dark:text-emerald-300">
                Required
              </Badge>
              <Badge variant="outline" className="border-amber-500/40 bg-amber-500/10 text-amber-700 dark:text-amber-300">
                Optional
              </Badge>
              <Button type="button" size="sm" variant="outline" onClick={toggleVisibleSections}>
                <span className={`inline-block transition-transform ${allVisibleExpanded ? "rotate-180" : "rotate-0"}`}>𝐕</span>
                {allVisibleExpanded ? "Collapse visible" : "Expand visible"}
              </Button>
            </div>
          </div>

          <div className="flex flex-wrap gap-2">
            <Button
              type="button"
              size="sm"
              variant={activeFilter === "all" ? "default" : "outline"}
              onClick={() => handleFilterChange("all")}
            >
              Semua database
            </Button>
            {sections.map((section) => (
              <Button
                key={section.id}
                type="button"
                size="sm"
                variant={activeFilter === section.id ? "default" : "outline"}
                onClick={() => handleFilterChange(section.id)}
              >
                <DatabaseGlyph id={section.id} />
                {section.title.split("(")[0].trim()}
              </Button>
            ))}
          </div>
        </section>

        <section className="grid gap-4 lg:grid-cols-[1.2fr_0.8fr]">
          <Card className="border-border/70 bg-card/80">
            <CardHeader>
              <CardTitle className="text-lg">Checklist Sebelum Eksekusi</CardTitle>
              <CardDescription>
                Checklist singkat ini membantu tim client memastikan query dijalankan pada konteks yang benar.
              </CardDescription>
            </CardHeader>
            <CardContent>
              <ul className="space-y-2 text-sm text-muted-foreground">
                {preExecutionChecklist.map((item) => (
                  <li key={item} className="flex items-start gap-2 leading-6">
                    <span className="mt-1 h-1.5 w-1.5 rounded-full bg-primary" />
                    <span>{item}</span>
                  </li>
                ))}
              </ul>
            </CardContent>
          </Card>

          <Card className="border-border/70 bg-card/80">
            <CardHeader>
              <CardTitle className="text-lg">Catatan Penggunaan</CardTitle>
              <CardDescription>
                Penjelasan agar dokumentasi tetap aman digunakan di berbagai environment.
              </CardDescription>
            </CardHeader>
            <CardContent className="space-y-4">
              <div className="rounded-lg border border-border/70 bg-background/60 p-3">
                <p className="text-xs font-semibold uppercase tracking-wide text-foreground">Placeholder</p>
                <p className="mt-1 text-sm leading-6 text-muted-foreground">
                  Nilai seperti <code className="font-mono text-xs">&lt;nama_db&gt;</code>, username, schema, dan password harus
                  diganti sesuai standar naming client.
                </p>
              </div>
              <div className="rounded-lg border border-border/70 bg-background/60 p-3">
                <p className="text-xs font-semibold uppercase tracking-wide text-foreground">Praktik Aman</p>
                <ul className="mt-2 space-y-1.5 text-sm leading-6 text-muted-foreground">
                  {safetyTips.map((tip) => (
                    <li key={tip}>- {tip}</li>
                  ))}
                </ul>
              </div>
            </CardContent>
          </Card>
        </section>

        <section id="documentation-content" className="rounded-2xl border border-border/70 bg-card p-4 shadow-sm sm:p-6">
          <Accordion type="multiple" value={openSections} onValueChange={setOpenSections} className="space-y-2">
            {visibleSections.map((section) => (
              <AccordionItem
                key={section.id}
                id={`doc-section-${section.id}`}
                value={section.id}
                className="rounded-xl border border-border/70 px-4 data-[state=open]:bg-muted/30 sm:px-6"
              >
                <AccordionTrigger className="py-5 text-left hover:no-underline">
                  <div className="space-y-1">
                    <p className="flex items-center gap-2 text-base font-semibold text-foreground">
                      <DatabaseGlyph id={section.id} />
                      {section.title}
                    </p>
                    <p className="text-sm font-normal text-muted-foreground">{section.summary}</p>
                  </div>
                </AccordionTrigger>
                <AccordionContent className="space-y-6 pb-6">
                  <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-dashed border-border/70 bg-background/50 px-3 py-2">
                    <p className="text-xs text-muted-foreground">
                      {section.blocks.length} blok query tersedia untuk {section.title}
                    </p>
                    <Button type="button" variant="secondary" size="sm" className="h-8 px-2.5 text-xs" onClick={() => handleCopyAll(section)}>
                      <Copy className="h-3.5 w-3.5" />
                      Copy All Queries
                    </Button>
                  </div>

                  <div className="space-y-3 rounded-lg border border-border/70 bg-background/60 p-4">
                    <p className="text-sm font-semibold text-foreground">Langkah implementasi</p>
                    <ol className="space-y-2 pl-5 text-sm leading-6 text-muted-foreground">
                      {section.steps.map((step) => (
                        <li key={step} className="list-decimal">
                          {step}
                        </li>
                      ))}
                    </ol>
                  </div>

                  <div className="space-y-5">
                    {section.blocks.map((block) => (
                      <QueryBlock key={`${section.id}-${block.title}`} title={block.title} sql={block.sql} status={block.status} />
                    ))}
                  </div>

                  <div className="space-y-2 rounded-lg border border-primary/30 bg-primary/5 p-4">
                    <p className="text-sm font-semibold text-foreground">Catatan penting</p>
                    <ul className="space-y-1.5 text-sm leading-6 text-muted-foreground">
                      {section.notes.map((note) => (
                        <li key={note}>- {note}</li>
                      ))}
                    </ul>
                  </div>
                </AccordionContent>
              </AccordionItem>
            ))}
          </Accordion>
        </section>

        <section className="relative overflow-hidden rounded-2xl border border-border/70 bg-card p-4 shadow-sm sm:p-6">
          <div className="pointer-events-none absolute inset-0 bg-[radial-gradient(circle_at_top_left,hsl(var(--primary)/0.14),transparent_46%),radial-gradient(circle_at_bottom_right,hsl(var(--accent)/0.12),transparent_42%)]" />
          <div className="relative space-y-4">
            <div className="space-y-2">
              <Badge variant="secondary" className="rounded-full px-3 py-1 text-[11px] uppercase tracking-[0.14em]">
                Update CDC Guidance
              </Badge>
              <h3 className="text-xl font-semibold tracking-tight text-foreground sm:text-2xl">
                Catatan Lanjutan CDC (Setelah Panduan Hak Akses)
              </h3>
              <p className="max-w-3xl text-sm leading-6 text-muted-foreground sm:text-base">
                Bagian ini merangkum poin operasional yang sering menjadi sumber kendala saat implementasi CDC di client,
                termasuk penyesuaian konfigurasi, restart proses, dan rujukan deployment Kafka Connect.
              </p>
            </div>

            <div className="space-y-4">
              {cdcOperationalGuidance.map((item) => (
                <article key={item.id} className="rounded-xl border border-border/70 bg-background/70 p-4 sm:p-5">
                  <div className="space-y-2">
                    <h4 className="text-base font-semibold text-foreground sm:text-lg">{item.title}</h4>
                    <p className="text-sm leading-6 text-muted-foreground">{item.description}</p>
                  </div>

                  {item.bullets.length ? (
                    <ul className="mt-3 space-y-1.5 text-sm leading-6 text-muted-foreground">
                      {item.bullets.map((bullet) => (
                        <li key={bullet} className="flex items-start gap-2">
                          <span className="mt-2 h-1.5 w-1.5 rounded-full bg-primary" />
                          <span>{bullet}</span>
                        </li>
                      ))}
                    </ul>
                  ) : null}

                  {item.comparisonTable ? (
                    <div className="mt-4 overflow-hidden rounded-lg border border-border/80 bg-background/70">
                      <div className="overflow-x-auto">
                        <table className="min-w-full text-sm text-muted-foreground">
                          <thead className="bg-muted/40 text-foreground">
                            <tr>
                              <th className="border-b border-border/80 px-4 py-3 text-left font-semibold">
                                {item.comparisonTable.leftTitle}
                              </th>
                              <th className="border-b border-border/80 px-4 py-3 text-left font-semibold">
                                {item.comparisonTable.rightTitle}
                              </th>
                            </tr>
                          </thead>
                          <tbody>
                            {item.comparisonTable.rows.map((row) => (
                              <tr key={`${row.left}-${row.right}`} className="align-top">
                                <td className="border-b border-border/70 px-4 py-3 leading-6">{row.left}</td>
                                <td className="border-b border-border/70 px-4 py-3 leading-6">{row.right}</td>
                              </tr>
                            ))}
                          </tbody>
                        </table>
                      </div>

                      {item.comparisonTable.note?.length ? (
                        <div className="border-t border-border/80 bg-muted/20 px-4 py-3">
                          <p className="text-xs font-semibold uppercase tracking-wide text-foreground">Catatan</p>
                          <ul className="mt-1.5 space-y-1 text-sm leading-6 text-muted-foreground">
                            {item.comparisonTable.note.map((note) => (
                              <li key={note}>- {note}</li>
                            ))}
                          </ul>
                        </div>
                      ) : null}
                    </div>
                  ) : null}

                  {item.code ? (
                    <div className="mt-4 space-y-2">
                      <p className="text-xs font-semibold uppercase tracking-wide text-foreground">{item.codeTitle || "Contoh"}</p>
                      <pre className="overflow-x-auto rounded-lg border border-border/80 bg-background p-4">
                        <code className="font-mono text-xs leading-6 text-foreground sm:text-sm">{item.code}</code>
                      </pre>
                    </div>
                  ) : null}

                  {item.references?.length ? (
                    <div className="mt-4 rounded-lg border border-dashed border-border/70 bg-muted/20 p-3">
                      <p className="text-xs font-semibold uppercase tracking-wide text-foreground">Referensi file</p>
                      <ul className="mt-1.5 space-y-1 text-sm text-muted-foreground">
                        {item.references.map((ref) => (
                          <li key={ref} className="font-mono text-xs sm:text-sm">
                            {ref}
                          </li>
                        ))}
                      </ul>
                    </div>
                  ) : null}

                  {item.codeBlocks?.length ? (
                    <div className="mt-4 space-y-3">
                      {item.codeBlocks.map((block) => (
                        <details key={block.title} className="rounded-lg border border-border/80 bg-background/70" open={false}>
                          <summary className="cursor-pointer list-none px-4 py-3 text-xs font-semibold uppercase tracking-wide text-foreground">
                            <div className="flex items-center justify-between gap-3">
                              <span>{block.title}</span>
                              <span className="text-[10px] text-muted-foreground">Expand / Collapse</span>
                            </div>
                          </summary>
                          <div className="px-4 pb-4">
                            <pre className="max-h-[380px] overflow-auto rounded-lg border border-border/80 bg-background p-4">
                              <code className="font-mono text-xs leading-6 text-foreground sm:text-sm">{block.content}</code>
                            </pre>
                          </div>
                        </details>
                      ))}
                    </div>
                  ) : null}
                </article>
              ))}
            </div>
          </div>
        </section>
      </main>

      <footer className="border-t border-border py-6 text-center text-xs text-muted-foreground">
        CDC Dashboard — Change Data Capture Management
      </footer>
    </div>
  );
};

export default Documentation;
