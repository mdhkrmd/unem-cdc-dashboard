import { useEffect, useMemo, useState } from "react";
import { ChevronDown, Settings, Send } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { ScrollArea } from "@/components/ui/scroll-area";
import { apiUrl } from "@/lib/api";
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from "@/components/ui/collapsible";
import { toast } from "sonner";
import { DatabaseTypeLabel } from "./DatabaseTypeIcon";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";

interface ConfigurationFormProps {
  side: "source" | "sink";
  onSuccess?: () => void;
  mode?: "add" | "edit";
  connectorName?: string;
  initialValues?: Record<string, string>;
}

interface FieldDefinition {
  key: string;
  label: string;
  required: boolean;
  type?: "text" | "password" | "select";
  options?: { label: string; value: string }[];
  helperText?: string;
  hoverDoc?: string;
}

type DbType = "postgres" | "mysql" | "mssql" | "mariadb" | "oracle" | "clickhouse";
type SourceDbType = Exclude<DbType, "clickhouse">;

interface FormSchema {
  defaults: Record<string, string>;
  essentialFields: FieldDefinition[];
  optionalFields: FieldDefinition[];
}

const sourceDbTypeOptions: { value: SourceDbType; label: string }[] = [
  { value: "postgres", label: "PostgreSQL" },
  { value: "mysql", label: "MySQL" },
  { value: "mariadb", label: "MariaDB" },
  { value: "mssql", label: "SQL Server" },
  { value: "oracle", label: "Oracle" },
];

const sinkDbTypeOptions: { value: DbType; label: string }[] = [
  { value: "postgres", label: "PostgreSQL" },
  { value: "mysql", label: "MySQL" },
  { value: "mariadb", label: "MariaDB" },
  { value: "mssql", label: "SQL Server" },
  { value: "oracle", label: "Oracle" },
  { value: "clickhouse", label: "ClickHouse" },
];

const snapshotModeOptions = [
  { label: "initial", value: "initial" },
  { label: "initial_only", value: "initial_only" },
  { label: "never", value: "never" },
];

const schemaEvolutionOptions = [
  { label: "basic", value: "basic" },
  { label: "none", value: "none" },
];

const fieldHoverDocs: Record<string, string> = {
  name: "Nama unik connector di Kafka Connect. Gunakan naming konsisten agar mudah monitoring dan troubleshooting.",
  "connector.class": "Kelas plugin connector yang dijalankan Kafka Connect. Pilih sesuai source/sink engine yang digunakan.",
  "tasks.max": "Jumlah task paralel connector. Mulai dari 1 lalu naikkan bertahap sesuai kapasitas worker dan throughput.",
  "database.hostname": "Hostname atau IP database source/sink yang akan diakses connector.",
  "database.port": "Port service database sesuai engine dan environment.",
  "database.user": "Username database untuk koneksi connector. Gunakan akun khusus CDC/non-aplikasi.",
  "database.password": "Password akun database connector. Simpan aman dan rotasi sesuai kebijakan keamanan.",
  "database.dbname": "Nama database utama (contoh PostgreSQL CDB) yang menjadi konteks koneksi.",
  "database.pdb.name": "Nama PDB Oracle bila menggunakan arsitektur CDB/PDB.",
  "database.names": "Daftar database SQL Server yang dipantau connector.",
  "database.include.list": "Daftar database yang diikutkan CDC. Database di luar list akan diabaikan.",
  "schema.include.list": "Daftar schema yang diikutkan CDC agar scope capture lebih terkontrol.",
  "topic.prefix": "Prefix topic output Debezium agar namespace topic lebih terstruktur.",
  "snapshot.mode": "Menentukan perilaku snapshot awal: initial = snapshot lalu lanjut CDC, initial_only = snapshot saja, never = hanya perubahan baru.",
  "snapshot.fetch.size": "Ukuran batch pengambilan data saat snapshot awal. Nilai lebih besar bisa lebih cepat namun lebih berat.",
  "snapshot.include.collection.list": "Tabel yang diikutkan saat snapshot, biasanya subset dari tabel pada include list.",
  "snapshot.isolation.mode": "Level isolasi transaksi saat snapshot (contoh: read_committed) untuk menjaga konsistensi baca data awal.",
  "schema.evolution": "Mengatur apakah sink boleh menyesuaikan kolom saat schema source berubah. basic lebih fleksibel, none sepenuhnya manual.",
  "primary.key.fields": "Isi dengan nama kolom primary key persis seperti yang terbaca di event CDC. Untuk Oracle, sering perlu uppercase seperti ID.",
  "primary.key.mode": "Strategi pengambilan primary key oleh sink (misalnya record_key) saat melakukan upsert/delete.",
  "insert.mode": "Mode tulis sink (misalnya upsert/insert) untuk menentukan perilaku saat key sudah ada.",
  "delete.enabled": "Jika true, event delete dari CDC akan diterapkan ke sink.",
  "table.name.format": "Format nama tabel tujuan sink. Dapat berupa nama tetap atau pola tertentu.",
  "table.include.list": "Daftar tabel yang diikutkan ke CDC. Gunakan format sesuai engine, misalnya schema.table atau database.schema.table.",
  topics: "Topik Kafka sumber data connector. Pastikan topic sesuai output source connector atau topic hasil routing yang dipakai.",
  topic2TableMap: "Khusus ClickHouse sink: memetakan nama topic Kafka ke nama tabel tujuan.",
  "clickhouse.table.name.format": "Nama tabel target pada ClickHouse sink bila tidak menggunakan mapping dinamis.",
  "connection.url": "JDBC URL menuju database sink. Pastikan host, port, database, dan parameter koneksi valid.",
  "connection.username": "Username sink database untuk operasi write.",
  "connection.password": "Password sink database untuk operasi write.",
  "connection.driver": "Class JDBC driver yang digunakan sink untuk koneksi ke database target.",
  "hibernate.dialect": "Dialect SQL untuk engine sink agar generated SQL sesuai kemampuan database target.",
  "hibernate.c3p0.min_size": "Ukuran minimum pool koneksi c3p0 untuk JDBC sink.",
  "hibernate.c3p0.max_size": "Ukuran maksimum pool koneksi c3p0 untuk JDBC sink.",
  "hibernate.c3p0.timeout": "Waktu idle (detik) sebelum koneksi c3p0 dilepas.",
  "hibernate.c3p0.idle_test_period": "Interval health-check koneksi c3p0 (detik).",
  "hibernate.c3p0.preferredTestQuery": "Query uji koneksi c3p0 sebelum dipakai.",
  "hibernate.c3p0.testConnectionOnCheckout": "Jika true, c3p0 menguji koneksi setiap checkout.",
  "database.history.kafka.bootstrap.servers": "Broker Kafka untuk menyimpan schema history (legacy setting pada beberapa connector).",
  "database.history.kafka.topic": "Topic Kafka penyimpan schema history (legacy setting).",
  "schema.history.internal.kafka.bootstrap.servers": "Broker Kafka untuk internal schema history Debezium.",
  "schema.history.internal.kafka.topic": "Topic Kafka untuk internal schema history Debezium.",
  "schema.history.internal.consumer.bootstrap.servers": "Bootstrap servers khusus internal consumer schema history.",
  "schema.history.internal.producer.bootstrap.servers": "Bootstrap servers khusus internal producer schema history.",
  "database.server.id": "ID unik server MySQL/MariaDB untuk CDC. Jangan bentrok dengan replika lain.",
  "include.schema.changes": "Jika true, perubahan schema source ikut dipublikasikan sebagai event.",
  "database.encrypt": "Pengaturan enkripsi koneksi SQL Server. Sesuaikan dengan TLS environment.",
  transforms: "Daftar SMT (Single Message Transform) yang dipakai, dipisah koma sesuai urutan eksekusi.",
  "transforms.openlineage.type": "Tipe transform OpenLineage untuk enrich metadata lineage.",
  "transforms.unwrap.type": "Transform untuk meratakan envelope Debezium menjadi payload row-level.",
  "transforms.unwrap.drop.tombstones": "Mengatur apakah tombstone message dibuang atau diteruskan.",
  "transforms.unwrap.delete.handling.mode": "Cara menangani event delete saat unwrap (misalnya rewrite).",
  "transforms.unwrap.delete.tombstone.handling.mode": "Cara khusus menangani delete tombstone pada beberapa sink connector.",
  "transforms.unwrap.add.fields": "Menambahkan field metadata Debezium (misal op, table, ts_ms) ke payload akhir.",
  "transforms.unwrap.add.fields.prefix": "Prefix untuk field metadata tambahan hasil unwrap.",
  "transforms.rename.type": "Jenis SMT rename field yang digunakan setelah transform sebelumnya.",
  "transforms.rename.renames": "Daftar rename field dalam format lama:baru dipisah koma.",
  "transforms.rename.blacklist": "Daftar field value yang dihapus (nama lama).",
  "transforms.rename.exclude": "Daftar field value yang dihapus (nama baru).",
  "openlineage.integration.enabled": "Aktif/nonaktif integrasi OpenLineage pada connector.",
  "openlineage.integration.config.file.path": "Path file konfigurasi OpenLineage di dalam container Connect.",
  "openlineage.integration.job.namespace": "Namespace job lineage agar grouping lineage antar connector rapi.",
  "openlineage.integration.job.description": "Deskripsi job lineage untuk konteks observabilitas.",
  "openlineage.integration.job.tags": "Tag lineage dalam format key=value, dipisah koma.",
  "openlineage.integration.job.owners": "Pemilik job lineage untuk ownership data product.",
  "openlineage.integration.dataset.kafka.bootstrap.servers": "Broker Kafka yang dipakai OpenLineage saat resolve dataset metadata.",
  "decimal.handling.mode": "Strategi konversi decimal dari source ke format event/sink.",
  "producer.override.compression.type": "Kompresi producer connector saat publish event ke Kafka.",
  "publication.name": "Nama publication PostgreSQL untuk logical decoding.",
  "publication.autocreate.mode": "Perilaku auto-create publication PostgreSQL oleh connector.",
  "slot.name": "Nama replication slot PostgreSQL untuk stream WAL.",
  "plugin.name": "Plugin logical decoding PostgreSQL (umumnya pgoutput).",
  "incremental.snapshot.chunk.size": "Ukuran chunk untuk incremental snapshot agar lebih aman untuk tabel besar.",
  "max.batch.size": "Batas jumlah record per batch proses connector.",
  "max.queue.size": "Batas antrean internal record sebelum diproses worker.",
  hostname: "Hostname ClickHouse target untuk sink connector.",
  port: "Port HTTP ClickHouse target (umumnya 8123).",
  ssl: "Aktifkan SSL jika endpoint ClickHouse menggunakan HTTPS/TLS.",
  database: "Nama database ClickHouse tujuan penulisan.",
  username: "Username ClickHouse untuk sink connector.",
  password: "Password ClickHouse untuk sink connector.",
  exactlyOnce: "Mode jaminan exactly-once bila didukung skenario dan engine connector.",
  "errors.retry.timeout": "Durasi retry ketika sink mengalami error sebelum dianggap gagal permanen.",
  "consumer.override.auto.offset.reset": "Perilaku offset consumer saat offset belum tersedia (earliest/latest).",
  "consumer.override.max.poll.records": "Jumlah maksimum record yang diambil consumer setiap poll.",
  ignorePartitionsWhenBatching: "Jika true, batching sink tidak dibatasi partisi agar throughput bisa meningkat.",
  "key.converter": "Converter untuk format key message Kafka.",
  "key.converter.schemas.enable": "Aktifkan/ nonaktifkan metadata schema pada converter key.",
  "value.converter": "Converter untuk format value message Kafka.",
  "value.converter.schemas.enable": "Aktifkan/ nonaktifkan metadata schema pada converter value.",
  clickhouseSettings: "Parameter tambahan ClickHouse connector (contoh async_insert) dalam format key=value dipisah koma.",
  "source.cluster.bootstrap.servers": "Alamat broker Kafka source yang akan dibaca MirrorSourceConnector.",
  "target.cluster.bootstrap.servers": "Alamat broker Kafka target/another Kafka yang akan menerima replika topic.",
};

const sharedSourceCoreFields: FieldDefinition[] = [
  { key: "name", label: "Nama Connector", required: true, helperText: "Harus unik." },
  { key: "connector.class", label: "Jenis Connector", required: true },
  { key: "database.hostname", label: "Hostname Database", required: true },
  { key: "database.port", label: "Port Database", required: true },
  { key: "database.user", label: "Username Database", required: true },
  { key: "database.password", label: "Password Database", required: true, type: "password" },
  { key: "topic.prefix", label: "Prefix Topik", required: true },
  { key: "table.include.list", label: "Table Include List", required: true },
];

const sourceSchemas: Record<SourceDbType, FormSchema> = {
  postgres: {
    defaults: {
      name: "postgres-source-connector",
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "database.hostname": "76.13.198.32",
      "database.port": "5433",
      "database.user": "postgres",
      "database.password": "postgres",
      "database.dbname": "test_cdc_source",
      "topic.prefix": "dbz",
      "schema.include.list": "public",
      "table.include.list": "public.orders",
      "snapshot.mode": "initial",
      "snapshot.include.collection.list": "public.orders",
      "snapshot.fetch.size": "20000",
      "openlineage.integration.enabled": "true",
      "openlineage.integration.config.file.path": "/kafka/openlineage.yml",
      "openlineage.integration.job.namespace": "cdc-engine-lineage.cdc",
      "openlineage.integration.job.description": "PostgreSQL CDC source connector",
      "openlineage.integration.job.tags": "env=dev,team=data-engineering,app=indonesian-greeting-bot",
      "openlineage.integration.job.owners": "Data Platform=maintainer",
      transforms: "openlineage,unwrap",
      "transforms.openlineage.type": "io.debezium.transforms.openlineage.OpenLineage",
      "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
      "transforms.unwrap.drop.tombstones": "false",
      "transforms.unwrap.delete.handling.mode": "rewrite",
      "slot.name": "dbz_slot",
      "plugin.name": "pgoutput",
      "publication.name": "dbz_pub",
      "publication.autocreate.mode": "disabled",
      "schema.history.internal.kafka.bootstrap.servers": "kafka:9093",
      "schema.history.internal.kafka.topic": "schema-changes.test_cdc_source_postgres",
      "incremental.snapshot.chunk.size": "20000",
      "max.batch.size": "40000",
      "max.queue.size": "100000",
      "decimal.handling.mode": "double",
      "producer.override.compression.type": "zstd",
    },
    essentialFields: [
      ...sharedSourceCoreFields,
      { key: "database.dbname", label: "Database Name", required: true },
      { key: "schema.include.list", label: "Schema Include List", required: true },
      {
        key: "snapshot.mode",
        label: "Snapshot Mode",
        required: true,
        type: "select",
        options: snapshotModeOptions,
      },
      {
        key: "snapshot.include.collection.list",
        label: "Snapshot Include Collection List",
        required: true,
      },
      { key: "snapshot.fetch.size", label: "Snapshot Fetch Size", required: true },
    ],
    optionalFields: [
      { key: "openlineage.integration.enabled", label: "OpenLineage Integration Enabled", required: false },
      { key: "openlineage.integration.config.file.path", label: "OpenLineage Config File Path", required: false },
      { key: "openlineage.integration.job.namespace", label: "OpenLineage Job Namespace", required: false },
      { key: "openlineage.integration.job.description", label: "OpenLineage Job Description", required: false },
      { key: "openlineage.integration.job.tags", label: "OpenLineage Job Tags", required: false },
      { key: "openlineage.integration.job.owners", label: "OpenLineage Job Owners", required: false },
      { key: "transforms", label: "Transforms", required: false },
      { key: "transforms.openlineage.type", label: "Transforms OpenLineage Type", required: false },
      { key: "transforms.unwrap.type", label: "Transforms Unwrap Type", required: false },
      {
        key: "transforms.unwrap.drop.tombstones",
        label: "Transforms Drop Tombstones",
        required: false,
      },
      {
        key: "transforms.unwrap.delete.handling.mode",
        label: "Transforms Delete Handling",
        required: false,
      },
      { key: "slot.name", label: "Slot Name", required: false },
      { key: "plugin.name", label: "Plugin Name", required: false },
      { key: "publication.name", label: "Publication Name", required: false },
      { key: "publication.autocreate.mode", label: "Publication Autocreate", required: false },
      {
        key: "schema.history.internal.kafka.bootstrap.servers",
        label: "Schema History Kafka Bootstrap Servers",
        required: false,
      },
      { key: "schema.history.internal.kafka.topic", label: "Schema History Kafka Topic", required: false },
      {
        key: "incremental.snapshot.chunk.size",
        label: "Incremental Snapshot Chunk Size",
        required: false,
      },
      { key: "max.batch.size", label: "Max Batch Size", required: false },
      { key: "max.queue.size", label: "Max Queue Size", required: false },
      { key: "decimal.handling.mode", label: "Decimal Handling Mode", required: false },
      {
        key: "producer.override.compression.type",
        label: "Producer Compression Type",
        required: false,
      },
    ],
  },
  mysql: {
    defaults: {
      name: "mysql-source-connector",
      "connector.class": "io.debezium.connector.mysql.MySqlConnector",
      "tasks.max": "1",
      "database.hostname": "76.13.198.32",
      "database.port": "3306",
      "database.user": "dbuser",
      "database.password": "dbpassword",
      "topic.prefix": "dbz",
      "database.include.list": "cdc_source",
      "table.include.list": "cdc_source.orders",
      "snapshot.mode": "initial",
      "schema.history.internal.kafka.bootstrap.servers": "kafka:9093",
      "schema.history.internal.kafka.topic": "schema-changes.cdc_source",
      "openlineage.integration.enabled": "true",
      "openlineage.integration.config.file.path": "/kafka/openlineage.yml",
      "openlineage.integration.job.namespace": "cdc-engine-lineage.cdc",
      "openlineage.integration.job.description": "MySQL CDC source connector",
      "openlineage.integration.job.tags": "env=dev,team=data-engineering,app=indonesian-greeting-bot",
      "openlineage.integration.job.owners": "Data Platform=maintainer",
      transforms: "openlineage,unwrap",
      "transforms.openlineage.type": "io.debezium.transforms.openlineage.OpenLineage",
      "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
      "transforms.unwrap.drop.tombstones": "false",
      "transforms.unwrap.delete.handling.mode": "rewrite",
      "database.server.id": "184054",
    },
    essentialFields: [
      ...sharedSourceCoreFields,
      { key: "tasks.max", label: "Jumlah Tasks Maksimal", required: true },
      { key: "database.include.list", label: "Database Include List", required: true },
      {
        key: "snapshot.mode",
        label: "Snapshot Mode",
        required: true,
        type: "select",
        options: snapshotModeOptions,
      },
      {
        key: "schema.history.internal.kafka.bootstrap.servers",
        label: "Schema History Kafka Bootstrap Servers",
        required: true,
      },
      {
        key: "schema.history.internal.kafka.topic",
        label: "Schema History Kafka Topic",
        required: true,
      },
    ],
    optionalFields: [
      { key: "openlineage.integration.enabled", label: "OpenLineage Integration Enabled", required: false },
      { key: "openlineage.integration.config.file.path", label: "OpenLineage Config File Path", required: false },
      { key: "openlineage.integration.job.namespace", label: "OpenLineage Job Namespace", required: false },
      { key: "openlineage.integration.job.description", label: "OpenLineage Job Description", required: false },
      { key: "openlineage.integration.job.tags", label: "OpenLineage Job Tags", required: false },
      { key: "openlineage.integration.job.owners", label: "OpenLineage Job Owners", required: false },
      { key: "transforms", label: "Transforms", required: false },
      { key: "transforms.openlineage.type", label: "Transforms OpenLineage Type", required: false },
      { key: "transforms.unwrap.type", label: "Transforms Unwrap Type", required: false },
      {
        key: "transforms.unwrap.drop.tombstones",
        label: "Transforms Drop Tombstones",
        required: false,
      },
      {
        key: "transforms.unwrap.delete.handling.mode",
        label: "Transforms Delete Handling",
        required: false,
      },
      { key: "database.server.id", label: "Database Server ID", required: false },
    ],
  },
  mariadb: {
    defaults: {
      name: "mariadb-source-connector",
      "connector.class": "io.debezium.connector.mysql.MySqlConnector",
      "tasks.max": "1",
      "database.hostname": "76.13.198.32",
      "database.port": "3307",
      "database.user": "cdc_user",
      "database.password": "cdc_password",
      "topic.prefix": "dbz",
      "database.include.list": "mariadb_cdc",
      "table.include.list": "mariadb_cdc.orders",
      "snapshot.mode": "initial",
      "openlineage.integration.enabled": "true",
      "openlineage.integration.config.file.path": "/kafka/openlineage.yml",
      "openlineage.integration.job.namespace": "cdc-engine-lineage.cdc",
      "openlineage.integration.job.description": "MariaDB CDC source connector",
      "openlineage.integration.job.tags": "env=dev,team=data-engineering,app=indonesian-greeting-bot",
      "openlineage.integration.job.owners": "Data Platform=maintainer",
      transforms: "openlineage,unwrap",
      "transforms.openlineage.type": "io.debezium.transforms.openlineage.OpenLineage",
      "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
      "transforms.unwrap.drop.tombstones": "false",
      "transforms.unwrap.delete.handling.mode": "rewrite",
      "schema.history.internal.kafka.bootstrap.servers": "kafka:9093",
      "schema.history.internal.kafka.topic": "schema-changes.mariadb_cdc",
      "database.server.id": "184055",
    },
    essentialFields: [
      ...sharedSourceCoreFields,
      { key: "tasks.max", label: "Jumlah Tasks Maksimal", required: true },
      { key: "database.include.list", label: "Database Include List", required: true },
      {
        key: "snapshot.mode",
        label: "Snapshot Mode",
        required: true,
        type: "select",
        options: snapshotModeOptions,
      },
      {
        key: "schema.history.internal.kafka.bootstrap.servers",
        label: "Schema History Kafka Bootstrap Servers",
        required: true,
      },
      {
        key: "schema.history.internal.kafka.topic",
        label: "Schema History Kafka Topic",
        required: true,
      },
    ],
    optionalFields: [
      { key: "openlineage.integration.enabled", label: "OpenLineage Integration Enabled", required: false },
      { key: "openlineage.integration.config.file.path", label: "OpenLineage Config File Path", required: false },
      { key: "openlineage.integration.job.namespace", label: "OpenLineage Job Namespace", required: false },
      { key: "openlineage.integration.job.description", label: "OpenLineage Job Description", required: false },
      { key: "openlineage.integration.job.tags", label: "OpenLineage Job Tags", required: false },
      { key: "openlineage.integration.job.owners", label: "OpenLineage Job Owners", required: false },
      { key: "transforms", label: "Transforms", required: false },
      { key: "transforms.openlineage.type", label: "Transforms OpenLineage Type", required: false },
      { key: "transforms.unwrap.type", label: "Transforms Unwrap Type", required: false },
      {
        key: "transforms.unwrap.drop.tombstones",
        label: "Transforms Drop Tombstones",
        required: false,
      },
      {
        key: "transforms.unwrap.delete.handling.mode",
        label: "Transforms Delete Handling",
        required: false,
      },
      { key: "database.server.id", label: "Database Server ID", required: false },
    ],
  },
  mssql: {
    defaults: {
      name: "mssql-source-connector-v2",
      "connector.class": "io.debezium.connector.sqlserver.SqlServerConnector",
      "database.encrypt": "false",
      "database.hostname": "76.13.198.32",
      "database.names": "TestDatabase",
      "database.port": "11433",
      "database.user": "SA",
      "database.password": "MyStrongPassword123!",
      "table.include.list": "dbo.orders_v2",
      "database.history.kafka.bootstrap.servers": "kafka:9093",
      "database.history.kafka.topic": "schema-changes.inventory",
      "include.schema.changes": "false",
      "topic.prefix": "samplev2",
      "snapshot.isolation.mode": "read_committed",
      "snapshot.mode": "initial",
      "tasks.max": "1",
      "openlineage.integration.enabled": "true",
      "openlineage.integration.config.file.path": "/kafka/openlineage.yml",
      "openlineage.integration.job.namespace": "cdc-engine-lineage.cdc",
      "openlineage.integration.job.description": "SQL Server CDC source connector",
      "openlineage.integration.job.tags": "env=dev,team=data-engineering,app=indonesian-greeting-bot",
      "openlineage.integration.job.owners": "Data Platform=maintainer",
      transforms: "openlineage",
      "transforms.openlineage.type": "io.debezium.transforms.openlineage.OpenLineage",
      "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
      "transforms.unwrap.drop.tombstones": "false",
      "transforms.unwrap.delete.handling.mode": "rewrite",
      "key.converter": "org.apache.kafka.connect.json.JsonConverter",
      "key.converter.schemas.enable": "true",
      "schema.history.internal.consumer.bootstrap.servers": "kafka:9093",
      "schema.history.internal.kafka.bootstrap.servers": "kafka:9093",
      "schema.history.internal.kafka.topic": "samplev2.debezium-schema-history",
      "schema.history.internal.producer.bootstrap.servers": "kafka:9093",
      "time.precision.mode": "connect",
      "timestamp.handling.mode": "string",
      "tombstones.on.delete": "false",
      "value.converter": "org.apache.kafka.connect.json.JsonConverter",
      "value.converter.schemas.enable": "true",
    },
    essentialFields: [
      ...sharedSourceCoreFields,
      { key: "database.names", label: "Database Names", required: true },
      {
        key: "database.history.kafka.bootstrap.servers",
        label: "Database History Kafka Bootstrap Servers",
        required: true,
      },
      { key: "database.history.kafka.topic", label: "Database History Kafka Topic", required: true },
      { key: "include.schema.changes", label: "Include Schema Changes", required: true },
      { key: "database.encrypt", label: "Database Encrypt", required: true },
      { key: "snapshot.isolation.mode", label: "Snapshot Isolation Mode", required: true },
      {
        key: "snapshot.mode",
        label: "Snapshot Mode",
        required: true,
        type: "select",
        options: snapshotModeOptions,
      },
    ],
    optionalFields: [
      { key: "tasks.max", label: "Jumlah Tasks Maksimal", required: false },
      { key: "openlineage.integration.enabled", label: "OpenLineage Integration Enabled", required: false },
      { key: "openlineage.integration.config.file.path", label: "OpenLineage Config File Path", required: false },
      { key: "openlineage.integration.job.namespace", label: "OpenLineage Job Namespace", required: false },
      { key: "openlineage.integration.job.description", label: "OpenLineage Job Description", required: false },
      { key: "openlineage.integration.job.tags", label: "OpenLineage Job Tags", required: false },
      { key: "openlineage.integration.job.owners", label: "OpenLineage Job Owners", required: false },
      { key: "transforms", label: "Transforms", required: false },
      { key: "transforms.openlineage.type", label: "Transforms OpenLineage Type", required: false },
      { key: "transforms.unwrap.type", label: "Transforms Unwrap Type", required: false },
      {
        key: "transforms.unwrap.drop.tombstones",
        label: "Transforms Drop Tombstones",
        required: false,
      },
      {
        key: "transforms.unwrap.delete.handling.mode",
        label: "Transforms Delete Handling",
        required: false,
      },
      { key: "key.converter", label: "Key Converter", required: false },
      { key: "key.converter.schemas.enable", label: "Key Converter Schemas Enable", required: false },
      {
        key: "schema.history.internal.consumer.bootstrap.servers",
        label: "Schema History Consumer Bootstrap Servers",
        required: false,
      },
      {
        key: "schema.history.internal.kafka.bootstrap.servers",
        label: "Schema History Kafka Bootstrap Servers",
        required: false,
      },
      { key: "schema.history.internal.kafka.topic", label: "Schema History Kafka Topic", required: false },
      {
        key: "schema.history.internal.producer.bootstrap.servers",
        label: "Schema History Producer Bootstrap Servers",
        required: false,
      },
      { key: "time.precision.mode", label: "Time Precision Mode", required: false },
      { key: "timestamp.handling.mode", label: "Timestamp Handling Mode", required: false },
      { key: "tombstones.on.delete", label: "Tombstones On Delete", required: false },
      { key: "value.converter", label: "Value Converter", required: false },
      { key: "value.converter.schemas.enable", label: "Value Converter Schemas Enable", required: false },
    ],
  },
  oracle: {
    defaults: {
      name: "oracle-source-connector",
      "connector.class": "io.debezium.connector.oracle.OracleConnector",
      "tasks.max": "1",
      "database.hostname": "76.13.198.32",
      "database.port": "1521",
      "database.user": "C##DBZ",
      "database.password": "StrongPass123",
      "database.dbname": "XE",
      "database.pdb.name": "XEPDB1",
      "topic.prefix": "orc",
      "schema.include.list": "ORACLECDC",
      "table.include.list": "ORACLECDC.ORDERS",
      "snapshot.mode": "initial",
      "openlineage.integration.enabled": "true",
      "openlineage.integration.config.file.path": "/kafka/openlineage.yml",
      "openlineage.integration.job.namespace": "cdc-engine-lineage.cdc",
      "openlineage.integration.job.description": "Oracle CDC source connector",
      "openlineage.integration.job.tags": "env=dev,team=data-engineering,app=indonesian-greeting-bot",
      "openlineage.integration.job.owners": "Data Platform=maintainer",
      transforms: "openlineage,unwrap",
      "transforms.openlineage.type": "io.debezium.transforms.openlineage.OpenLineage",
      "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
      "transforms.unwrap.drop.tombstones": "false",
      "transforms.unwrap.delete.handling.mode": "rewrite",
      "schema.history.internal.kafka.bootstrap.servers": "kafka:9093",
      "schema.history.internal.kafka.topic": "schema-changes.oraclecdc",
      "decimal.handling.mode": "double",
    },
    essentialFields: [
      ...sharedSourceCoreFields,
      { key: "tasks.max", label: "Jumlah Tasks Maksimal", required: true },
      { key: "database.dbname", label: "Database CDB Name", required: true },
      { key: "database.pdb.name", label: "Database PDB Name", required: true },
      { key: "schema.include.list", label: "Schema Include List", required: true },
      {
        key: "snapshot.mode",
        label: "Snapshot Mode",
        required: true,
        type: "select",
        options: snapshotModeOptions,
      },
      {
        key: "schema.history.internal.kafka.bootstrap.servers",
        label: "Schema History Kafka Bootstrap Servers",
        required: true,
      },
      {
        key: "schema.history.internal.kafka.topic",
        label: "Schema History Kafka Topic",
        required: true,
      },
    ],
    optionalFields: [
      { key: "openlineage.integration.enabled", label: "OpenLineage Integration Enabled", required: false },
      { key: "openlineage.integration.config.file.path", label: "OpenLineage Config File Path", required: false },
      { key: "openlineage.integration.job.namespace", label: "OpenLineage Job Namespace", required: false },
      { key: "openlineage.integration.job.description", label: "OpenLineage Job Description", required: false },
      { key: "openlineage.integration.job.tags", label: "OpenLineage Job Tags", required: false },
      { key: "openlineage.integration.job.owners", label: "OpenLineage Job Owners", required: false },
      { key: "transforms", label: "Transforms", required: false },
      { key: "transforms.openlineage.type", label: "Transforms OpenLineage Type", required: false },
      { key: "transforms.unwrap.type", label: "Transforms Unwrap Type", required: false },
      {
        key: "transforms.unwrap.drop.tombstones",
        label: "Transforms Drop Tombstones",
        required: false,
      },
      {
        key: "transforms.unwrap.delete.handling.mode",
        label: "Transforms Delete Handling",
        required: false,
      },
      { key: "decimal.handling.mode", label: "Decimal Handling Mode", required: false },
    ],
  },
};

const sharedSinkEssentialFields: FieldDefinition[] = [
  { key: "name", label: "Nama Connector", required: true },
  { key: "connector.class", label: "Jenis Connector", required: true },
  { key: "tasks.max", label: "Jumlah Tasks Maksimal", required: true },
  { key: "topics", label: "Topik Kafka", required: true },
  { key: "connection.url", label: "Connection URL", required: true },
  { key: "connection.username", label: "Username Database", required: true },
  { key: "connection.password", label: "Password Database", required: true, type: "password" },
  { key: "insert.mode", label: "Mode Insert", required: true },
  { key: "delete.enabled", label: "Delete Enabled", required: true },
  { key: "primary.key.mode", label: "Primary Key Mode", required: true },
  { key: "primary.key.fields", label: "Primary Key Fields", required: true },
  {
    key: "schema.evolution",
    label: "Schema Evolution",
    required: true,
    type: "select",
    options: schemaEvolutionOptions,
  },
  { key: "table.name.format", label: "Table Name Format", required: true },
];

const sinkSchemas: Record<DbType, FormSchema> = {
  postgres: {
    defaults: {
      name: "postgres-sink-connector",
      "connector.class": "io.debezium.connector.jdbc.JdbcSinkConnector",
      "tasks.max": "1",
      topics: "dbz.cdc_source.orders",
      "connection.url": "jdbc:postgresql://76.13.198.32:5433/test_cdc_sink",
      "connection.username": "postgres",
      "connection.password": "postgres",
      "openlineage.integration.enabled": "true",
      "openlineage.integration.config.file.path": "/kafka/openlineage.yml",
      "openlineage.integration.job.namespace": "cdc-engine-lineage.cdc",
      "openlineage.integration.job.description": "PostgreSQL JDBC sink connector",
      "openlineage.integration.job.tags": "env=dev,team=data-engineering,app=indonesian-greeting-bot",
      "openlineage.integration.job.owners": "Data Platform=maintainer",
      "openlineage.integration.dataset.kafka.bootstrap.servers": "kafka:9093",
      "insert.mode": "upsert",
      "delete.enabled": "true",
      "primary.key.mode": "record_key",
      "primary.key.fields": "id",
      "schema.evolution": "basic",
      "table.name.format": "orders_add_column",
      "batch.size": "3000",
    },
    essentialFields: sharedSinkEssentialFields,
    optionalFields: [
      { key: "openlineage.integration.enabled", label: "OpenLineage Integration Enabled", required: false },
      { key: "openlineage.integration.config.file.path", label: "OpenLineage Config File Path", required: false },
      { key: "openlineage.integration.job.namespace", label: "OpenLineage Job Namespace", required: false },
      { key: "openlineage.integration.job.description", label: "OpenLineage Job Description", required: false },
      { key: "openlineage.integration.job.tags", label: "OpenLineage Job Tags", required: false },
      { key: "openlineage.integration.job.owners", label: "OpenLineage Job Owners", required: false },
      {
        key: "openlineage.integration.dataset.kafka.bootstrap.servers",
        label: "OpenLineage Dataset Kafka Bootstrap Servers",
        required: false,
      },
      { key: "batch.size", label: "Batch Size", required: false },
    ],
  },
  mysql: {
    defaults: {
      name: "mysql-sink-connector",
      "connector.class": "io.debezium.connector.jdbc.JdbcSinkConnector",
      "tasks.max": "1",
      topics: "samplev2.TestDatabase.dbo.orders_v2",
      "connection.url": "jdbc:mysql://76.13.198.32:3306/test_cdc_sink_mysql?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&tcpKeepAlive=true&connectTimeout=10000&socketTimeout=60000&autoReconnect=true",
      "connection.driver": "com.mysql.cj.jdbc.Driver",
      "connection.username": "dbuser",
      "connection.password": "dbpassword",
      "hibernate.dialect": "org.hibernate.dialect.MySQLDialect",
      "hibernate.c3p0.min_size": "1",
      "hibernate.c3p0.max_size": "5",
      "hibernate.c3p0.timeout": "300",
      "hibernate.c3p0.idle_test_period": "60",
      "hibernate.c3p0.preferredTestQuery": "SELECT 1",
      "hibernate.c3p0.testConnectionOnCheckout": "true",
      "openlineage.integration.enabled": "true",
      "openlineage.integration.config.file.path": "/kafka/openlineage.yml",
      "openlineage.integration.job.namespace": "cdc-engine-lineage.cdc",
      "openlineage.integration.job.description": "MySQL JDBC sink connector",
      "openlineage.integration.job.tags": "env=dev,team=data-engineering,app=indonesian-greeting-bot",
      "openlineage.integration.job.owners": "Data Platform=maintainer",
      "openlineage.integration.dataset.kafka.bootstrap.servers": "kafka:9093",
      "insert.mode": "upsert",
      "delete.enabled": "true",
      "primary.key.mode": "record_key",
      "primary.key.fields": "id",
      "schema.evolution": "basic",
      "table.name.format": "orders",
      "batch.size": "3000",
    },
    essentialFields: [
      ...sharedSinkEssentialFields,
      { key: "connection.driver", label: "Connection Driver", required: true },
      { key: "hibernate.dialect", label: "Hibernate Dialect", required: true },
    ],
    optionalFields: [
      { key: "hibernate.c3p0.min_size", label: "Hibernate C3P0 Min Size", required: false },
      { key: "hibernate.c3p0.max_size", label: "Hibernate C3P0 Max Size", required: false },
      { key: "hibernate.c3p0.timeout", label: "Hibernate C3P0 Timeout", required: false },
      {
        key: "hibernate.c3p0.idle_test_period",
        label: "Hibernate C3P0 Idle Test Period",
        required: false,
      },
      {
        key: "hibernate.c3p0.preferredTestQuery",
        label: "Hibernate C3P0 Preferred Test Query",
        required: false,
      },
      {
        key: "hibernate.c3p0.testConnectionOnCheckout",
        label: "Hibernate C3P0 Test Connection On Checkout",
        required: false,
      },
      { key: "openlineage.integration.enabled", label: "OpenLineage Integration Enabled", required: false },
      { key: "openlineage.integration.config.file.path", label: "OpenLineage Config File Path", required: false },
      { key: "openlineage.integration.job.namespace", label: "OpenLineage Job Namespace", required: false },
      { key: "openlineage.integration.job.description", label: "OpenLineage Job Description", required: false },
      { key: "openlineage.integration.job.tags", label: "OpenLineage Job Tags", required: false },
      { key: "openlineage.integration.job.owners", label: "OpenLineage Job Owners", required: false },
      {
        key: "openlineage.integration.dataset.kafka.bootstrap.servers",
        label: "OpenLineage Dataset Kafka Bootstrap Servers",
        required: false,
      },
      { key: "batch.size", label: "Batch Size", required: false },
    ],
  },
  mariadb: {
    defaults: {
      name: "mariadb-sink-connector",
      "connector.class": "io.debezium.connector.jdbc.JdbcSinkConnector",
      "tasks.max": "1",
      topics: "orc.ORACLECDC.ORDERS",
      "connection.url": "jdbc:mariadb://76.13.198.32:3307/mariadb_cdc?tcpKeepAlive=true&connectTimeout=10000&socketTimeout=60000&autoReconnect=true",
      "connection.driver": "org.mariadb.jdbc.Driver",
      "connection.username": "cdc_user",
      "connection.password": "cdc_password",
      "hibernate.dialect": "org.hibernate.dialect.MariaDBDialect",
      "hibernate.c3p0.min_size": "1",
      "hibernate.c3p0.max_size": "5",
      "hibernate.c3p0.timeout": "300",
      "hibernate.c3p0.idle_test_period": "60",
      "hibernate.c3p0.preferredTestQuery": "SELECT 1",
      "hibernate.c3p0.testConnectionOnCheckout": "true",
      "openlineage.integration.enabled": "true",
      "openlineage.integration.config.file.path": "/kafka/openlineage.yml",
      "openlineage.integration.job.namespace": "cdc-engine-lineage.cdc",
      "openlineage.integration.job.description": "MariaDB JDBC sink connector",
      "openlineage.integration.job.tags": "env=dev,team=data-engineering,app=indonesian-greeting-bot",
      "openlineage.integration.job.owners": "Data Platform=maintainer",
      "openlineage.integration.dataset.kafka.bootstrap.servers": "kafka:9093",
      "insert.mode": "upsert",
      "delete.enabled": "true",
      "primary.key.mode": "record_key",
      "primary.key.fields": "ID",
      "schema.evolution": "basic",
      "table.name.format": "orders",
      "batch.size": "3000",
    },
    essentialFields: [
      ...sharedSinkEssentialFields,
      { key: "connection.driver", label: "Connection Driver", required: true },
      { key: "hibernate.dialect", label: "Hibernate Dialect", required: true },
    ],
    optionalFields: [
      { key: "openlineage.integration.enabled", label: "OpenLineage Integration Enabled", required: false },
      { key: "openlineage.integration.config.file.path", label: "OpenLineage Config File Path", required: false },
      { key: "openlineage.integration.job.namespace", label: "OpenLineage Job Namespace", required: false },
      { key: "openlineage.integration.job.description", label: "OpenLineage Job Description", required: false },
      { key: "openlineage.integration.job.tags", label: "OpenLineage Job Tags", required: false },
      { key: "openlineage.integration.job.owners", label: "OpenLineage Job Owners", required: false },
      {
        key: "openlineage.integration.dataset.kafka.bootstrap.servers",
        label: "OpenLineage Dataset Kafka Bootstrap Servers",
        required: false,
      },
      { key: "hibernate.c3p0.min_size", label: "Hibernate C3P0 Min Size", required: false },
      { key: "hibernate.c3p0.max_size", label: "Hibernate C3P0 Max Size", required: false },
      { key: "hibernate.c3p0.timeout", label: "Hibernate C3P0 Timeout", required: false },
      {
        key: "hibernate.c3p0.idle_test_period",
        label: "Hibernate C3P0 Idle Test Period",
        required: false,
      },
      {
        key: "hibernate.c3p0.preferredTestQuery",
        label: "Hibernate C3P0 Preferred Test Query",
        required: false,
      },
      {
        key: "hibernate.c3p0.testConnectionOnCheckout",
        label: "Hibernate C3P0 Test Connection On Checkout",
        required: false,
      },
      { key: "batch.size", label: "Batch Size", required: false },
    ],
  },
  mssql: {
    defaults: {
      name: "mssql-sink-connector",
      "connector.class": "io.debezium.connector.jdbc.JdbcSinkConnector",
      "tasks.max": "1",
      topics: "orc.ORACLECDC.ORDERS",
      "connection.url": "jdbc:sqlserver://76.13.198.32:11433;databaseName=TestDatabase;encrypt=false;trustServerCertificate=true",
      "connection.username": "SA",
      "connection.password": "MyStrongPassword123!",
      "openlineage.integration.enabled": "true",
      "openlineage.integration.config.file.path": "/kafka/openlineage.yml",
      "openlineage.integration.job.namespace": "cdc-engine-lineage.cdc",
      "openlineage.integration.job.description": "SQL Server JDBC sink connector",
      "openlineage.integration.job.tags": "env=dev,team=data-engineering,app=indonesian-greeting-bot",
      "openlineage.integration.job.owners": "Data Platform=maintainer",
      "openlineage.integration.dataset.kafka.bootstrap.servers": "kafka:9093",
      "insert.mode": "upsert",
      "delete.enabled": "true",
      "primary.key.mode": "record_key",
      "primary.key.fields": "ID",
      "schema.evolution": "basic",
      "table.name.format": "dbo.orders",
      "batch.size": "3000",
    },
    essentialFields: sharedSinkEssentialFields,
    optionalFields: [
      { key: "openlineage.integration.enabled", label: "OpenLineage Integration Enabled", required: false },
      { key: "openlineage.integration.config.file.path", label: "OpenLineage Config File Path", required: false },
      { key: "openlineage.integration.job.namespace", label: "OpenLineage Job Namespace", required: false },
      { key: "openlineage.integration.job.description", label: "OpenLineage Job Description", required: false },
      { key: "openlineage.integration.job.tags", label: "OpenLineage Job Tags", required: false },
      { key: "openlineage.integration.job.owners", label: "OpenLineage Job Owners", required: false },
      {
        key: "openlineage.integration.dataset.kafka.bootstrap.servers",
        label: "OpenLineage Dataset Kafka Bootstrap Servers",
        required: false,
      },
      { key: "batch.size", label: "Batch Size", required: false },
    ],
  },
  oracle: {
    defaults: {
      name: "oracle-sink-connector",
      "connector.class": "io.debezium.connector.jdbc.JdbcSinkConnector",
      "tasks.max": "1",
      topics: "dbz.mariadb_cdc.orders",
      "connection.url": "jdbc:oracle:thin:@//76.13.198.32:1521/XEPDB1",
      "connection.driver": "oracle.jdbc.OracleDriver",
      "connection.username": "ORACLECDC",
      "connection.password": "YourPassword123",
      "hibernate.dialect": "org.hibernate.dialect.OracleDialect",
      "openlineage.integration.enabled": "true",
      "openlineage.integration.config.file.path": "/kafka/openlineage.yml",
      "openlineage.integration.job.namespace": "cdc-engine-lineage.cdc",
      "openlineage.integration.job.description": "Oracle JDBC sink connector",
      "openlineage.integration.job.tags": "env=dev,team=data-engineering,app=indonesian-greeting-bot",
      "openlineage.integration.job.owners": "Data Platform=maintainer",
      "openlineage.integration.dataset.kafka.bootstrap.servers": "kafka:9093",
      "insert.mode": "upsert",
      "delete.enabled": "true",
      "primary.key.mode": "record_key",
      "primary.key.fields": "ID",
      "schema.evolution": "basic",
      "table.name.format": "ORACLECDC.ORDERS",
      "batch.size": "3000",
    },
    essentialFields: [
      ...sharedSinkEssentialFields,
      { key: "connection.driver", label: "Connection Driver", required: true },
      { key: "hibernate.dialect", label: "Hibernate Dialect", required: true },
    ],
    optionalFields: [
      { key: "openlineage.integration.enabled", label: "OpenLineage Integration Enabled", required: false },
      { key: "openlineage.integration.config.file.path", label: "OpenLineage Config File Path", required: false },
      { key: "openlineage.integration.job.namespace", label: "OpenLineage Job Namespace", required: false },
      { key: "openlineage.integration.job.description", label: "OpenLineage Job Description", required: false },
      { key: "openlineage.integration.job.tags", label: "OpenLineage Job Tags", required: false },
      { key: "openlineage.integration.job.owners", label: "OpenLineage Job Owners", required: false },
      {
        key: "openlineage.integration.dataset.kafka.bootstrap.servers",
        label: "OpenLineage Dataset Kafka Bootstrap Servers",
        required: false,
      },
      { key: "batch.size", label: "Batch Size", required: false },
    ],
  },
  clickhouse: {
    defaults: {
      name: "clickhouse-sink-connector",
      "connector.class": "com.clickhouse.kafka.connect.ClickHouseSinkConnector",
      "tasks.max": "1",
      topics: "samplev2.TestDatabase.dbo.orders_v2",
      topic2TableMap: "samplev2.TestDatabase.dbo.orders_v2=orders_cdc_final",
      "clickhouse.table.name.format": "orders_cdc_final",
      hostname: "76.13.198.32",
      port: "8123",
      ssl: "false",
      database: "clickhouse_cdc",
      username: "cdc_user",
      password: "strong_password",
      "openlineage.integration.enabled": "true",
      "openlineage.integration.config.file.path": "/kafka/openlineage.yml",
      "openlineage.integration.job.namespace": "cdc-engine-lineage.cdc",
      "openlineage.integration.job.description": "ClickHouse sink connector",
      "openlineage.integration.job.tags": "env=dev,team=data-engineering,app=indonesian-greeting-bot",
      "openlineage.integration.job.owners": "Data Platform=maintainer",
      "openlineage.integration.dataset.kafka.bootstrap.servers": "kafka:9093",
      exactlyOnce: "false",
      "errors.retry.timeout": "60",
      "consumer.override.auto.offset.reset": "earliest",
      "consumer.override.max.poll.records": "16384",
      ignorePartitionsWhenBatching: "true",
      "key.converter": "org.apache.kafka.connect.json.JsonConverter",
      "key.converter.schemas.enable": "true",
      "value.converter": "org.apache.kafka.connect.json.JsonConverter",
      "value.converter.schemas.enable": "true",
      transforms: "unwrap,rename",
      "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
      "transforms.unwrap.drop.tombstones": "true",
      "transforms.unwrap.delete.tombstone.handling.mode": "rewrite",
      "transforms.unwrap.delete.handling.mode": "rewrite",
      "transforms.unwrap.add.fields": "op",
      "transforms.unwrap.add.fields.prefix": "",
      "transforms.rename.type": "org.apache.kafka.connect.transforms.ReplaceField$Value",
      "transforms.rename.renames": "op:action_code",
      "transforms.rename.blacklist": "__deleted",
      clickhouseSettings: "async_insert=0,wait_for_async_insert=0",
    },
    essentialFields: [
      { key: "name", label: "Nama Connector", required: true },
      { key: "connector.class", label: "Jenis Connector", required: true },
      { key: "tasks.max", label: "Jumlah Tasks Maksimal", required: true },
      { key: "topics", label: "Topik Kafka", required: true },
      { key: "topic2TableMap", label: "Topic to Table Map", required: true },
      { key: "clickhouse.table.name.format", label: "ClickHouse Table Name Format", required: true },
      { key: "hostname", label: "ClickHouse Hostname", required: true },
      { key: "port", label: "ClickHouse HTTP Port", required: true },
      { key: "ssl", label: "Use SSL", required: true },
      { key: "database", label: "Database Name", required: true },
      { key: "username", label: "Username", required: true },
      { key: "password", label: "Password", required: true, type: "password" },
    ],
    optionalFields: [
      { key: "openlineage.integration.enabled", label: "OpenLineage Integration Enabled", required: false },
      { key: "openlineage.integration.config.file.path", label: "OpenLineage Config File Path", required: false },
      { key: "openlineage.integration.job.namespace", label: "OpenLineage Job Namespace", required: false },
      { key: "openlineage.integration.job.description", label: "OpenLineage Job Description", required: false },
      { key: "openlineage.integration.job.tags", label: "OpenLineage Job Tags", required: false },
      { key: "openlineage.integration.job.owners", label: "OpenLineage Job Owners", required: false },
      {
        key: "openlineage.integration.dataset.kafka.bootstrap.servers",
        label: "OpenLineage Dataset Kafka Bootstrap Servers",
        required: false,
      },
      { key: "exactlyOnce", label: "Exactly Once", required: false },
      { key: "errors.retry.timeout", label: "Errors Retry Timeout", required: false },
      {
        key: "consumer.override.auto.offset.reset",
        label: "Consumer Auto Offset Reset",
        required: false,
      },
      {
        key: "consumer.override.max.poll.records",
        label: "Consumer Max Poll Records",
        required: false,
      },
      { key: "ignorePartitionsWhenBatching", label: "Ignore Partitions When Batching", required: false },
      { key: "key.converter", label: "Key Converter", required: false },
      { key: "key.converter.schemas.enable", label: "Key Converter Schemas Enable", required: false },
      { key: "value.converter", label: "Value Converter", required: false },
      { key: "value.converter.schemas.enable", label: "Value Converter Schemas Enable", required: false },
      { key: "transforms", label: "Transforms", required: false },
      { key: "transforms.unwrap.type", label: "Transforms Unwrap Type", required: false },
      {
        key: "transforms.unwrap.drop.tombstones",
        label: "Transforms Drop Tombstones",
        required: false,
      },
      {
        key: "transforms.unwrap.delete.tombstone.handling.mode",
        label: "Transforms Delete Tombstone Handling",
        required: false,
      },
      {
        key: "transforms.unwrap.delete.handling.mode",
        label: "Transforms Delete Handling",
        required: false,
      },
      { key: "transforms.unwrap.add.fields", label: "Transforms Add Fields", required: false },
      {
        key: "transforms.unwrap.add.fields.prefix",
        label: "Transforms Add Fields Prefix",
        required: false,
      },
      { key: "transforms.rename.type", label: "Transforms Rename Type", required: false },
      { key: "transforms.rename.renames", label: "Transforms Rename Rules", required: false },
      { key: "transforms.rename.blacklist", label: "Transforms Rename Blacklist", required: false },
      { key: "transforms.rename.exclude", label: "Transforms Rename Exclude", required: false },
      { key: "clickhouseSettings", label: "ClickHouse Settings", required: false },
    ],
  },
};

const sourceConditionalRequired: Record<SourceDbType, { trigger: string; fields: string[] }[]> = {
  postgres: [
    {
      trigger: "transforms",
      fields: [
        "transforms.openlineage.type",
        "transforms.unwrap.type",
        "transforms.unwrap.drop.tombstones",
        "transforms.unwrap.delete.handling.mode",
      ],
    },
    {
      trigger: "snapshot.mode",
      fields: ["snapshot.include.collection.list", "snapshot.fetch.size"],
    },
  ],
  mysql: [
    {
      trigger: "transforms",
      fields: [
        "transforms.openlineage.type",
        "transforms.unwrap.type",
        "transforms.unwrap.drop.tombstones",
        "transforms.unwrap.delete.handling.mode",
      ],
    },
  ],
  mariadb: [
    {
      trigger: "transforms",
      fields: [
        "transforms.openlineage.type",
        "transforms.unwrap.type",
        "transforms.unwrap.drop.tombstones",
        "transforms.unwrap.delete.handling.mode",
      ],
    },
  ],
  mssql: [
    {
      trigger: "transforms",
      fields: [
        "transforms.openlineage.type",
        "transforms.unwrap.type",
        "transforms.unwrap.drop.tombstones",
        "transforms.unwrap.delete.handling.mode",
      ],
    },
  ],
  oracle: [
    {
      trigger: "transforms",
      fields: [
        "transforms.openlineage.type",
        "transforms.unwrap.type",
        "transforms.unwrap.drop.tombstones",
        "transforms.unwrap.delete.handling.mode",
      ],
    },
  ],
};

const detectDbType = (side: "source" | "sink", values?: Record<string, string>): DbType => {
  const connectorClass = (values?.["connector.class"] || "").toLowerCase();
  const connectionUrl = (values?.["connection.url"] || "").toLowerCase();
  const driver = (values?.["connection.driver"] || "").toLowerCase();
  const dialect = (values?.["hibernate.dialect"] || "").toLowerCase();
  const clickhouseTable = (values?.["clickhouse.table.name.format"] || "").toLowerCase();

  if (
    connectorClass.includes("clickhouse") ||
    connectionUrl.includes("clickhouse") ||
    clickhouseTable !== ""
  ) {
    return "clickhouse";
  }
  if (connectorClass.includes("oracle") || connectionUrl.includes("oracle") || driver.includes("oracle")) {
    return "oracle";
  }
  if (connectionUrl.includes("mariadb") || driver.includes("mariadb") || dialect.includes("mariadb")) {
    return "mariadb";
  }
  if (connectorClass.includes("sqlserver") || connectionUrl.includes("sqlserver")) return "mssql";
  if (
    connectorClass.includes("mysql") ||
    connectionUrl.includes("mysql") ||
    driver.includes("mysql") ||
    dialect.includes("mysql")
  ) {
    return "mysql";
  }
  if (connectorClass.includes("postgres") || connectionUrl.includes("postgresql")) return "postgres";
  return side === "source" ? "mysql" : "postgres";
};

const shouldUseDefaultValue = (field: FieldDefinition, isOptionalField: boolean) => {
  if (isOptionalField) {
    return true;
  }

  return field.key === "connector.class" || field.key === "tasks.max";
};

export function ConfigurationForm({
  side,
  onSuccess,
  mode = "add",
  connectorName,
  initialValues,
}: ConfigurationFormProps) {
  const isSource = side === "source";
  const availableOptions = isSource ? sourceDbTypeOptions : sinkDbTypeOptions;

  const getSchema = (dbType: DbType): FormSchema => {
    if (isSource) {
      const sourceType = dbType === "clickhouse" ? "mysql" : dbType;
      return sourceSchemas[sourceType as SourceDbType];
    }
    return sinkSchemas[dbType];
  };

  const initialDbType = useMemo(
    () => {
      const detected = detectDbType(side, initialValues);
      if (isSource && detected === "clickhouse") {
        return "mysql" as DbType;
      }
      return detected;
    },
    [side, initialValues, isSource]
  );
  const [selectedDbType, setSelectedDbType] = useState<DbType>(initialDbType);

  const allKnownFieldKeys = useMemo(() => {
    const keys = new Set<string>(["name"]);
    const schemaValues = isSource ? Object.values(sourceSchemas) : Object.values(sinkSchemas);

    schemaValues.forEach((schema) => {
      Object.keys(schema.defaults).forEach((key) => keys.add(key));
      schema.essentialFields.forEach((field) => keys.add(field.key));
      schema.optionalFields.forEach((field) => keys.add(field.key));
    });

    return keys;
  }, [isSource]);

  const buildConfig = (dbType: DbType, previousConfig?: Record<string, string>) => {
    const schema = getSchema(dbType);
    const fieldMap = new Map<string, { field: FieldDefinition; isOptionalField: boolean }>();

    schema.essentialFields.forEach((field) => {
      fieldMap.set(field.key, { field, isOptionalField: false });
    });

    schema.optionalFields.forEach((field) => {
      fieldMap.set(field.key, { field, isOptionalField: true });
    });

    const formFields = [...schema.essentialFields, ...schema.optionalFields];
    const keySet = new Set<string>([
      "name",
      ...Object.keys(schema.defaults),
      ...formFields.map((field) => field.key),
    ]);

    return Array.from(keySet).reduce<Record<string, string>>((acc, key) => {
      const previousValue = previousConfig?.[key];
      const initialValue = initialValues?.[key];
      const defaultValue = schema.defaults[key] ?? "";
      const fieldMeta = fieldMap.get(key);
      if (mode === "edit") {
        acc[key] = previousValue ?? initialValue ?? "";
      } else {
        const shouldApplyDefault = fieldMeta
          ? shouldUseDefaultValue(fieldMeta.field, fieldMeta.isOptionalField)
          : false;

        acc[key] = previousValue ?? (shouldApplyDefault ? defaultValue : "");
      }
      return acc;
    }, {});
  };

  const [config, setConfig] = useState<Record<string, string>>(() => buildConfig(initialDbType));
  const [isSubmitting, setIsSubmitting] = useState(false);
  const [isOptionalOpen, setIsOptionalOpen] = useState(false);

  useEffect(() => {
    setSelectedDbType(initialDbType);
    setConfig(buildConfig(initialDbType));
  }, [initialDbType]);

  const selectedSchema = getSchema(selectedDbType);
  const defaults = selectedSchema.defaults;
  const essentialFields = selectedSchema.essentialFields;
  const optionalFields = selectedSchema.optionalFields;
  const allFormFields = useMemo(() => [...essentialFields, ...optionalFields], [
    essentialFields,
    optionalFields,
  ]);

  const preservedConfig = useMemo(() => {
    if (!initialValues) {
      return {} as Record<string, string>;
    }

    return Object.fromEntries(
      Object.entries(initialValues)
        .filter(([key, value]) => !allKnownFieldKeys.has(key) && `${value}`.trim() !== "")
        .map(([key, value]) => [key, `${value}`])
    );
  }, [allKnownFieldKeys, initialValues]);

  const handleChange = (key: string, value: string) => {
    setConfig((prev) => ({ ...prev, [key]: value }));
  };

  const handleDbTypeChange = (value: string) => {
    const nextType = value as DbType;
    setSelectedDbType(nextType);
    setConfig((prev) => {
      const nextConfig = buildConfig(nextType);
      nextConfig.name = prev.name || nextConfig.name;
      return nextConfig;
    });
  };

  const renderField = (field: FieldDefinition) => {
    const value = config[field.key] ?? "";
    const placeholder = defaults[field.key] || `Enter ${field.key}`;
    const hoverDoc =
      field.hoverDoc ||
      fieldHoverDocs[field.key] ||
      `Parameter konfigurasi ${isSource ? "source" : "sink"} untuk field ${field.key}.`;

    return (
      <div key={field.key}>
        {hoverDoc ? (
          <Tooltip>
            <TooltipTrigger asChild>
              <Label className="text-xs font-medium text-muted-foreground font-mono decoration-dotted underline-offset-4 hover:underline">
                {field.label}
                {field.required ? " *" : ""}
              </Label>
            </TooltipTrigger>
            <TooltipContent side="top" align="start" className="max-w-xs text-xs leading-5">
              {hoverDoc}
            </TooltipContent>
          </Tooltip>
        ) : (
          <Label className="text-xs font-medium text-muted-foreground font-mono">
            {field.label}
            {field.required ? " *" : ""}
          </Label>
        )}
        {field.type === "select" ? (
          <Select value={value} onValueChange={(newValue) => handleChange(field.key, newValue)}>
            <SelectTrigger className="mt-1 bg-background font-mono text-sm">
              <SelectValue placeholder={placeholder} />
            </SelectTrigger>
            <SelectContent>
              {field.options?.map((option) => (
                <SelectItem key={`${field.key}-${option.value}`} value={option.value}>
                  {option.label}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        ) : (
          <Input
            type={field.type ?? "text"}
            className="mt-1 bg-background font-mono text-sm"
            value={value}
            onChange={(e) => handleChange(field.key, e.target.value)}
            placeholder={placeholder}
            disabled={mode === "edit" && field.key === "name"}
          />
        )}
        {field.helperText ? (
          <p className="mt-1 text-[11px] text-muted-foreground">{field.helperText}</p>
        ) : null}
      </div>
    );
  };

  const handleSubmit = async () => {
    const missingField = essentialFields.find(
      (field) => !(config[field.key] || "").trim()
    );

    if (missingField) {
      toast.error(`Field wajib belum diisi: ${missingField.label}`);
      return;
    }

    if (isSource) {
      const rules = sourceConditionalRequired[selectedDbType as SourceDbType] || [];

      for (const rule of rules) {
        const triggerValue = (config[rule.trigger] || "").trim();
        if (!triggerValue) continue;

        const transformList = triggerValue
          .split(",")
          .map((item) => item.trim().toLowerCase())
          .filter(Boolean);

        const requiredDepFields = rule.fields.filter((key) => {
          if (key === "transforms.openlineage.type") {
            return transformList.includes("openlineage");
          }
          if (key.startsWith("transforms.unwrap.")) {
            return transformList.includes("unwrap");
          }
          return true;
        });

        const missingDep = requiredDepFields.find((key) => !(config[key] || "").trim());
        if (missingDep) {
          toast.error(`Field terkait ${rule.trigger} wajib diisi: ${missingDep}`);
          return;
        }
      }
    }

    const connectorNameFromForm = config.name.trim();
    const targetConnectorName =
      mode === "edit"
        ? (connectorName || connectorNameFromForm).trim()
        : connectorNameFromForm;

    if (mode === "edit" && !targetConnectorName) {
      toast.error("Nama connector untuk edit tidak valid");
      return;
    }

    const payload = {
      name: targetConnectorName,
      config: Object.fromEntries(
        [...Object.entries(preservedConfig), ...Object.entries(config)].filter(
          ([key, value]) => key !== "name" && value.trim() !== ""
        )
      ),
    };

    try {
      setIsSubmitting(true);
      const requestConfig =
        mode === "edit"
          ? {
            url: apiUrl(`/connectors/${encodeURIComponent(targetConnectorName)}/config`),
            method: "PUT",
            body: JSON.stringify({ config: payload.config }),
          }
          : {
            url: apiUrl("/connectors"),
            method: "POST",
            body: JSON.stringify(payload),
          };

      const response = await fetch(requestConfig.url, {
        method: requestConfig.method,
        headers: {
          "Content-Type": "application/json",
        },
        body: requestConfig.body,
      });

      if (!response.ok) {
        const errorData = await response.json().catch(() => null);
        const errorMessage =
          errorData?.detail?.message ||
          errorData?.detail ||
          (mode === "edit"
            ? "Gagal memperbarui connector"
            : "Gagal menambahkan connector");
        throw new Error(
          typeof errorMessage === "string"
            ? errorMessage
            : JSON.stringify(errorMessage)
        );
      }

      toast.success(
        mode === "edit"
          ? `Connector ${targetConnectorName} berhasil diperbarui`
          : `Connector ${targetConnectorName} berhasil ditambahkan`
      );
      onSuccess?.();
    } catch (error) {
      const message = error instanceof Error ? error.message : "Unknown error";
      toast.error(
        mode === "edit"
          ? `Gagal memperbarui connector: ${message}`
          : `Gagal menambahkan connector: ${message}`
      );
    } finally {
      setIsSubmitting(false);
    }
  };

  return (
    <div className="rounded-lg border border-border bg-card p-5">
      <div className="mb-4 flex items-center gap-2">
        <div className={`flex h-8 w-8 items-center justify-center rounded-md ${isSource ? "bg-primary/10 text-primary" : "bg-accent/10 text-accent"}`}>
          <Settings className="h-4 w-4" />
        </div>
        <div>
          <h3 className="font-semibold text-foreground">
            {mode === "edit" ? "Edit" : "Add"} {isSource ? "Source" : "Sink"} Configuration
          </h3>
          <p className="text-xs text-muted-foreground">
            {isSource ? "Konfigurasi Debezium connector" : "Konfigurasi JDBC sink connector"}
          </p>
        </div>
      </div>

      <ScrollArea className="h-[420px] pr-3">
        <div className="space-y-3">
          <div>
            <Tooltip>
              <TooltipTrigger asChild>
                <Label className="text-xs font-medium text-muted-foreground decoration-dotted underline-offset-4 hover:underline">
                  Tipe Database
                </Label>
              </TooltipTrigger>
              <TooltipContent side="top" align="start" className="max-w-xs text-xs leading-5">
                Menentukan template field dan default konfigurasi connector sesuai engine database.
              </TooltipContent>
            </Tooltip>
            <Select value={selectedDbType} onValueChange={handleDbTypeChange}>
              <SelectTrigger className="mt-1 bg-background">
                <SelectValue placeholder="Pilih tipe database" />
              </SelectTrigger>
              <SelectContent>
                {availableOptions.map((option) => (
                  <SelectItem key={option.value} value={option.value}>
                    <DatabaseTypeLabel type={option.label} />
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>

          {essentialFields.map(renderField)}

          <Collapsible open={isOptionalOpen} onOpenChange={setIsOptionalOpen}>
            <CollapsibleTrigger asChild>
              <Button
                type="button"
                variant="outline"
                className="w-full justify-between font-medium"
              >
                Field Tambahan (Opsional)
                <ChevronDown
                  className={`h-4 w-4 transition-transform ${isOptionalOpen ? "rotate-180" : ""}`}
                />
              </Button>
            </CollapsibleTrigger>
            <CollapsibleContent className="space-y-3 pt-3">
              {optionalFields.map(renderField)}
            </CollapsibleContent>
          </Collapsible>
        </div>
      </ScrollArea>

      <Button className="mt-4 w-full" onClick={handleSubmit} disabled={isSubmitting}>
        <Send className="mr-2 h-4 w-4" />
        {isSubmitting
          ? mode === "edit"
            ? "Saving..."
            : "Applying..."
          : mode === "edit"
            ? "Save Configuration"
            : "Apply Configuration"}
      </Button>
    </div>
  );
}
