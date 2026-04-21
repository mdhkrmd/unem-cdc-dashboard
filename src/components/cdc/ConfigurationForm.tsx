import { type ReactNode, useEffect, useMemo, useState } from "react";
import { ChevronDown, Lock, Settings, Send, Unlock } from "lucide-react";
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
  variant?: "default" | "flat";
  onSuccess?: () => void;
  mode?: "add" | "edit";
  connectorName?: string;
  initialValues?: Record<string, string>;
  preferredDbType?: DbType;
  specialTemplate?: "generic" | "oracle-clickhouse";
  onSpecialTemplateChange?: (template: "generic" | "oracle-clickhouse") => void;
  specialTemplateConfig?: {
    enabledDbType: DbType;
    title: string;
    description: string;
    genericLabel: string;
    specialLabel: string;
  };
  embeddedSpecialForm?: ReactNode;
}

interface FieldDefinition {
  key: string;
  label: string;
  required: boolean;
  type?: "text" | "password" | "select";
  options?: { label: string; value: string }[];
  helperText?: string;
  hoverDoc?: string;
  placeholder?: string;
}

type DbType = "postgres" | "mysql" | "mssql" | "mariadb" | "oracle" | "clickhouse";
type SourceDbType = Exclude<DbType, "clickhouse">;

interface FormSchema {
  defaults: Record<string, string>;
  essentialFields: FieldDefinition[];
  optionalFields: FieldDefinition[];
}

const SINK_CONNECTION_HOST_KEY = "__connection.host";
const SINK_CONNECTION_PORT_KEY = "__connection.port";
const SINK_CONNECTION_DATABASE_KEY = "__connection.database";
const SINK_CONNECTION_SCHEMA_KEY = "__connection.schema";
const SINK_CONNECTION_EXTRA_KEY = "__connection.extra";
const CLICKHOUSE_TARGET_TABLE_KEY = "__clickhouse.targetTable";

const sinkConnectionOptionKey = (option: string) => `__connection.option.${option}`;

const sinkConnectionStructuredDbTypes: DbType[] = ["postgres", "mysql", "mariadb", "mssql", "oracle"];

const sinkConnectionCoreFieldLabels: Partial<Record<DbType, string>> = {
  postgres: "Database",
  mysql: "Database",
  mariadb: "Database",
  mssql: "Database Name",
  oracle: "Service Name",
};

const sinkConnectionDefaultPorts: Record<DbType, string> = {
  postgres: "5432",
  mysql: "3306",
  mariadb: "3306",
  mssql: "1433",
  oracle: "1521",
  clickhouse: "8123",
};

const isStructuredSinkConnectionDbType = (dbType: DbType) =>
  sinkConnectionStructuredDbTypes.includes(dbType);

const parseQueryString = (raw: string) =>
  Array.from(new URLSearchParams(raw).entries()).reduce<Record<string, string>>((acc, [key, value]) => {
    acc[key] = value;
    return acc;
  }, {});

const toQueryString = (params: Record<string, string>) =>
  new URLSearchParams(
    Object.entries(params).filter(([, value]) => value.trim() !== "")
  ).toString();

const toSemicolonString = (params: Record<string, string>) =>
  Object.entries(params)
    .filter(([, value]) => value.trim() !== "")
    .map(([key, value]) => `${key}=${value}`)
    .join(";");

const extractKnownAndExtraParams = (
  rawParams: Record<string, string>,
  knownKeys: string[]
) => {
  const known = Object.fromEntries(
    knownKeys
      .filter((key) => rawParams[key] !== undefined)
      .map((key) => [key, rawParams[key]])
  );
  const extra = Object.fromEntries(
    Object.entries(rawParams).filter(([key]) => !knownKeys.includes(key))
  );

  return {
    known,
    extra,
  };
};

const parseStructuredSinkConnectionUrl = (dbType: DbType, connectionUrl: string) => {
  const trimmed = connectionUrl.trim();
  if (!trimmed) return null;

  if (dbType === "postgres") {
    const match = trimmed.match(/^jdbc:postgresql:\/\/([^:/?#;]+):(\d+)\/([^?;]+)(?:\?(.*))?$/i);
    if (!match) return null;
    const parsedParams = parseQueryString(match[4] || "");
    const { known, extra } = extractKnownAndExtraParams(parsedParams, ["currentSchema"]);
    return {
      host: match[1],
      port: match[2],
      database: match[3],
      extra: toQueryString(extra),
      options: {
        currentSchema: known.currentSchema || "",
      },
    };
  }

  if (dbType === "mysql" || dbType === "mariadb") {
    const match = trimmed.match(/^jdbc:(mysql|mariadb):\/\/([^:/?#;]+):(\d+)\/([^?;]+)(?:\?(.*))?$/i);
    if (!match) return null;

    const knownKeys =
      dbType === "mysql"
        ? [
            "useSSL",
            "allowPublicKeyRetrieval",
            "serverTimezone",
            "tcpKeepAlive",
            "connectTimeout",
            "socketTimeout",
            "autoReconnect",
          ]
        : ["tcpKeepAlive", "connectTimeout", "socketTimeout", "autoReconnect"];
    const parsedParams = parseQueryString(match[5] || "");
    const { known, extra } = extractKnownAndExtraParams(parsedParams, knownKeys);

    return {
      host: match[2],
      port: match[3],
      database: match[4],
      extra: toQueryString(extra),
      options: known,
    };
  }

  if (dbType === "mssql") {
    const match = trimmed.match(/^jdbc:sqlserver:\/\/([^:/?#;]+):(\d+);(.*)$/i);
    if (!match) return null;

    const rawParams = match[3]
      .split(";")
      .map((item) => item.trim())
      .filter(Boolean)
      .reduce<Record<string, string>>((acc, item) => {
        const [key, ...rest] = item.split("=");
        if (!key) return acc;
        acc[key] = rest.join("=");
        return acc;
      }, {});
    const { known, extra } = extractKnownAndExtraParams(rawParams, [
      "databaseName",
      "encrypt",
      "trustServerCertificate",
    ]);

    return {
      host: match[1],
      port: match[2],
      database: known.databaseName || "",
      extra: toSemicolonString(extra),
      options: {
        encrypt: known.encrypt || "",
        trustServerCertificate: known.trustServerCertificate || "",
      },
    };
  }

  if (dbType === "oracle") {
    const match = trimmed.match(/^jdbc:oracle:thin:@\/\/([^:/?#;]+):(\d+)\/(.+)$/i);
    if (!match) return null;
    return {
      host: match[1],
      port: match[2],
      database: match[3],
      extra: "",
      options: {} as Record<string, string>,
    };
  }

  return null;
};

const buildStructuredSinkConnectionUiConfig = (
  dbType: DbType,
  connectionUrl: string,
  fallbackUrl: string,
  mode: "add" | "edit"
) => {
  const parsed = parseStructuredSinkConnectionUrl(dbType, connectionUrl) ||
    parseStructuredSinkConnectionUrl(dbType, fallbackUrl);

  const config: Record<string, string> = {
    [SINK_CONNECTION_HOST_KEY]: mode === "edit" ? parsed?.host || "" : "",
    [SINK_CONNECTION_PORT_KEY]: mode === "edit" ? parsed?.port || "" : "",
    [SINK_CONNECTION_DATABASE_KEY]: mode === "edit" ? parsed?.database || "" : "",
    [SINK_CONNECTION_SCHEMA_KEY]: mode === "edit" ? parsed?.options?.currentSchema || "" : "",
    [SINK_CONNECTION_EXTRA_KEY]: parsed?.extra || "",
  };

  Object.entries(parsed?.options || {}).forEach(([key, value]) => {
    config[sinkConnectionOptionKey(key)] = value;
  });

  return config;
};

const buildStructuredSinkConnectionUrl = (dbType: DbType, config: Record<string, string>) => {
  const host = (config[SINK_CONNECTION_HOST_KEY] || "").trim();
  const port = (config[SINK_CONNECTION_PORT_KEY] || "").trim();
  const database = (config[SINK_CONNECTION_DATABASE_KEY] || "").trim();
  const extra = (config[SINK_CONNECTION_EXTRA_KEY] || "").trim();

  if (!host || !port || !database) return "";

  if (dbType === "postgres") {
    const schema = (config[SINK_CONNECTION_SCHEMA_KEY] || "").trim();
    const queryString = toQueryString({
      ...(schema ? { currentSchema: schema } : {}),
      ...parseQueryString(extra),
    });
    return `jdbc:postgresql://${host}:${port}/${database}${queryString ? `?${queryString}` : ""}`;
  }

  if (dbType === "mysql" || dbType === "mariadb") {
    const knownKeys =
      dbType === "mysql"
        ? [
            "useSSL",
            "allowPublicKeyRetrieval",
            "serverTimezone",
            "tcpKeepAlive",
            "connectTimeout",
            "socketTimeout",
            "autoReconnect",
          ]
        : ["tcpKeepAlive", "connectTimeout", "socketTimeout", "autoReconnect"];

    const knownParams = Object.fromEntries(
      knownKeys.map((key) => [key, config[sinkConnectionOptionKey(key)] || ""])
    );
    const queryString = [toQueryString(knownParams), extra].filter(Boolean).join("&");
    return `jdbc:${dbType}://${host}:${port}/${database}${queryString ? `?${queryString}` : ""}`;
  }

  if (dbType === "mssql") {
    const params = {
      databaseName: database,
      encrypt: config[sinkConnectionOptionKey("encrypt")] || "",
      trustServerCertificate: config[sinkConnectionOptionKey("trustServerCertificate")] || "",
    };
    const suffix = [toSemicolonString(params), extra].filter(Boolean).join(";");
    return `jdbc:sqlserver://${host}:${port}${suffix ? `;${suffix}` : ""}`;
  }

  if (dbType === "oracle") {
    return `jdbc:oracle:thin:@//${host}:${port}/${database}`;
  }

  return config["connection.url"] || "";
};

const isVirtualSinkConnectionKey = (key: string) => key.startsWith("__connection.");
const isVirtualConfigKey = (key: string) =>
  isVirtualSinkConnectionKey(key) || key === CLICKHOUSE_TARGET_TABLE_KEY;

const parseClickHouseTargetTable = (values?: Record<string, string>) => {
  const topicToTableMap = (values?.topic2TableMap || "").trim();
  if (topicToTableMap.includes("=")) {
    return topicToTableMap.split("=", 2)[1].trim();
  }

  return (
    (values?.["clickhouse.table.name.format"] || "").trim() ||
    (values?.["table.name.format"] || "").trim() ||
    ""
  );
};

const hiddenManagedSinkDefaults: Partial<Record<DbType, string[]>> = {
  mysql: ["connection.driver", "hibernate.dialect"],
  mariadb: ["connection.driver", "hibernate.dialect"],
  oracle: ["connection.driver", "hibernate.dialect"],
};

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

const booleanOptions = [
  { label: "true", value: "true" },
  { label: "false", value: "false" },
];

const sinkConnectionAdvancedFields: Partial<Record<DbType, FieldDefinition[]>> = {
  mysql: [
    { key: sinkConnectionOptionKey("useSSL"), label: "Use SSL", required: false, type: "select", options: booleanOptions },
    {
      key: sinkConnectionOptionKey("allowPublicKeyRetrieval"),
      label: "Allow Public Key Retrieval",
      required: false,
      type: "select",
      options: booleanOptions,
    },
    { key: sinkConnectionOptionKey("serverTimezone"), label: "Server Timezone", required: false },
    { key: sinkConnectionOptionKey("tcpKeepAlive"), label: "TCP Keep Alive", required: false, type: "select", options: booleanOptions },
    { key: sinkConnectionOptionKey("connectTimeout"), label: "Connect Timeout", required: false },
    { key: sinkConnectionOptionKey("socketTimeout"), label: "Socket Timeout", required: false },
    { key: sinkConnectionOptionKey("autoReconnect"), label: "Auto Reconnect", required: false, type: "select", options: booleanOptions },
  ],
  mariadb: [
    { key: sinkConnectionOptionKey("tcpKeepAlive"), label: "TCP Keep Alive", required: false, type: "select", options: booleanOptions },
    { key: sinkConnectionOptionKey("connectTimeout"), label: "Connect Timeout", required: false },
    { key: sinkConnectionOptionKey("socketTimeout"), label: "Socket Timeout", required: false },
    { key: sinkConnectionOptionKey("autoReconnect"), label: "Auto Reconnect", required: false, type: "select", options: booleanOptions },
  ],
  mssql: [
    { key: sinkConnectionOptionKey("encrypt"), label: "Encrypt", required: false, type: "select", options: booleanOptions },
    {
      key: sinkConnectionOptionKey("trustServerCertificate"),
      label: "Trust Server Certificate",
      required: false,
      type: "select",
      options: booleanOptions,
    },
  ],
};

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
  "schema.evolution": "Mengatur apakah sink boleh menyesuaikan kolom saat schema source berubah. basic lebih fleksibel, none sepenuhnya manual.",
  "primary.key.fields": "Isi dengan nama kolom primary key persis seperti yang terbaca di event CDC. Untuk Oracle, sering perlu uppercase seperti ID.",
  "primary.key.mode": "Strategi pengambilan primary key oleh sink (misalnya record_key) saat melakukan upsert/delete.",
  "insert.mode": "Mode tulis sink (misalnya upsert/insert) untuk menentukan perilaku saat key sudah ada.",
  "delete.enabled": "Jika true, event delete dari CDC akan diterapkan ke sink.",
  "table.name.format": "Format nama tabel tujuan sink. Dapat berupa nama tetap atau pola tertentu.",
  "quote.identifiers": "Permasalahan jika Source berasal dari Oracle yang uppercase. Pilih true dan kolom di postgres nya pun harus dibuat uppercase.",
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
  "database.encrypt": "Pengaturan enkripsi koneksi SQL Server. Sesuaikan dengan TLS environment.",
  transforms: "Daftar SMT (Single Message Transform) yang dipakai, dipisah koma sesuai urutan eksekusi.",
  "transforms.openlineage.type": "Tipe transform OpenLineage untuk enrich metadata lineage.",
  "transforms.rename.type": "Jenis SMT rename field yang digunakan setelah transform sebelumnya.",
  "transforms.rename.renames": "Daftar rename field dalam format lama:baru dipisah koma.",
  "transforms.rename.exclude": "Daftar field value yang dihapus (nama baru).",
  "transforms.unwrap.type": "SMT untuk mengekstrak payload Debezium agar sink menerima row final, bukan envelope before/after/source.",
  "transforms.unwrap.drop.tombstones": "Jika true, tombstone record dari Debezium dibuang agar sink tidak mencoba menulis record kosong.",
  "transforms.unwrap.delete.tombstone.handling.mode": "Menentukan cara menangani tombstone delete setelah proses unwrap.",
  "transforms.unwrap.delete.handling.mode": "Menentukan representasi event delete setelah unwrap, misalnya rewrite agar tetap berbentuk record.",
  "transforms.unwrap.add.fields": "Daftar metadata Debezium tambahan yang ikut dibawa ke output hasil unwrap, misalnya op.",
  "transforms.unwrap.add.fields.prefix": "Prefix untuk field tambahan hasil unwrap. Kosong berarti nama field dipakai apa adanya.",
  "transforms.flatten.type": "SMT Flatten untuk meratakan struktur nested JSON menjadi field yang lebih sederhana.",
  "transforms.flatten.delimiter": "Pemisah nama field hasil flatten, misalnya _ atau .",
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
      transforms: "openlineage",
      "transforms.openlineage.type": "io.debezium.transforms.openlineage.OpenLineage",
      "plugin.name": "pgoutput",
      "publication.autocreate.mode": "disabled",
      "schema.history.internal.kafka.bootstrap.servers": "kafka:9093",
      "schema.history.internal.kafka.topic": "schema-changes.test_cdc_source_postgres",
      "incremental.snapshot.chunk.size": "20000",
      "max.batch.size": "40000",
      "max.queue.size": "100000",
      "decimal.handling.mode": "precise",
      "producer.override.compression.type": "zstd",
    },
    essentialFields: [
      ...sharedSourceCoreFields,
      { key: "database.dbname", label: "Database Name", required: true },
      {
        key: "slot.name",
        label: "Slot Name",
        required: false,
        placeholder: "dbz_slot",
      },
      {
        key: "publication.name",
        label: "Publication Name",
        required: false,
        placeholder: "dbz_pub",
      },
      {
        key: "schema.history.internal.kafka.bootstrap.servers",
        label: "Schema History Kafka Bootstrap Servers",
        required: false,
      },
      { key: "schema.history.internal.kafka.topic", label: "Schema History Kafka Topic", required: false },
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
      { key: "plugin.name", label: "Plugin Name", required: false },
      { key: "publication.autocreate.mode", label: "Publication Autocreate", required: false },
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
      transforms: "openlineage",
      "transforms.openlineage.type": "io.debezium.transforms.openlineage.OpenLineage",
      "database.server.id": "184054",
    },
    essentialFields: [
      ...sharedSourceCoreFields,
      { key: "tasks.max", label: "Jumlah Tasks Maksimal", required: true },
      { key: "database.server.id", label: "Database Server ID", required: true },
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
    ],
  },
  mariadb: {
    defaults: {
      name: "mariadb-source-connector",
      "connector.class": "io.debezium.connector.mariadb.MariaDbConnector",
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
      transforms: "openlineage",
      "transforms.openlineage.type": "io.debezium.transforms.openlineage.OpenLineage",
      "schema.history.internal.kafka.bootstrap.servers": "kafka:9093",
      "schema.history.internal.kafka.topic": "schema-changes.mariadb_cdc",
      "database.server.id": "184055",
    },
    essentialFields: [
      ...sharedSourceCoreFields,
      { key: "tasks.max", label: "Jumlah Tasks Maksimal", required: true },
      { key: "database.server.id", label: "Database Server ID", required: true },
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
      "topic.prefix": "samplev2",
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
      { key: "database.encrypt", label: "Database Encrypt", required: true },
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
      { key: "schema.history.internal.kafka.topic", label: "Schema History Kafka Topic", required: true },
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
      transforms: "openlineage",
      "transforms.openlineage.type": "io.debezium.transforms.openlineage.OpenLineage",
      "schema.history.internal.kafka.bootstrap.servers": "kafka:9093",
      "schema.history.internal.kafka.topic": "schema-changes.oraclecdc",
      "decimal.handling.mode": "precise",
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
      { key: "decimal.handling.mode", label: "Decimal Handling Mode", required: false },
    ],
  },
};

const flatTransformOptionalFields: FieldDefinition[] = [
  { key: "transforms.flatten.type", label: "Transforms Flatten Type", required: false },
  { key: "transforms.flatten.delimiter", label: "Transforms Flatten Delimiter", required: false },
  { key: "key.converter", label: "Key Converter", required: false },
  { key: "value.converter", label: "Value Converter", required: false },
  { key: "key.converter.schemas.enable", label: "Key Converter Schemas Enable", required: false },
  { key: "value.converter.schemas.enable", label: "Value Converter Schemas Enable", required: false },
];

const addFlatSuffix = (value: string) => {
  const clean = value.trim();
  if (!clean) return clean;
  if (clean.endsWith("flat")) return clean;
  return `${clean}flat`;
};

const addConnectorFlatSuffix = (value: string) => {
  const clean = value.trim();
  if (!clean) return clean;
  if (clean.endsWith("-flat")) return clean;
  return `${clean}-flat`;
};

const mergeOptionalFields = (...fieldGroups: FieldDefinition[][]) => {
  const seen = new Set<string>();
  return fieldGroups.flat().filter((field) => {
    if (seen.has(field.key)) return false;
    seen.add(field.key);
    return true;
  });
};

const createFlatSourceSchema = (schema: FormSchema): FormSchema => ({
  ...schema,
  defaults: {
    ...schema.defaults,
    name: addConnectorFlatSuffix(schema.defaults.name || ""),
    transforms: "openlineage,flatten",
    "transforms.openlineage.type": "io.debezium.transforms.openlineage.OpenLineage",
    "transforms.flatten.type": "org.apache.kafka.connect.transforms.Flatten$Value",
    "transforms.flatten.delimiter": ".",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter.schemas.enable": "false",
    "topic.prefix": addFlatSuffix(schema.defaults["topic.prefix"] || ""),
  },
  optionalFields: mergeOptionalFields(schema.optionalFields, flatTransformOptionalFields),
});

const flatSourceSchemas: Record<SourceDbType, FormSchema> = Object.fromEntries(
  Object.entries(sourceSchemas).map(([key, schema]) => [key, createFlatSourceSchema(schema)])
) as Record<SourceDbType, FormSchema>;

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
      "quote.identifiers": "false",
      "batch.size": "3000",
    },
    essentialFields: [
      ...sharedSinkEssentialFields,
      {
        key: "quote.identifiers",
        label: "Quote Identifiers",
        required: true,
        type: "select",
        options: booleanOptions,
      },
    ],
    optionalFields: [
      {
        key: "openlineage.integration.enabled",
        label: "OpenLineage Integration Enabled",
        required: false,
      },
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
    essentialFields: sharedSinkEssentialFields,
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
      "transforms.rename.exclude": "__deleted",
      clickhouseSettings: "async_insert=0,wait_for_async_insert=0",
    },
    essentialFields: [
      { key: "name", label: "Nama Connector", required: true },
      { key: "connector.class", label: "Jenis Connector", required: true },
      { key: "tasks.max", label: "Jumlah Tasks Maksimal", required: true },
      { key: "topics", label: "Topik Kafka", required: true },
      {
        key: CLICKHOUSE_TARGET_TABLE_KEY,
        label: "Target Table",
        required: true,
        placeholder: "orders_cdc_final",
        helperText: "Topic to Table Map akan dibuat otomatis dari topik Kafka dan nama tabel ini.",
      },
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
      { key: "transforms.unwrap.drop.tombstones", label: "Transforms Unwrap Drop Tombstones", required: false },
      {
        key: "transforms.unwrap.delete.tombstone.handling.mode",
        label: "Transforms Unwrap Delete Tombstone Handling Mode",
        required: false,
      },
      {
        key: "transforms.unwrap.delete.handling.mode",
        label: "Transforms Unwrap Delete Handling Mode",
        required: false,
      },
      { key: "transforms.unwrap.add.fields", label: "Transforms Unwrap Add Fields", required: false },
      {
        key: "transforms.unwrap.add.fields.prefix",
        label: "Transforms Unwrap Add Fields Prefix",
        required: false,
      },
      { key: "transforms.rename.type", label: "Transforms Rename Type", required: false },
      { key: "transforms.rename.renames", label: "Transforms Rename Rules", required: false },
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
      ],
    },
    {
      trigger: "snapshot.mode",
      fields: ["snapshot.include.collection.list"],
    },
  ],
  mysql: [
    {
      trigger: "transforms",
      fields: [
        "transforms.openlineage.type",
      ],
    },
  ],
  mariadb: [
    {
      trigger: "transforms",
      fields: [
        "transforms.openlineage.type",
      ],
    },
  ],
  mssql: [
    {
      trigger: "transforms",
      fields: [
        "transforms.openlineage.type",
      ],
    },
  ],
  oracle: [
    {
      trigger: "transforms",
      fields: [
        "transforms.openlineage.type",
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

  return (
    field.key === "connector.class" ||
    field.key === "tasks.max" ||
    field.key === "quote.identifiers" ||
    field.key === "ssl" ||
    field.key === "snapshot.fetch.size" ||
    field.key === "schema.history.internal.kafka.bootstrap.servers" ||
    field.key === "insert.mode" ||
    field.key === "delete.enabled" ||
    field.key === "primary.key.mode"
  );
};

const allowEmptyStringConfigKeys = new Set<string>([
  "transforms.unwrap.add.fields.prefix",
]);

export function ConfigurationForm({
  side,
  variant = "default",
  onSuccess,
  mode = "add",
  connectorName,
  initialValues,
  preferredDbType,
  specialTemplate = "generic",
  onSpecialTemplateChange,
  specialTemplateConfig,
  embeddedSpecialForm,
}: ConfigurationFormProps) {
  const isSource = side === "source";
  const availableOptions = isSource ? sourceDbTypeOptions : sinkDbTypeOptions;
  const [isConnectionAdvancedOpen, setIsConnectionAdvancedOpen] = useState(false);

  const getSchema = (dbType: DbType): FormSchema => {
    if (isSource) {
      const sourceType = dbType === "clickhouse" ? "mysql" : dbType;
      const schemaMap = variant === "flat" ? flatSourceSchemas : sourceSchemas;
      return schemaMap[sourceType as SourceDbType];
    }
    return sinkSchemas[dbType];
  };

  const initialDbType = useMemo(
    () => {
      if (preferredDbType) {
        if (isSource && preferredDbType === "clickhouse") {
          return "mysql" as DbType;
        }
        return preferredDbType;
      }

      const detected = detectDbType(side, initialValues);
      if (isSource && detected === "clickhouse") {
        return "mysql" as DbType;
      }
      return detected;
    },
    [preferredDbType, side, initialValues, isSource]
  );
  const [selectedDbType, setSelectedDbType] = useState<DbType>(initialDbType);
  const [isConnectorClassEditable, setIsConnectorClassEditable] = useState(false);

  const allKnownFieldKeys = useMemo(() => {
    const keys = new Set<string>(["name"]);
    const schemaValues = isSource
      ? Object.values(variant === "flat" ? flatSourceSchemas : sourceSchemas)
      : Object.values(sinkSchemas);

    schemaValues.forEach((schema) => {
      Object.keys(schema.defaults).forEach((key) => keys.add(key));
      schema.essentialFields.forEach((field) => keys.add(field.key));
      schema.optionalFields.forEach((field) => keys.add(field.key));
    });

    return keys;
  }, [isSource, variant]);

  const buildConfig = (dbType: DbType, previousConfig?: Record<string, string>) => {
    const schema = getSchema(dbType);
    const hiddenDefaultKeys = !isSource ? hiddenManagedSinkDefaults[dbType] || [] : [];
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

    const nextConfig = Array.from(keySet).reduce<Record<string, string>>((acc, key) => {
      const previousValue = previousConfig?.[key];
      const initialValue = initialValues?.[key];
      const defaultValue = schema.defaults[key] ?? "";
      const fieldMeta = fieldMap.get(key);
      if (mode === "edit") {
        acc[key] = previousValue ?? initialValue ?? "";
      } else {
        const shouldApplyDefault = fieldMeta
          ? shouldUseDefaultValue(fieldMeta.field, fieldMeta.isOptionalField)
          : hiddenDefaultKeys.includes(key);

        acc[key] = previousValue ?? (shouldApplyDefault ? defaultValue : "");
      }
      return acc;
    }, {});

    if (!isSource && isStructuredSinkConnectionDbType(dbType)) {
      Object.assign(
        nextConfig,
        buildStructuredSinkConnectionUiConfig(
          dbType,
          nextConfig["connection.url"] || "",
          schema.defaults["connection.url"] || "",
          mode
        )
      );
    }

    if (!isSource && dbType === "clickhouse") {
      nextConfig[CLICKHOUSE_TARGET_TABLE_KEY] =
        previousConfig?.[CLICKHOUSE_TARGET_TABLE_KEY] ||
        (mode === "edit" ? parseClickHouseTargetTable(initialValues) : "") ||
        "";
    }

    return nextConfig;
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
  const usesStructuredSinkConnection = !isSource && isStructuredSinkConnectionDbType(selectedDbType);
  const generatedConnectionUrl = usesStructuredSinkConnection
    ? buildStructuredSinkConnectionUrl(selectedDbType, config)
    : config["connection.url"] || "";
  const visibleEssentialFields = useMemo(
    () =>
      usesStructuredSinkConnection
        ? essentialFields.filter((field) => field.key !== "connection.url")
        : essentialFields,
    [essentialFields, usesStructuredSinkConnection]
  );
  const connectionAdvancedFields = usesStructuredSinkConnection
    ? sinkConnectionAdvancedFields[selectedDbType] || []
    : [];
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
        .filter(([key, value]) => !allKnownFieldKeys.has(key) && !isVirtualConfigKey(key) && `${value}`.trim() !== "")
        .map(([key, value]) => [key, `${value}`])
    );
  }, [allKnownFieldKeys, initialValues]);

  const handleChange = (key: string, value: string) => {
    setConfig((prev) => ({ ...prev, [key]: value }));
  };

  const handleDbTypeChange = (value: string) => {
    const nextType = value as DbType;
    setSelectedDbType(nextType);
    if (specialTemplateConfig && nextType !== specialTemplateConfig.enabledDbType) {
      onSpecialTemplateChange?.("generic");
    }
    setConfig((prev) => {
      const nextConfig = buildConfig(nextType);
      nextConfig.name = prev.name || nextConfig.name;
      return nextConfig;
    });
  };

  const shouldShowSpecialTemplateSelector =
    !!specialTemplateConfig && selectedDbType === specialTemplateConfig.enabledDbType;
  const shouldRenderEmbeddedSpecialForm =
    shouldShowSpecialTemplateSelector &&
    specialTemplate === "oracle-clickhouse" &&
    !!embeddedSpecialForm;

  const renderField = (field: FieldDefinition) => {
    const value = config[field.key] ?? "";
    const placeholder = field.placeholder || defaults[field.key] || `Enter ${field.key}`;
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
            disabled={
              (mode === "edit" && field.key === "name") ||
              (field.key === "connector.class" && !isConnectorClassEditable)
            }
          />
        )}
        {field.key === "connector.class" ? (
          <div className="mt-1 flex justify-end">
            <Button
              type="button"
              variant="ghost"
              size="sm"
              className="h-7 px-2 text-[11px] text-muted-foreground hover:bg-primary/10 hover:text-primary"
              onClick={() => setIsConnectorClassEditable((prev) => !prev)}
            >
              {isConnectorClassEditable ? (
                <Unlock className="mr-1 h-3.5 w-3.5" />
              ) : (
                <Lock className="mr-1 h-3.5 w-3.5" />
              )}
              {isConnectorClassEditable ? "Kunci Jenis Connector" : "Buka Kunci Jenis Connector"}
            </Button>
          </div>
        ) : null}
        {field.helperText ? (
          <p className="mt-1 text-[11px] text-muted-foreground">{field.helperText}</p>
        ) : null}
      </div>
    );
  };

  const renderStructuredSinkConnectionSection = () => {
    if (!usesStructuredSinkConnection) return null;

  const databaseLabel = sinkConnectionCoreFieldLabels[selectedDbType] || "Database";
    const parsedDefaultConnection = parseStructuredSinkConnectionUrl(
      selectedDbType,
      defaults["connection.url"] || ""
    );
    const portPlaceholder =
      parsedDefaultConnection?.port || sinkConnectionDefaultPorts[selectedDbType] || "Port";

    return (
      <div className="space-y-3 rounded-lg border border-border/70 bg-muted/20 p-4">
        <div className="space-y-1">
          <p className="text-sm font-medium text-foreground">Connection</p>
          <p className="text-xs text-muted-foreground">
            Isi host, port, dan database/service. JDBC URL akan dibuat otomatis.
          </p>
        </div>

        <div className="grid grid-cols-1 gap-3 md:grid-cols-3">
          <div>
            <Label className="text-xs font-medium text-muted-foreground font-mono">IP / Host *</Label>
            <Input
              className="mt-1 bg-background font-mono text-sm"
              value={config[SINK_CONNECTION_HOST_KEY] || ""}
              onChange={(e) => handleChange(SINK_CONNECTION_HOST_KEY, e.target.value)}
              placeholder="76.13.192.106"
            />
          </div>
          <div>
            <Label className="text-xs font-medium text-muted-foreground font-mono">Port *</Label>
            <Input
              className="mt-1 bg-background font-mono text-sm"
              value={config[SINK_CONNECTION_PORT_KEY] || ""}
              onChange={(e) => handleChange(SINK_CONNECTION_PORT_KEY, e.target.value)}
              placeholder={portPlaceholder}
            />
          </div>
          <div>
            <Label className="text-xs font-medium text-muted-foreground font-mono">{databaseLabel} *</Label>
            <Input
              className="mt-1 bg-background font-mono text-sm"
              value={config[SINK_CONNECTION_DATABASE_KEY] || ""}
              onChange={(e) => handleChange(SINK_CONNECTION_DATABASE_KEY, e.target.value)}
              placeholder={databaseLabel}
            />
          </div>
        </div>

        {selectedDbType === "postgres" ? (
          <div className="grid grid-cols-1 gap-3 md:grid-cols-3">
            <div>
              <Label className="text-xs font-medium text-muted-foreground font-mono">Schema</Label>
              <Input
                className="mt-1 bg-background font-mono text-sm"
                value={config[SINK_CONNECTION_SCHEMA_KEY] || ""}
                onChange={(e) => handleChange(SINK_CONNECTION_SCHEMA_KEY, e.target.value)}
                placeholder="target_schema"
              />
              <p className="mt-1 text-[11px] text-muted-foreground">
                Opsional. Jika diisi akan menjadi `currentSchema` pada JDBC URL.
              </p>
            </div>
          </div>
        ) : null}

        <div>
          <Tooltip>
            <TooltipTrigger asChild>
              <Label className="text-xs font-medium text-muted-foreground font-mono decoration-dotted underline-offset-4 hover:underline">
                Connection URL *
              </Label>
            </TooltipTrigger>
            <TooltipContent side="top" align="start" className="max-w-xs text-xs leading-5">
              JDBC URL hasil generate dari field koneksi di atas.
            </TooltipContent>
          </Tooltip>
          <Input
            className="mt-1 bg-background font-mono text-sm"
            value={generatedConnectionUrl}
            readOnly
            placeholder={defaults["connection.url"] || "Connection URL generated automatically"}
          />
          <p className="mt-1 text-[11px] text-muted-foreground">
            Nilai ini dikirim ke backend sebagai `connection.url`.
          </p>
        </div>

        {connectionAdvancedFields.length > 0 ? (
          <Collapsible open={isConnectionAdvancedOpen} onOpenChange={setIsConnectionAdvancedOpen}>
            <CollapsibleTrigger asChild>
              <Button
                type="button"
                variant="outline"
                className="h-8 justify-start border-border bg-background px-3 text-xs font-medium text-foreground shadow-sm hover:bg-primary/10 hover:text-primary"
              >
                Advanced Connection Options
                <ChevronDown
                  className={`ml-1 h-4 w-4 transition-transform ${isConnectionAdvancedOpen ? "rotate-180" : ""}`}
                />
              </Button>
            </CollapsibleTrigger>
            <CollapsibleContent className="mt-2 border-l border-border pl-4">
              <div className="space-y-3">
                {connectionAdvancedFields.map(renderField)}
              </div>
            </CollapsibleContent>
          </Collapsible>
        ) : null}
      </div>
    );
  };

  const handleSubmit = async () => {
    const submissionConfig = {
      ...config,
      ...(usesStructuredSinkConnection
        ? { "connection.url": generatedConnectionUrl }
        : {}),
    };

    if (!isSource && selectedDbType === "clickhouse") {
      const topic = (submissionConfig.topics || "").trim();
      const targetTable = (submissionConfig[CLICKHOUSE_TARGET_TABLE_KEY] || "").trim();

      if (topic && targetTable) {
        submissionConfig.topic2TableMap = `${topic}=${targetTable}`;
        submissionConfig["clickhouse.table.name.format"] = targetTable;
        submissionConfig["table.name.format"] = targetTable;
      }
    }

    if (usesStructuredSinkConnection) {
      const structuredMissingField = [
        { key: SINK_CONNECTION_HOST_KEY, label: "IP / Host" },
        { key: SINK_CONNECTION_PORT_KEY, label: "Port" },
        { key: SINK_CONNECTION_DATABASE_KEY, label: sinkConnectionCoreFieldLabels[selectedDbType] || "Database" },
      ].find((field) => !(submissionConfig[field.key] || "").trim());

      if (structuredMissingField) {
        toast.error(`Field wajib belum diisi: ${structuredMissingField.label}`);
        return;
      }
    }

    const missingField = visibleEssentialFields.find(
      (field) => !(submissionConfig[field.key] || "").trim()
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
          return true;
        });

        const missingDep = requiredDepFields.find((key) => !(submissionConfig[key] || "").trim());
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
        [...Object.entries(preservedConfig), ...Object.entries(submissionConfig)].filter(
          ([key, value]) =>
            key !== "name" &&
            !isVirtualConfigKey(key) &&
            (value.trim() !== "" || allowEmptyStringConfigKeys.has(key))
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
        <div className="flex h-8 w-8 items-center justify-center rounded-md bg-primary/10 text-primary">
          <Settings className="h-4 w-4" />
        </div>
        <div>
          <h3 className="font-semibold text-foreground">
            {mode === "edit" ? "Edit" : "Add"} {isSource ? (variant === "flat" ? "Source Flat JSON" : "Source") : "Sink"} Configuration
          </h3>
          <p className="text-xs text-muted-foreground">
            {isSource
              ? variant === "flat"
                ? "Konfigurasi Debezium source connector dengan output flatten JSON"
                : "Konfigurasi Debezium connector"
              : "Konfigurasi JDBC sink connector"}
          </p>
        </div>
      </div>

      {shouldRenderEmbeddedSpecialForm ? (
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

          {shouldShowSpecialTemplateSelector ? (
            <div className="rounded-lg border border-border/70 bg-muted/20 p-4">
              <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
                <div>
                  <p className="text-sm font-medium text-foreground">{specialTemplateConfig.title}</p>
                  <p className="text-xs text-muted-foreground">{specialTemplateConfig.description}</p>
                </div>
                <Select
                  value={specialTemplate}
                  onValueChange={(value: "generic" | "oracle-clickhouse") =>
                    onSpecialTemplateChange?.(value)
                  }
                >
                  <SelectTrigger className="w-full bg-background sm:w-[280px]">
                    <SelectValue placeholder="Pilih template" />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="generic">{specialTemplateConfig.genericLabel}</SelectItem>
                    <SelectItem value="oracle-clickhouse">{specialTemplateConfig.specialLabel}</SelectItem>
                  </SelectContent>
                </Select>
              </div>
            </div>
          ) : null}

          {embeddedSpecialForm}
        </div>
      ) : (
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

            {shouldShowSpecialTemplateSelector ? (
              <div className="rounded-lg border border-border/70 bg-muted/20 p-4">
                <div className="flex flex-col gap-3 sm:flex-row sm:items-center sm:justify-between">
                  <div>
                    <p className="text-sm font-medium text-foreground">{specialTemplateConfig.title}</p>
                    <p className="text-xs text-muted-foreground">{specialTemplateConfig.description}</p>
                  </div>
                  <Select
                    value={specialTemplate}
                    onValueChange={(value: "generic" | "oracle-clickhouse") =>
                      onSpecialTemplateChange?.(value)
                    }
                  >
                    <SelectTrigger className="w-full bg-background sm:w-[280px]">
                      <SelectValue placeholder="Pilih template" />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="generic">{specialTemplateConfig.genericLabel}</SelectItem>
                      <SelectItem value="oracle-clickhouse">{specialTemplateConfig.specialLabel}</SelectItem>
                    </SelectContent>
                  </Select>
                </div>
              </div>
            ) : null}

            {renderStructuredSinkConnectionSection()}
            {visibleEssentialFields.map(renderField)}

            <Collapsible open={isOptionalOpen} onOpenChange={setIsOptionalOpen}>
              <CollapsibleTrigger asChild>
                <Button
                  type="button"
                  variant="outline"
                  className="w-full justify-between font-medium hover:bg-primary/10 hover:text-primary"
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
      )}

      {!shouldRenderEmbeddedSpecialForm ? (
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
      ) : null}
    </div>
  );
}
