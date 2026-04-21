import { useEffect, useMemo, useState } from "react";
import { ChevronDown, Lock, Send, Settings, Unlock } from "lucide-react";
import { toast } from "sonner";
import { Button } from "@/components/ui/button";
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from "@/components/ui/collapsible";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { ScrollArea } from "@/components/ui/scroll-area";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import { apiUrl } from "@/lib/api";

interface OracleClickHouseConfigurationFormProps {
  side: "source" | "sink";
  onSuccess?: () => void;
  mode?: "add" | "edit";
  connectorName?: string;
  initialValues?: Record<string, string>;
  embedded?: boolean;
}

interface FieldDefinition {
  key: string;
  label: string;
  required: boolean;
  type?: "text" | "password" | "select";
  options?: Array<{ label: string; value: string }>;
  placeholder?: string;
  helperText?: string;
}

interface FormSchema {
  defaults: Record<string, string>;
  essentialFields: FieldDefinition[];
  optionalFields: FieldDefinition[];
}

const CLICKHOUSE_TARGET_TABLE_KEY = "__clickhouse.targetTable";

const booleanOptions = [
  { label: "true", value: "true" },
  { label: "false", value: "false" },
];

const snapshotModeOptions = [
  { label: "initial", value: "initial" },
  { label: "initial_only", value: "initial_only" },
  { label: "never", value: "never" },
];

const decimalHandlingOptions = [
  { label: "double", value: "double" },
  { label: "precise", value: "precise" },
];

const fieldHoverDocs: Record<string, string> = {
  name: "Nama connector Kafka Connect yang akan dibuat.",
  "database.hostname": "Hostname atau IP Oracle source.",
  "database.port": "Port listener Oracle source.",
  "database.user": "Username Oracle untuk CDC.",
  "database.password": "Password Oracle untuk CDC.",
  "database.dbname": "Nama CDB Oracle.",
  "database.pdb.name": "Nama PDB Oracle.",
  "topic.prefix": "Prefix topic hasil source Oracle untuk pipeline ClickHouse.",
  "schema.include.list": "Schema Oracle yang akan dicapture.",
  tableName: "Nama tabel Oracle tanpa schema. Contoh: EMPLOYEES.",
  "snapshot.mode": "Mode snapshot awal saat connector source pertama kali aktif.",
  "decimal.handling.mode": "Pilih double atau precise sesuai kebutuhan downstream.",
  zeroScaleColumns:
    "Daftar kolom NUMBER/ID yang perlu dipaksa ke zero scale. Pisahkan dengan koma.",
  "schema.history.internal.kafka.bootstrap.servers":
    "Bootstrap servers Kafka untuk schema history internal Debezium.",
  "schema.history.internal.kafka.topic":
    "Topic Kafka untuk schema history internal Debezium.",
  "openlineage.integration.job.description":
    "Deskripsi job OpenLineage untuk connector ini.",
  "key.converter": "Converter untuk Kafka message key.",
  "key.converter.schemas.enable": "Aktif/nonaktif metadata schema pada key converter.",
  "value.converter": "Converter untuk Kafka message value.",
  "value.converter.schemas.enable": "Aktif/nonaktif metadata schema pada value converter.",
  topics: "Topic Kafka yang dibaca oleh sink ClickHouse.",
  [CLICKHOUSE_TARGET_TABLE_KEY]: "Nama tabel target pada ClickHouse.",
  hostname: "Hostname atau IP ClickHouse sink.",
  port: "Port HTTP ClickHouse, umumnya 8123.",
  ssl: "Aktifkan jika ClickHouse diakses via HTTPS/TLS.",
  database: "Nama database ClickHouse target.",
  username: "Username ClickHouse.",
  password: "Password ClickHouse.",
  "errors.retry.timeout": "Durasi retry sink ketika gagal write, dalam milidetik.",
  clickhouseSettings:
    "Parameter tambahan ClickHouse connector, contoh async_insert=0,wait_for_async_insert=0.",
};

const sourceSchema: FormSchema = {
  defaults: {
    name: "oracle-source-clickhouse",
    "database.hostname": "76.13.192.106",
    "database.port": "1521",
    "database.user": "C##DBZ",
    "database.password": "StrongPass123",
    "database.dbname": "XE",
    "database.pdb.name": "XEPDB1",
    "topic.prefix": "oracle_ch_flat",
    "schema.include.list": "SOURCE_CDC",
    tableName: "EMPLOYEES",
    "snapshot.mode": "initial",
    "decimal.handling.mode": "double",
    zeroScaleColumns: "EMPLOYEE_ID,DEPARTMENT_ID",
    "schema.history.internal.kafka.bootstrap.servers": "kafka:9093",
    "schema.history.internal.kafka.topic": "schema-changes.oracle_ch_flat.employees",
    "openlineage.integration.job.description":
      "Oracle CDC source connector for ClickHouse employees flat JSON",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
  },
  essentialFields: [
    { key: "name", label: "Nama Connector", required: true },
    { key: "database.hostname", label: "Oracle Host", required: true },
    { key: "database.port", label: "Oracle Port", required: true },
    { key: "database.user", label: "Oracle Username", required: true },
    { key: "database.password", label: "Oracle Password", required: true, type: "password" },
    { key: "database.dbname", label: "Oracle CDB Name", required: true },
    { key: "database.pdb.name", label: "Oracle PDB Name", required: true },
    { key: "topic.prefix", label: "Topic Prefix", required: true },
    { key: "schema.include.list", label: "Schema Include List", required: true },
    { key: "tableName", label: "Table Name", required: true },
    {
      key: "snapshot.mode",
      label: "Snapshot Mode",
      required: true,
      type: "select",
      options: snapshotModeOptions,
    },
    {
      key: "decimal.handling.mode",
      label: "Decimal Handling Mode",
      required: true,
      type: "select",
      options: decimalHandlingOptions,
    },
    {
      key: "zeroScaleColumns",
      label: "Zero Scale Columns",
      required: true,
      placeholder: "EMPLOYEE_ID,DEPARTMENT_ID",
      helperText: "Pisahkan dengan koma. Sistem akan membentuk selector Debezium otomatis.",
    },
  ],
  optionalFields: [
    {
      key: "schema.history.internal.kafka.bootstrap.servers",
      label: "Schema History Bootstrap Servers",
      required: false,
    },
    {
      key: "schema.history.internal.kafka.topic",
      label: "Schema History Topic",
      required: false,
    },
    {
      key: "openlineage.integration.job.description",
      label: "OpenLineage Job Description",
      required: false,
    },
    {
      key: "key.converter",
      label: "Key Converter",
      required: false,
    },
    {
      key: "key.converter.schemas.enable",
      label: "Key Converter Schemas Enable",
      required: false,
    },
    {
      key: "value.converter",
      label: "Value Converter",
      required: false,
    },
    {
      key: "value.converter.schemas.enable",
      label: "Value Converter Schemas Enable",
      required: false,
    },
  ],
};

const sinkSchema: FormSchema = {
  defaults: {
    name: "clickhouse-sink-oracle",
    topics: "oracle_ch_flat.SOURCE_CDC.EMPLOYEES",
    "clickhouse.table.name.format": "employees_sink",
    hostname: "76.13.192.106",
    port: "8123",
    ssl: "false",
    database: "cdc_sink_oracle",
    username: "sink_user_oracle",
    password: "password_sink",
    "errors.retry.timeout": "60000",
    clickhouseSettings: "async_insert=0,wait_for_async_insert=0",
    "openlineage.integration.job.description":
      "ClickHouse sink connector for Oracle employees flat JSON",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "key.converter.schemas.enable": "false",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter.schemas.enable": "false",
  },
  essentialFields: [
    { key: "name", label: "Nama Connector", required: true },
    { key: "topics", label: "Kafka Topic", required: true },
    {
      key: CLICKHOUSE_TARGET_TABLE_KEY,
      label: "Target Table",
      required: true,
      placeholder: "employees_sink",
      helperText: "Topic to Table Map akan dibuat otomatis dari topik Kafka dan nama tabel ini.",
    },
    { key: "hostname", label: "ClickHouse Host", required: true },
    { key: "port", label: "ClickHouse HTTP Port", required: true },
    {
      key: "ssl",
      label: "Use SSL",
      required: true,
      type: "select",
      options: booleanOptions,
    },
    { key: "database", label: "ClickHouse Database", required: true },
    { key: "username", label: "ClickHouse Username", required: true },
    { key: "password", label: "ClickHouse Password", required: true, type: "password" },
  ],
  optionalFields: [
    {
      key: "errors.retry.timeout",
      label: "Errors Retry Timeout (ms)",
      required: false,
    },
    { key: "clickhouseSettings", label: "ClickHouse Settings", required: false },
    {
      key: "openlineage.integration.job.description",
      label: "OpenLineage Job Description",
      required: false,
    },
    {
      key: "key.converter",
      label: "Key Converter",
      required: false,
    },
    {
      key: "key.converter.schemas.enable",
      label: "Key Converter Schemas Enable",
      required: false,
    },
    {
      key: "value.converter",
      label: "Value Converter",
      required: false,
    },
    {
      key: "value.converter.schemas.enable",
      label: "Value Converter Schemas Enable",
      required: false,
    },
  ],
};

const sourceGeneratedKeys = new Set([
  "connector.class",
  "tasks.max",
  "table.include.list",
  "time.precision.mode",
  "converters",
  "zero_scale_ids.type",
  "zero_scale_ids.selector",
  "transforms",
  "transforms.openlineage.type",
  "transforms.unwrap.type",
  "transforms.unwrap.drop.tombstones",
  "transforms.unwrap.delete.tombstone.handling.mode",
  "transforms.unwrap.add.fields",
  "transforms.unwrap.add.fields.prefix",
  "key.converter",
  "key.converter.schemas.enable",
  "value.converter",
  "value.converter.schemas.enable",
  "openlineage.integration.enabled",
  "openlineage.integration.config.file.path",
  "openlineage.integration.job.namespace",
  "openlineage.integration.job.tags",
  "openlineage.integration.job.owners",
]);

const sinkGeneratedKeys = new Set([
  "connector.class",
  "tasks.max",
  "topic2TableMap",
  "openlineage.integration.enabled",
  "openlineage.integration.config.file.path",
  "openlineage.integration.job.namespace",
  "openlineage.integration.job.tags",
  "openlineage.integration.job.owners",
  "openlineage.integration.dataset.kafka.bootstrap.servers",
  "exactlyOnce",
  "consumer.override.auto.offset.reset",
  "consumer.override.max.poll.records",
  "ignorePartitionsWhenBatching",
  "key.converter",
  "key.converter.schemas.enable",
  "value.converter",
  "value.converter.schemas.enable",
  "transforms",
  "transforms.rename.type",
  "transforms.rename.renames",
  "transforms.rename.exclude",
  "errors.log.enable",
]);

const normalizeList = (value: string) =>
  value
    .split(",")
    .map((item) => item.trim())
    .filter(Boolean);

const parseClickHouseTargetTable = (values?: Record<string, string>) => {
  const topicToTableMap = (values?.topic2TableMap || "").trim();
  if (topicToTableMap) {
    const firstMapping = topicToTableMap.split(",").map((item) => item.trim()).find(Boolean);
    const [, mappedTable = ""] = (firstMapping || "").split("=");
    if (mappedTable.trim()) return mappedTable.trim();
  }

  return (values?.["clickhouse.table.name.format"] || "").trim();
};

const splitTableInclude = (tableIncludeList?: string) => {
  const normalized = (tableIncludeList || "").replace(/\[\.\]/g, ".").trim();
  const [schemaName = "", tableName = ""] = normalized.split(".");
  return { schemaName, tableName };
};

const parseSelectorColumns = (values?: Record<string, string>, schemaName?: string, tableName?: string) => {
  if (!values) return "";

  const columns = Object.entries(values)
    .filter(([key]) => key.endsWith(".selector"))
    .flatMap(([, value]) =>
      `${value}`
        .split(",")
        .map((item) => item.replace(/\[\.\]/g, ".").trim())
        .filter(Boolean)
    )
    .map((selector) => selector.split("."))
    .filter((parts) => parts.length === 3)
    .filter((parts) => {
      if (!schemaName || !tableName) return true;
      return parts[0] === schemaName && parts[1] === tableName;
    })
    .map((parts) => parts[2]);

  return Array.from(new Set(columns)).join(",");
};

const createInitialSourceConfig = (values?: Record<string, string>) => {
  const { schemaName, tableName } = splitTableInclude(values?.["table.include.list"]);
  const resolvedSchema = values?.["schema.include.list"] || schemaName || sourceSchema.defaults["schema.include.list"];
  const resolvedTable = tableName || sourceSchema.defaults.tableName;

  if (!values) {
    return {
      ...sourceSchema.defaults,
      name: "",
      "database.hostname": "",
      "database.port": "",
      "database.user": "",
      "database.password": "",
      "database.dbname": "",
      "database.pdb.name": "",
      "topic.prefix": "",
      "schema.include.list": "",
      tableName: "",
      "snapshot.mode": "",
      "decimal.handling.mode": "",
      zeroScaleColumns: "",
    };
  }

  return {
    ...sourceSchema.defaults,
    name: values?.name || sourceSchema.defaults.name,
    "database.hostname": values?.["database.hostname"] || sourceSchema.defaults["database.hostname"],
    "database.port": values?.["database.port"] || sourceSchema.defaults["database.port"],
    "database.user": values?.["database.user"] || sourceSchema.defaults["database.user"],
    "database.password": values?.["database.password"] || sourceSchema.defaults["database.password"],
    "database.dbname": values?.["database.dbname"] || sourceSchema.defaults["database.dbname"],
    "database.pdb.name": values?.["database.pdb.name"] || sourceSchema.defaults["database.pdb.name"],
    "topic.prefix": values?.["topic.prefix"] || sourceSchema.defaults["topic.prefix"],
    "schema.include.list": resolvedSchema,
    tableName: resolvedTable,
    "snapshot.mode": values?.["snapshot.mode"] || sourceSchema.defaults["snapshot.mode"],
    "decimal.handling.mode":
      values?.["decimal.handling.mode"] || sourceSchema.defaults["decimal.handling.mode"],
    zeroScaleColumns:
      parseSelectorColumns(values, resolvedSchema, resolvedTable) || sourceSchema.defaults.zeroScaleColumns,
    "schema.history.internal.kafka.bootstrap.servers":
      values?.["schema.history.internal.kafka.bootstrap.servers"] ||
      sourceSchema.defaults["schema.history.internal.kafka.bootstrap.servers"],
    "schema.history.internal.kafka.topic":
      values?.["schema.history.internal.kafka.topic"] ||
      sourceSchema.defaults["schema.history.internal.kafka.topic"],
    "openlineage.integration.job.description":
      values?.["openlineage.integration.job.description"] ||
      sourceSchema.defaults["openlineage.integration.job.description"],
    "key.converter": values?.["key.converter"] || sourceSchema.defaults["key.converter"],
    "key.converter.schemas.enable":
      values?.["key.converter.schemas.enable"] || sourceSchema.defaults["key.converter.schemas.enable"],
    "value.converter": values?.["value.converter"] || sourceSchema.defaults["value.converter"],
    "value.converter.schemas.enable":
      values?.["value.converter.schemas.enable"] || sourceSchema.defaults["value.converter.schemas.enable"],
  };
};

const createInitialSinkConfig = (values?: Record<string, string>) =>
  !values
    ? {
        ...sinkSchema.defaults,
        name: "",
        topics: "",
        [CLICKHOUSE_TARGET_TABLE_KEY]: "",
        hostname: "",
        port: "",
        ssl: "",
        database: "",
        username: "",
        password: "",
      }
    : {
        ...sinkSchema.defaults,
        name: values?.name || sinkSchema.defaults.name,
        topics: values?.topics || sinkSchema.defaults.topics,
        [CLICKHOUSE_TARGET_TABLE_KEY]: parseClickHouseTargetTable(values),
        hostname: values?.hostname || sinkSchema.defaults.hostname,
        port: values?.port || sinkSchema.defaults.port,
        ssl: values?.ssl || sinkSchema.defaults.ssl,
        database: values?.database || sinkSchema.defaults.database,
        username: values?.username || sinkSchema.defaults.username,
        password: values?.password || sinkSchema.defaults.password,
        "errors.retry.timeout":
          values?.["errors.retry.timeout"] || sinkSchema.defaults["errors.retry.timeout"],
        clickhouseSettings: values?.clickhouseSettings || sinkSchema.defaults.clickhouseSettings,
        "openlineage.integration.job.description":
          values?.["openlineage.integration.job.description"] ||
          sinkSchema.defaults["openlineage.integration.job.description"],
        "key.converter": values?.["key.converter"] || sinkSchema.defaults["key.converter"],
        "key.converter.schemas.enable":
          values?.["key.converter.schemas.enable"] || sinkSchema.defaults["key.converter.schemas.enable"],
        "value.converter": values?.["value.converter"] || sinkSchema.defaults["value.converter"],
        "value.converter.schemas.enable":
          values?.["value.converter.schemas.enable"] || sinkSchema.defaults["value.converter.schemas.enable"],
      };

const buildSourcePayload = (config: Record<string, string>) => {
  const schemaName = config["schema.include.list"].trim();
  const tableName = config.tableName.trim();
  const zeroScaleColumns = normalizeList(config.zeroScaleColumns);

  return {
    name: config.name.trim(),
    config: {
      "connector.class": "io.debezium.connector.oracle.OracleConnector",
      "tasks.max": "1",
      "database.hostname": config["database.hostname"].trim(),
      "database.port": config["database.port"].trim(),
      "database.user": config["database.user"].trim(),
      "database.password": config["database.password"],
      "database.dbname": config["database.dbname"].trim(),
      "database.pdb.name": config["database.pdb.name"].trim(),
      "topic.prefix": config["topic.prefix"].trim(),
      "schema.include.list": schemaName,
      "table.include.list": `${schemaName}.${tableName}`,
      "snapshot.mode": config["snapshot.mode"].trim(),
      "decimal.handling.mode": config["decimal.handling.mode"].trim(),
      "time.precision.mode": "connect",
      ...(zeroScaleColumns.length > 0
        ? {
            converters: "zero_scale_ids",
            "zero_scale_ids.type":
              "io.debezium.connector.oracle.converters.NumberToZeroScaleConverter",
            "zero_scale_ids.selector": zeroScaleColumns
              .map((column) => `${schemaName}[.]${tableName}[.]${column}`)
              .join(","),
          }
        : {}),
      transforms: "openlineage,unwrap",
      "transforms.openlineage.type": "io.debezium.transforms.openlineage.OpenLineage",
      "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
      "transforms.unwrap.drop.tombstones": "false",
      "transforms.unwrap.delete.tombstone.handling.mode": "rewrite",
      "transforms.unwrap.add.fields": "op",
      "transforms.unwrap.add.fields.prefix": "",
      "schema.history.internal.kafka.bootstrap.servers":
        config["schema.history.internal.kafka.bootstrap.servers"].trim(),
      "schema.history.internal.kafka.topic":
        config["schema.history.internal.kafka.topic"].trim(),
      "openlineage.integration.enabled": "true",
      "openlineage.integration.config.file.path": "/kafka/openlineage.yml",
      "openlineage.integration.job.namespace": "cdc-engine-lineage.cdc",
      "openlineage.integration.job.description":
        config["openlineage.integration.job.description"].trim(),
      "openlineage.integration.job.tags":
        "env=dev,team=data-engineering,app=indonesian-greeting-bot",
      "openlineage.integration.job.owners": "Data Platform=maintainer",
      "key.converter": config["key.converter"].trim(),
      "key.converter.schemas.enable": config["key.converter.schemas.enable"].trim(),
      "value.converter": config["value.converter"].trim(),
      "value.converter.schemas.enable": config["value.converter.schemas.enable"].trim(),
    },
  };
};

const buildSinkPayload = (config: Record<string, string>) => {
  const topic = config.topics.trim();
  const tableName = config[CLICKHOUSE_TARGET_TABLE_KEY].trim();

  return {
    name: config.name.trim(),
    config: {
      "connector.class": "com.clickhouse.kafka.connect.ClickHouseSinkConnector",
      "tasks.max": "1",
      topics: topic,
      topic2TableMap: `${topic}=${tableName}`,
      "clickhouse.table.name.format": tableName,
      hostname: config.hostname.trim(),
      port: config.port.trim(),
      ssl: config.ssl.trim(),
      database: config.database.trim(),
      username: config.username.trim(),
      password: config.password,
      "openlineage.integration.enabled": "true",
      "openlineage.integration.config.file.path": "/kafka/openlineage.yml",
      "openlineage.integration.job.namespace": "cdc-engine-lineage.cdc",
      "openlineage.integration.job.description":
        config["openlineage.integration.job.description"].trim(),
      "openlineage.integration.job.tags":
        "env=dev,team=data-engineering,app=indonesian-greeting-bot",
      "openlineage.integration.job.owners": "Data Platform=maintainer",
      "openlineage.integration.dataset.kafka.bootstrap.servers": "kafka:9093",
      exactlyOnce: "false",
      "errors.retry.timeout": config["errors.retry.timeout"].trim(),
      "errors.log.enable": "true",
      "consumer.override.max.poll.records": "16384",
      "consumer.override.auto.offset.reset": "earliest",
      ignorePartitionsWhenBatching: "true",
      "key.converter": config["key.converter"].trim(),
      "key.converter.schemas.enable": config["key.converter.schemas.enable"].trim(),
      "value.converter": config["value.converter"].trim(),
      "value.converter.schemas.enable": config["value.converter.schemas.enable"].trim(),
      transforms: "rename",
      "transforms.rename.type": "org.apache.kafka.connect.transforms.ReplaceField$Value",
      "transforms.rename.renames": "op:action_code",
      "transforms.rename.exclude": "__deleted",
      clickhouseSettings: config.clickhouseSettings.trim(),
    },
  };
};

export const isOracleClickHouseSourceConfig = (values?: Record<string, string>) => {
  const connectorClass = (values?.["connector.class"] || "").toLowerCase();
  const transforms = (values?.transforms || "").toLowerCase();
  const unwrapType = (values?.["transforms.unwrap.type"] || "").toLowerCase();
  const valueConverter = (values?.["value.converter"] || "").toLowerCase();

  return (
    connectorClass.includes("oracleconnector") &&
    transforms.includes("unwrap") &&
    unwrapType.includes("extractnewrecordstate") &&
    valueConverter.includes("jsonconverter")
  );
};

export const isOracleClickHouseSinkConfig = (values?: Record<string, string>) => {
  const connectorClass = (values?.["connector.class"] || "").toLowerCase();
  const transforms = (values?.transforms || "").toLowerCase();
  const renameType = (values?.["transforms.rename.type"] || "").toLowerCase();
  const valueSchema = (values?.["value.converter.schemas.enable"] || "").toLowerCase();

  return (
    connectorClass.includes("clickhousesinkconnector") &&
    transforms === "rename" &&
    renameType.includes("replacefield") &&
    valueSchema === "false"
  );
};

export function OracleClickHouseConfigurationForm({
  side,
  onSuccess,
  mode = "add",
  connectorName,
  initialValues,
  embedded = false,
}: OracleClickHouseConfigurationFormProps) {
  const isSource = side === "source";
  const schema = isSource ? sourceSchema : sinkSchema;
  const knownGeneratedKeys = isSource ? sourceGeneratedKeys : sinkGeneratedKeys;

  const [config, setConfig] = useState<Record<string, string>>(() =>
    isSource ? createInitialSourceConfig(initialValues) : createInitialSinkConfig(initialValues)
  );
  const [isSubmitting, setIsSubmitting] = useState(false);
  const [isOptionalOpen, setIsOptionalOpen] = useState(false);
  const [isConnectorClassEditable, setIsConnectorClassEditable] = useState(false);

  useEffect(() => {
    setConfig(isSource ? createInitialSourceConfig(initialValues) : createInitialSinkConfig(initialValues));
  }, [initialValues, isSource]);

  const preservedConfig = useMemo(() => {
    if (!initialValues) return {} as Record<string, string>;

    const manualSourceKeys = new Set([
      "database.hostname",
      "database.port",
      "database.user",
      "database.password",
      "database.dbname",
      "database.pdb.name",
      "topic.prefix",
      "schema.include.list",
      "snapshot.mode",
      "decimal.handling.mode",
      "schema.history.internal.kafka.bootstrap.servers",
      "schema.history.internal.kafka.topic",
      "openlineage.integration.job.description",
      "key.converter",
      "key.converter.schemas.enable",
      "value.converter",
      "value.converter.schemas.enable",
    ]);

    const manualSinkKeys = new Set([
      "topics",
      CLICKHOUSE_TARGET_TABLE_KEY,
      "clickhouse.table.name.format",
      "hostname",
      "port",
      "ssl",
      "database",
      "username",
      "password",
      "errors.retry.timeout",
      "clickhouseSettings",
      "openlineage.integration.job.description",
      "key.converter",
      "key.converter.schemas.enable",
      "value.converter",
      "value.converter.schemas.enable",
    ]);

    return Object.fromEntries(
      Object.entries(initialValues)
        .filter(([key, value]) => key !== "name" && `${value}`.trim() !== "")
        .filter(([key]) => !knownGeneratedKeys.has(key))
        .filter(([key]) => !/^[^.]+\.(selector|type)$/.test(key))
        .filter(([key]) => (isSource ? !manualSourceKeys.has(key) : !manualSinkKeys.has(key)))
        .map(([key, value]) => [key, `${value}`])
    );
  }, [initialValues, isSource, knownGeneratedKeys]);

  const handleChange = (key: string, value: string) => {
    setConfig((prev) => ({ ...prev, [key]: value }));
  };

  const renderField = (field: FieldDefinition) => {
    const value = config[field.key] ?? "";
    const placeholder = field.placeholder || schema.defaults[field.key] || `Enter ${field.key}`;
    const hoverDoc =
      fieldHoverDocs[field.key] ||
      `Parameter ${isSource ? "source" : "sink"} khusus Oracle dan ClickHouse.`;

    return (
      <div key={field.key}>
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

        {field.type === "select" ? (
          <Select value={value} onValueChange={(nextValue) => handleChange(field.key, nextValue)}>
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
            onChange={(event) => handleChange(field.key, event.target.value)}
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

  const handleSubmit = async () => {
    const missingField = schema.essentialFields.find((field) => !(config[field.key] || "").trim());
    if (missingField) {
      toast.error(`Field wajib belum diisi: ${missingField.label}`);
      return;
    }

    const payload = isSource ? buildSourcePayload(config) : buildSinkPayload(config);
    const targetConnectorName =
      mode === "edit"
        ? (connectorName || payload.name).trim()
        : payload.name.trim();

    if (!targetConnectorName) {
      toast.error("Nama connector tidak valid");
      return;
    }

    try {
      setIsSubmitting(true);

      const response = await fetch(
        mode === "edit"
          ? apiUrl(`/connectors/${encodeURIComponent(targetConnectorName)}/config`)
          : apiUrl("/connectors"),
        {
          method: mode === "edit" ? "PUT" : "POST",
          headers: {
            "Content-Type": "application/json",
          },
          body: JSON.stringify(
            mode === "edit"
              ? { config: { ...preservedConfig, ...payload.config } }
              : { name: payload.name, config: { ...preservedConfig, ...payload.config } }
          ),
        }
      );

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

  const body = (
    <>
      {!embedded ? (
        <div className="mb-4 flex items-center gap-2">
          <div className="flex h-8 w-8 items-center justify-center rounded-md bg-primary/10 text-primary">
            <Settings className="h-4 w-4" />
          </div>
          <div>
            <h3 className="font-semibold text-foreground">
              {mode === "edit" ? "Edit" : "Add"}{" "}
              {isSource ? "Source Oracle -> ClickHouse" : "Sink ClickHouse <- Oracle"}
            </h3>
            <p className="text-xs text-muted-foreground">
              Form khusus untuk Oracle dan ClickHouse. Output akhir tetap dikirim sebagai flat config.
            </p>
          </div>
        </div>
      ) : null}

      <ScrollArea className={embedded ? "h-[360px] pr-3" : "h-[420px] pr-3"}>
        <div className="space-y-3">
          {schema.essentialFields.map(renderField)}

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
              {schema.optionalFields.map(renderField)}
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
    </>
  );

  return embedded ? body : <div className="rounded-lg border border-border bg-card p-5">{body}</div>;
}
