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
}

type DbType = "postgres" | "mysql" | "mssql";

interface FormSchema {
  defaults: Record<string, string>;
  essentialFields: FieldDefinition[];
  optionalFields: FieldDefinition[];
}

const dbTypeOptions: { value: DbType; label: string }[] = [
  { value: "postgres", label: "PostgreSQL" },
  { value: "mysql", label: "MySQL" },
  { value: "mssql", label: "SQL Server" },
];

const snapshotModeOptions = [
  { label: "initial", value: "initial" },
  { label: "initial_only", value: "initial_only" },
  { label: "never", value: "never" },
];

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

const sourceSchemas: Record<DbType, FormSchema> = {
  postgres: {
    defaults: {
      name: "postgres-source-connector",
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "database.hostname": "76.13.21.134",
      "database.port": "5433",
      "database.user": "debezium",
      "database.password": "dbz",
      "database.dbname": "test_cdc_source",
      "topic.prefix": "dbz",
      "schema.include.list": "public",
      "table.include.list": "public.orders",
      "snapshot.mode": "initial",
      "snapshot.include.collection.list": "public.orders",
      "snapshot.fetch.size": "20000",
      transforms: "unwrap",
      "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
      "transforms.unwrap.drop.tombstones": "false",
      "transforms.unwrap.delete.handling.mode": "rewrite",
      "slot.name": "dbz_slot",
      "plugin.name": "pgoutput",
      "publication.name": "dbz_pub",
      "publication.autocreate.mode": "disabled",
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
      { key: "transforms", label: "Transforms", required: false },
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
      "database.hostname": "76.13.21.134",
      "database.port": "3306",
      "database.user": "dbuser",
      "database.password": "dbpassword",
      "topic.prefix": "dbz",
      "database.include.list": "test_cdc_source",
      "table.include.list": "test_cdc_source.orders",
      "snapshot.mode": "initial",
      "schema.history.internal.kafka.bootstrap.servers": "kafka:19092",
      "schema.history.internal.kafka.topic": "schema-changes.test_cdc_source",
      transforms: "unwrap",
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
      { key: "transforms", label: "Transforms", required: false },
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
      name: "mssql-connector-v1",
      "connector.class": "io.debezium.connector.sqlserver.SqlServerConnector",
      "database.encrypt": "false",
      "database.hostname": "76.13.21.134",
      "database.names": "TestDatabase",
      "database.port": "11433",
      "database.user": "SA",
      "database.password": "MyStrongPassword123!",
      "table.include.list": "dbo.SampleTable",
      "database.history.kafka.bootstrap.servers": "kafka:19092",
      "database.history.kafka.topic": "schema-changes.inventory",
      "include.schema.changes": "false",
      "topic.prefix": "sample",
      "snapshot.isolation.mode": "read_committed",
      "snapshot.mode": "initial",
      "tasks.max": "1",
      transforms: "unwrap",
      "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
      "transforms.unwrap.drop.tombstones": "false",
      "transforms.unwrap.delete.handling.mode": "rewrite",
      "key.converter": "org.apache.kafka.connect.json.JsonConverter",
      "key.converter.schemas.enable": "true",
      "schema.history.internal.consumer.bootstrap.servers": "kafka:19092",
      "schema.history.internal.kafka.bootstrap.servers": "kafka:19092",
      "schema.history.internal.kafka.topic": "sample.debezium-schema-history",
      "schema.history.internal.producer.bootstrap.servers": "kafka:19092",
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
      { key: "transforms", label: "Transforms", required: false },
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
  { key: "schema.evolution", label: "Schema Evolution", required: true },
  { key: "table.name.format", label: "Table Name Format", required: true },
];

const sinkSchemas: Record<DbType, FormSchema> = {
  postgres: {
    defaults: {
      name: "postgres-sink-connector",
      "connector.class": "io.debezium.connector.jdbc.JdbcSinkConnector",
      "tasks.max": "1",
      topics: "dbz.public.orders",
      "connection.url": "jdbc:postgresql://76.13.21.134:5433/test_cdc_sink",
      "connection.username": "postgres",
      "connection.password": "postgres",
      "insert.mode": "upsert",
      "delete.enabled": "true",
      "primary.key.mode": "record_key",
      "primary.key.fields": "id",
      "schema.evolution": "basic",
      "table.name.format": "orders",
      "batch.size": "3000",
    },
    essentialFields: sharedSinkEssentialFields,
    optionalFields: [{ key: "batch.size", label: "Batch Size", required: false }],
  },
  mysql: {
    defaults: {
      name: "mysql-sink-connector",
      "connector.class": "io.debezium.connector.jdbc.JdbcSinkConnector",
      "tasks.max": "1",
      topics: "sample.TestDatabase.dbo.SampleTable",
      "connection.url": "jdbc:mysql://76.13.21.134:3306/test_cdc_sink_mysql?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC",
      "connection.driver": "com.mysql.cj.jdbc.Driver",
      "connection.username": "dbuser",
      "connection.password": "dbpassword",
      "hibernate.dialect": "org.hibernate.dialect.MySQLDialect",
      "insert.mode": "upsert",
      "delete.enabled": "true",
      "primary.key.mode": "record_key",
      "primary.key.fields": "Id",
      "schema.evolution": "basic",
      "table.name.format": "sample_table",
      "batch.size": "3000",
    },
    essentialFields: [
      ...sharedSinkEssentialFields,
      { key: "connection.driver", label: "Connection Driver", required: true },
      { key: "hibernate.dialect", label: "Hibernate Dialect", required: true },
    ],
    optionalFields: [{ key: "batch.size", label: "Batch Size", required: false }],
  },
  mssql: {
    defaults: {
      name: "mssql-sink-connector",
      "connector.class": "io.debezium.connector.jdbc.JdbcSinkConnector",
      "tasks.max": "1",
      topics: "dbz.test_cdc_source.orders",
      "connection.url": "jdbc:sqlserver://76.13.21.134:11433;databaseName=TestDatabase;encrypt=false;trustServerCertificate=true",
      "connection.username": "SA",
      "connection.password": "MyStrongPassword123!",
      "insert.mode": "upsert",
      "delete.enabled": "true",
      "primary.key.mode": "record_key",
      "primary.key.fields": "id",
      "schema.evolution": "basic",
      "table.name.format": "dbo.orders",
      "batch.size": "3000",
    },
    essentialFields: sharedSinkEssentialFields,
    optionalFields: [{ key: "batch.size", label: "Batch Size", required: false }],
  },
};

const sourceConditionalRequired: Record<DbType, { trigger: string; fields: string[] }[]> = {
  postgres: [
    {
      trigger: "transforms",
      fields: [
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

export function ConfigurationForm({
  side,
  onSuccess,
  mode = "add",
  connectorName,
  initialValues,
}: ConfigurationFormProps) {
  const isSource = side === "source";
  const schemas = isSource ? sourceSchemas : sinkSchemas;

  const initialDbType = useMemo(
    () => detectDbType(side, initialValues),
    [side, initialValues]
  );
  const [selectedDbType, setSelectedDbType] = useState<DbType>(initialDbType);

  const allKnownFieldKeys = useMemo(() => {
    const keys = new Set<string>(["name"]);

    Object.values(schemas).forEach((schema) => {
      Object.keys(schema.defaults).forEach((key) => keys.add(key));
      schema.essentialFields.forEach((field) => keys.add(field.key));
      schema.optionalFields.forEach((field) => keys.add(field.key));
    });

    return keys;
  }, [schemas]);

  const buildConfig = (dbType: DbType, previousConfig?: Record<string, string>) => {
    const schema = schemas[dbType];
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
      acc[key] = previousValue ?? initialValue ?? defaultValue;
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

  const defaults = schemas[selectedDbType].defaults;
  const essentialFields = schemas[selectedDbType].essentialFields;
  const optionalFields = schemas[selectedDbType].optionalFields;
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

    return (
      <div key={field.key}>
        <Label className="text-xs font-medium text-muted-foreground font-mono">
          {field.label}
          {field.required ? " *" : ""}
        </Label>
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
      const rules = sourceConditionalRequired[selectedDbType];

      for (const rule of rules) {
        const triggerValue = (config[rule.trigger] || "").trim();
        if (!triggerValue) continue;

        const missingDep = rule.fields.find((key) => !(config[key] || "").trim());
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
            <Label className="text-xs font-medium text-muted-foreground">Tipe Database</Label>
            <Select value={selectedDbType} onValueChange={handleDbTypeChange}>
              <SelectTrigger className="mt-1 bg-background">
                <SelectValue placeholder="Pilih tipe database" />
              </SelectTrigger>
              <SelectContent>
                {dbTypeOptions.map((option) => (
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
