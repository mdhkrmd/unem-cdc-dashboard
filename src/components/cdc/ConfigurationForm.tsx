import { useEffect, useMemo, useState } from "react";
import { ChevronDown, Settings, Send } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { ScrollArea } from "@/components/ui/scroll-area";
import { apiUrl } from "@/lib/api";
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from "@/components/ui/collapsible";
import { toast } from "sonner";
import { defaultSourceConfig, defaultSinkConfig } from "@/lib/mock-data";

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
  type?: "text" | "password";
  helperText?: string;
}

const sourceEssentialFields: FieldDefinition[] = [
  {
    key: "name",
    label: "Nama Connector",
    required: true,
    helperText: "Harus unik, tanpa spasi berlebih.",
  },
  {
    key: "connector.class",
    label: "Jenis Connector",
    required: true,
    helperText: "Contoh: PostgresConnector, MySqlConnector, SqlServerConnector.",
  },
  {
    key: "database.hostname",
    label: "Hostname Database",
    required: true,
    helperText: "IP/domain database source.",
  },
  {
    key: "database.port",
    label: "Port Database",
    required: true,
    helperText: "Contoh: 3306, 5432, 1433.",
  },
  {
    key: "database.user",
    label: "Username Database",
    required: true,
    helperText: "User dengan izin CDC/read yang sesuai.",
  },
  {
    key: "database.password",
    label: "Password Database",
    required: true,
    type: "password",
    helperText: "Password untuk user database source.",
  },
  {
    key: "topic.prefix",
    label: "Prefix Topik",
    required: true,
    helperText: "Prefix topic Kafka untuk event CDC.",
  },
  {
    key: "table.include.list",
    label: "Table Include List",
    required: true,
    helperText: "Format umum: schema.table atau db.schema.table.",
  },
];

const sinkEssentialFields: FieldDefinition[] = [
  {
    key: "name",
    label: "Nama Connector",
    required: true,
    helperText: "Harus unik, tanpa spasi berlebih.",
  },
  {
    key: "connector.class",
    label: "Jenis Connector",
    required: true,
    helperText: "Untuk sink JDBC umumnya JdbcSinkConnector.",
  },
  {
    key: "topics",
    label: "Topik Kafka",
    required: true,
    helperText: "Bisa satu atau lebih topic dipisahkan koma.",
  },
  {
    key: "tasks.max",
    label: "Jumlah Tasks Maksimal",
    required: true,
    helperText: "Atur paralelisme task connector.",
  },
  {
    key: "connection.url",
    label: "Connection URL",
    required: true,
    helperText: "Contoh: jdbc:postgresql://host:5432/database.",
  },
  {
    key: "connection.username",
    label: "Username Database",
    required: true,
    helperText: "User target database sink.",
  },
  {
    key: "connection.password",
    label: "Password Database",
    required: true,
    type: "password",
    helperText: "Password untuk user sink.",
  },
  {
    key: "insert.mode",
    label: "Mode Insert",
    required: true,
    helperText: "Umum: insert, upsert, atau update.",
  },
  {
    key: "delete.enabled",
    label: "Penghapusan Data",
    required: true,
    helperText: "true untuk propagate delete dari source.",
  },
  {
    key: "primary.key.mode",
    label: "Primary Key Mode",
    required: true,
    helperText: "Contoh umum: record_key.",
  },
  {
    key: "primary.key.fields",
    label: "Primary Key Fields",
    required: true,
    helperText: "Kolom PK, pisahkan koma jika lebih dari satu.",
  },
];

const sourceOptionalFields: FieldDefinition[] = [
  { key: "tasks.max", label: "Jumlah Tasks Maksimal", required: false },
  { key: "database.include.list", label: "Database Include List", required: false },
  { key: "database.dbname", label: "Database Name", required: false },
  { key: "database.names", label: "Database Names", required: false },
  { key: "database.server.id", label: "Database Server ID", required: false },
  { key: "schema.include.list", label: "Schema Include List", required: false },
  { key: "slot.name", label: "Slot Name", required: false },
  { key: "plugin.name", label: "Plugin Name", required: false },
  { key: "publication.name", label: "Publication Name", required: false },
  {
    key: "publication.autocreate.mode",
    label: "Publication Autocreate Mode",
    required: false,
  },
  {
    key: "schema.history.internal.kafka.bootstrap.servers",
    label: "Schema History Kafka Bootstrap Servers",
    required: false,
  },
  {
    key: "schema.history.internal.kafka.topic",
    label: "Schema History Kafka Topic",
    required: false,
  },
  {
    key: "database.history.kafka.bootstrap.servers",
    label: "Database History Kafka Bootstrap Servers",
    required: false,
  },
  {
    key: "database.history.kafka.topic",
    label: "Database History Kafka Topic",
    required: false,
  },
  { key: "transforms", label: "Transformasi", required: false },
  { key: "snapshot.mode", label: "Snapshot Mode", required: false },
  {
    key: "snapshot.include.collection.list",
    label: "Snapshot Include Collection List",
    required: false,
  },
  { key: "snapshot.fetch.size", label: "Snapshot Fetch Size", required: false },
  {
    key: "incremental.snapshot.chunk.size",
    label: "Incremental Snapshot Chunk Size",
    required: false,
  },
  { key: "max.batch.size", label: "Ukuran Batch Maksimum", required: false },
  { key: "max.queue.size", label: "Ukuran Antrian Maksimum", required: false },
  { key: "decimal.handling.mode", label: "Decimal Handling", required: false },
  { key: "database.encrypt", label: "Database Encrypt", required: false },
  { key: "include.schema.changes", label: "Include Schema Changes", required: false },
  { key: "tombstones.on.delete", label: "Tombstones On Delete", required: false },
  { key: "time.precision.mode", label: "Time Precision Mode", required: false },
  {
    key: "timestamp.handling.mode",
    label: "Timestamp Handling Mode",
    required: false,
  },
  { key: "key.converter", label: "Key Converter", required: false },
  {
    key: "key.converter.schemas.enable",
    label: "Key Converter Schemas Enable",
    required: false,
  },
  { key: "value.converter", label: "Value Converter", required: false },
  {
    key: "value.converter.schemas.enable",
    label: "Value Converter Schemas Enable",
    required: false,
  },
  {
    key: "producer.override.compression.type",
    label: "Producer Compression Type",
    required: false,
  },
];

const sinkOptionalFields: FieldDefinition[] = [
  { key: "table.name.format", label: "Table Name Format", required: false },
  { key: "collection.name.format", label: "Collection Name Format", required: false },
  { key: "transforms", label: "Transformasi", required: false },
  { key: "schema.evolution", label: "Schema Evolution", required: false },
  { key: "batch.size", label: "Ukuran Batch", required: false },
  { key: "auto.create", label: "Auto Create", required: false },
  { key: "auto.evolve", label: "Auto Evolve", required: false },
  { key: "quote.identifiers", label: "Quote Identifiers", required: false },
  { key: "bootstrap.servers", label: "Kafka Bootstrap Servers", required: false },
  {
    key: "errors.deadletterqueue.topic.name",
    label: "Dead Letter Queue Topic",
    required: false,
  },
  {
    key: "errors.deadletterqueue.topic.replication.factor",
    label: "DLQ Replication Factor",
    required: false,
  },
  {
    key: "errors.deadletterqueue.topic.partitions",
    label: "DLQ Partitions",
    required: false,
  },
  {
    key: "errors.deadletterqueue.context.headers.enable",
    label: "DLQ Context Headers Enable",
    required: false,
  },
  { key: "errors.log.enable", label: "Errors Log Enable", required: false },
  {
    key: "errors.log.include.messages",
    label: "Errors Log Include Messages",
    required: false,
  },
  {
    key: "consumer.override.group.id",
    label: "Consumer Group ID",
    required: false,
  },
  {
    key: "consumer.override.auto.offset.reset",
    label: "Consumer Auto Offset Reset",
    required: false,
  },
  { key: "key.converter", label: "Key Converter", required: false },
  {
    key: "key.converter.schemas.enable",
    label: "Key Converter Schemas Enable",
    required: false,
  },
  { key: "value.converter", label: "Value Converter", required: false },
  {
    key: "value.converter.schemas.enable",
    label: "Value Converter Schemas Enable",
    required: false,
  },
];

export function ConfigurationForm({
  side,
  onSuccess,
  mode = "add",
  connectorName,
  initialValues,
}: ConfigurationFormProps) {
  const isSource = side === "source";
  const defaults = isSource ? defaultSourceConfig : defaultSinkConfig;
  const essentialFields = isSource ? sourceEssentialFields : sinkEssentialFields;
  const optionalFields = isSource ? sourceOptionalFields : sinkOptionalFields;
  const allFormFields = useMemo(
    () => [...essentialFields, ...optionalFields],
    [essentialFields, optionalFields]
  );
  const allFieldKeys = useMemo(
    () => new Set(allFormFields.map((field) => field.key)),
    [allFormFields]
  );

  const preservedConfig = useMemo(() => {
    if (!initialValues) {
      return {} as Record<string, string>;
    }

    return Object.fromEntries(
      Object.entries(initialValues)
        .filter(([key, value]) => !allFieldKeys.has(key) && `${value}`.trim() !== "")
        .map(([key, value]) => [key, `${value}`])
    );
  }, [allFieldKeys, initialValues]);

  const initialConfig = useMemo(
    () =>
      allFormFields.reduce<Record<string, string>>((acc, field) => {
        const defaultValue = defaults[field.key as keyof typeof defaults] ?? "";
        const initialValue = initialValues?.[field.key] ?? defaultValue;
        acc[field.key] = initialValue;
        return acc;
      }, {}),
    [allFormFields, defaults, initialValues]
  );

  const [config, setConfig] = useState<Record<string, string>>(initialConfig);
  const [isSubmitting, setIsSubmitting] = useState(false);
  const [isOptionalOpen, setIsOptionalOpen] = useState(false);

  useEffect(() => {
    setConfig(initialConfig);
  }, [initialConfig]);

  const handleChange = (key: string, value: string) => {
    setConfig((prev) => ({ ...prev, [key]: value }));
  };

  const renderField = (field: FieldDefinition) => {
    const value = config[field.key] ?? "";

    return (
      <div key={field.key}>
        <Label className="text-xs font-medium text-muted-foreground font-mono">
          {field.label}
          {field.required ? " *" : ""}
        </Label>
        <Input
          type={field.type ?? "text"}
          className="mt-1 bg-background font-mono text-sm"
          value={value}
          onChange={(e) => handleChange(field.key, e.target.value)}
          placeholder={`Enter ${field.key}`}
          disabled={mode === "edit" && field.key === "name"}
        />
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
