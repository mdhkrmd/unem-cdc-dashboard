import { useEffect, useMemo, useState } from "react";
import { ChevronDown, Layers, Send } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Textarea } from "@/components/ui/textarea";
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from "@/components/ui/collapsible";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { apiUrl } from "@/lib/api";
import { type Connector } from "@/lib/mock-data";
import { toast } from "sonner";

interface FlattenTopicConfigurationFormProps {
  connectors: Connector[];
  onSuccess?: () => void;
}

const FLATTEN_TYPE = "org.apache.kafka.connect.transforms.Flatten$Value";
const UNWRAP_TYPE = "io.debezium.transforms.ExtractNewRecordState";

const toTransformsArray = (value?: string) =>
  (value || "")
    .split(",")
    .map((item) => item.trim())
    .filter(Boolean);

const addSuffix = (value: string, suffix: string) => {
  const clean = value.trim();
  if (!clean) return clean;
  if (clean.endsWith(suffix)) return clean;
  return `${clean}${suffix}`;
};

const incrementServerId = (value: string) => {
  const num = Number(value);
  if (!Number.isInteger(num) || num <= 0) return value;
  return `${num + 1}`;
};

const buildFlatConfig = (
  sourceConfig: Record<string, string>,
  flatTopicPrefix: string,
  flatDelimiter: string
) => {
  const next = { ...sourceConfig };
  delete next.name;

  const transforms = toTransformsArray(next.transforms).filter(
    (item) => item !== "unwrap" && item !== "flatten"
  );
  next.transforms = [...transforms, "unwrap", "flatten"].join(",");

  next["transforms.unwrap.type"] = UNWRAP_TYPE;
  next["transforms.unwrap.drop.tombstones"] = "true";
  next["transforms.unwrap.delete.handling.mode"] = "rewrite";
  next["transforms.unwrap.add.fields"] = "op";
  next["transforms.unwrap.add.fields.prefix"] = "";

  next["transforms.flatten.type"] = FLATTEN_TYPE;
  next["transforms.flatten.delimiter"] = flatDelimiter;

  next["key.converter"] = "org.apache.kafka.connect.json.JsonConverter";
  next["value.converter"] = "org.apache.kafka.connect.json.JsonConverter";
  next["key.converter.schemas.enable"] = "false";
  next["value.converter.schemas.enable"] = "false";

  next["topic.prefix"] = flatTopicPrefix;
  next["snapshot.mode"] = "no_data";

  if (next["schema.history.internal.kafka.topic"]) {
    next["schema.history.internal.kafka.topic"] = `${flatTopicPrefix}.debezium-schema-history`;
  }

  if (next["database.history.kafka.topic"]) {
    next["database.history.kafka.topic"] = addSuffix(next["database.history.kafka.topic"], ".flat");
  }

  if (next["slot.name"]) {
    next["slot.name"] = addSuffix(next["slot.name"], "_flat");
  }

  if (next["publication.name"]) {
    next["publication.name"] = addSuffix(next["publication.name"], "_flat");
  }

  if (next["database.server.id"]) {
    next["database.server.id"] = incrementServerId(next["database.server.id"]);
  }

  return next;
};

export function FlattenTopicConfigurationForm({ connectors, onSuccess }: FlattenTopicConfigurationFormProps) {
  const sourceConnectors = useMemo(
    () => connectors.filter((item) => item.type === "source" && !!(item.topic || "").trim()),
    [connectors]
  );

  const [selectedConnectorName, setSelectedConnectorName] = useState("");
  const [flatConnectorName, setFlatConnectorName] = useState("");
  const [flatTopicPrefix, setFlatTopicPrefix] = useState("");
  const [flatDelimiter, setFlatDelimiter] = useState("_");
  const [isOpen, setIsOpen] = useState(false);
  const [isSubmitting, setIsSubmitting] = useState(false);

  const selectedConnector = useMemo(
    () => sourceConnectors.find((item) => item.name === selectedConnectorName),
    [selectedConnectorName, sourceConnectors]
  );

  useEffect(() => {
    if (!selectedConnector) {
      setFlatConnectorName("");
      setFlatTopicPrefix("");
      return;
    }

    const sourceTopic = selectedConnector.topic || "";
    const firstDotIndex = sourceTopic.indexOf(".");
    const sourcePrefix = firstDotIndex > 0 ? sourceTopic.slice(0, firstDotIndex) : sourceTopic;

    setFlatConnectorName(`${selectedConnector.name}-flat`);
    setFlatTopicPrefix(`${sourcePrefix}flat`);
  }, [selectedConnector]);

  const targetTopicPreview = useMemo(() => {
    if (!selectedConnector || !flatTopicPrefix.trim()) return "-";
    const sourceTopic = selectedConnector.topic || "";
    const firstDotIndex = sourceTopic.indexOf(".");
    const topicTail = firstDotIndex > 0 ? sourceTopic.slice(firstDotIndex + 1) : "";
    return topicTail ? `${flatTopicPrefix.trim()}.${topicTail}` : `${flatTopicPrefix.trim()}`;
  }, [flatTopicPrefix, selectedConnector]);

  const planPreview = useMemo(
    () =>
      JSON.stringify(
        {
          sourceConnector: selectedConnector?.name || "",
          sourceTopic: selectedConnector?.topic || "",
          newFlatConnectorName: flatConnectorName,
          newFlatTopicPrefix: flatTopicPrefix,
          expectedFlatTopic: targetTopicPreview,
          flattenDelimiter: flatDelimiter,
          snapshotMode: "no_data",
        },
        null,
        2
      ),
    [flatConnectorName, flatDelimiter, flatTopicPrefix, selectedConnector, targetTopicPreview]
  );

  const handleSubmit = async () => {
    if (!selectedConnector) {
      toast.error("Pilih source connector terlebih dahulu");
      return;
    }

    if (!flatConnectorName.trim()) {
      toast.error("Nama connector flatten wajib diisi");
      return;
    }

    if (!flatTopicPrefix.trim()) {
      toast.error("Topic prefix flatten wajib diisi");
      return;
    }

    if (!flatDelimiter.trim()) {
      toast.error("Delimiter flatten wajib diisi");
      return;
    }

    try {
      setIsSubmitting(true);

      const configResp = await fetch(apiUrl(`/connectors/${encodeURIComponent(selectedConnector.name)}/config`));
      if (!configResp.ok) {
        const errorData = await configResp.json().catch(() => null);
        const errorMessage = errorData?.detail?.message || errorData?.detail || "Gagal mengambil config source connector";
        throw new Error(typeof errorMessage === "string" ? errorMessage : JSON.stringify(errorMessage));
      }

      const configData = await configResp.json();
      const sourceConfig = (configData?.config || {}) as Record<string, string>;
      if (!sourceConfig["connector.class"]?.includes("debezium")) {
        throw new Error("Connector terpilih bukan Debezium source connector");
      }

      const payload = {
        name: flatConnectorName.trim(),
        config: buildFlatConfig(sourceConfig, flatTopicPrefix.trim(), flatDelimiter.trim()),
      };

      const createResp = await fetch(apiUrl("/connectors"), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });

      if (!createResp.ok) {
        const errorData = await createResp.json().catch(() => null);
        const errorMessage = errorData?.detail?.message || errorData?.detail || "Gagal membuat connector flatten";
        throw new Error(typeof errorMessage === "string" ? errorMessage : JSON.stringify(errorMessage));
      }

      toast.success(`Connector flatten ${payload.name} berhasil dibuat`);
      onSuccess?.();
    } catch (error) {
      const message = error instanceof Error ? error.message : "Unknown error";
      toast.error(`Gagal membuat connector flatten: ${message}`);
    } finally {
      setIsSubmitting(false);
    }
  };

  return (
    <div className="mt-8 rounded-lg border border-border bg-card p-5">
      <Collapsible open={isOpen} onOpenChange={setIsOpen}>
        <CollapsibleTrigger asChild>
          <Button type="button" variant="outline" className="mb-4 w-full justify-between font-medium">
            <span className="inline-flex items-center gap-2">
              <Layers className="h-4 w-4" />
              Create Flatten Topic from Existing Topic
            </span>
            <ChevronDown className={`h-4 w-4 transition-transform ${isOpen ? "rotate-180" : ""}`} />
          </Button>
        </CollapsibleTrigger>

        <CollapsibleContent>
          <p className="mb-4 text-xs text-muted-foreground">
            Buat connector Debezium turunan untuk menghasilkan topik flat dari connector source yang sudah berjalan.
          </p>

          <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
            <div>
              <Label className="text-xs font-medium text-muted-foreground font-mono">Existing Source Connector *</Label>
              <Select value={selectedConnectorName} onValueChange={setSelectedConnectorName}>
                <SelectTrigger className="mt-1 bg-background font-mono text-sm">
                  <SelectValue placeholder="Pilih source connector" />
                </SelectTrigger>
                <SelectContent>
                  {sourceConnectors.length === 0 ? (
                    <SelectItem value="__empty" disabled>
                      Tidak ada source connector
                    </SelectItem>
                  ) : (
                    sourceConnectors.map((item) => (
                      <SelectItem key={item.name} value={item.name}>
                        {item.name} ({item.topic})
                      </SelectItem>
                    ))
                  )}
                </SelectContent>
              </Select>
            </div>

            <div>
              <Label className="text-xs font-medium text-muted-foreground font-mono">Nama Connector Flatten *</Label>
              <Input
                className="mt-1 bg-background font-mono text-sm"
                value={flatConnectorName}
                onChange={(event) => setFlatConnectorName(event.target.value)}
                placeholder="mssql-source-connector-v2-flat"
              />
            </div>

            <div>
              <Label className="text-xs font-medium text-muted-foreground font-mono">Topic Prefix Flatten *</Label>
              <Input
                className="mt-1 bg-background font-mono text-sm"
                value={flatTopicPrefix}
                onChange={(event) => setFlatTopicPrefix(event.target.value)}
                placeholder="samplev2flat"
              />
            </div>

            <div>
              <Label className="text-xs font-medium text-muted-foreground font-mono">Delimiter Flatten *</Label>
              <Input
                className="mt-1 bg-background font-mono text-sm"
                value={flatDelimiter}
                onChange={(event) => setFlatDelimiter(event.target.value)}
                placeholder="_"
              />
            </div>
          </div>

          <div className="mt-3 rounded-md border bg-muted/30 p-3 text-xs">
            <p className="font-medium text-foreground">Estimasi output topic</p>
            <p className="mt-1 font-mono text-muted-foreground">{targetTopicPreview}</p>
          </div>

          <div className="mt-3">
            <Label className="text-xs font-medium text-muted-foreground font-mono">Rencana Konfigurasi</Label>
            <Textarea className="mt-1 h-40 bg-background font-mono text-xs" readOnly value={planPreview} />
          </div>

          <Button className="mt-4 w-full" onClick={handleSubmit} disabled={isSubmitting || sourceConnectors.length === 0}>
            <Send className="mr-2 h-4 w-4" />
            {isSubmitting ? "Applying..." : "Apply Flatten Connector"}
          </Button>
        </CollapsibleContent>
      </Collapsible>
    </div>
  );
}
