import { useEffect, useMemo, useState } from "react";
import { ChevronDown, Settings, Send } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from "@/components/ui/collapsible";
import { ScrollArea } from "@/components/ui/scroll-area";
import { apiUrl } from "@/lib/api";
import { toast } from "sonner";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "@/components/ui/dialog";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";

interface KafkaSinkConfigurationFormProps {
  connectHostPort: string;
  onSuccess?: (hostPort?: string) => void;
  onConnectHostPortChange?: (hostPort: string) => void;
  mode?: "add" | "edit";
  connectorName?: string;
  initialValues?: Record<string, string>;
}

type DeploymentMode = "managed_connect" | "broker_only";

interface SinkTargetRegistryItem {
  id: string;
  name: string;
  deploymentMode: DeploymentMode;
  connectUrl?: string | null;
  bootstrapServers?: string | null;
  endpointStatus?: "reachable" | "unreachable" | "unconfigured";
  connectorCount?: number;
}

interface FieldDefinition {
  key: string;
  label: string;
  required: boolean;
  type?: "text" | "password";
}

const kafkaSinkFieldHoverDocs: Record<string, string> = {
  name: "Nama unik connector mirror agar mudah dibedakan antar environment.",
  "connector.class": "Gunakan MirrorSourceConnector untuk mereplikasi topic dari source Kafka ke another Kafka.",
  "tasks.max": "Jumlah task paralel connector mirror. Umumnya dimulai dari 1.",
  "source.cluster.alias": "Alias logical untuk cluster source (dipakai di konfigurasi internal mirror).",
  "target.cluster.alias": "Alias logical untuk cluster target (dipakai di konfigurasi internal mirror).",
  "source.cluster.bootstrap.servers": "Alamat broker Kafka sumber yang akan dibaca connector.",
  "target.cluster.bootstrap.servers": "Alamat broker Kafka target tempat topic hasil replikasi dikirim.",
  topics: "Daftar topic yang akan direplikasi, dipisahkan koma jika lebih dari satu topic.",
  "key.converter": "Converter untuk key message Kafka pada connector mirror.",
  "value.converter": "Converter untuk value message Kafka pada connector mirror.",
  "emit.heartbeats.enabled": "Jika true, connector mengirim heartbeat untuk menjaga metadata sinkron.",
  "refresh.topics.enabled": "Jika true, connector akan refresh daftar topic secara berkala.",
  "refresh.topics.interval.seconds": "Interval detik untuk refresh daftar topic mirror.",
  "sync.topic.configs.enabled": "Jika true, konfigurasi topic source akan disinkronkan ke target.",
  "sync.topic.acls.enabled": "Jika true, ACL topic ikut disinkronkan (jika didukung environment).",
  "replication.policy.class": "IdentityReplicationPolicy menjaga nama topic tetap sama di cluster target.",
  sinkTargetName: "Nama sink target yang disimpan di registry backend agar tujuan sink Kafka mudah dikenali saat membuat sinkronisasi.",
  deploymentMode: "Broker dipakai untuk mendaftarkan endpoint broker tujuan lebih dulu. Sink to Kafka dipakai setelah broker target sudah terdaftar dan Kafka Connect digunakan untuk menjalankan sinkronisasi topic.",
  sinkBootstrapServers: "Daftar broker Kafka sink yang akan diregistrasikan ke backend. Nilai ini biasanya mengikuti konfigurasi broker pada KAFKA_ADVERTISED_LISTENERS agar endpoint yang diumumkan ke client tetap konsisten.",
};

const deploymentModeLabel: Record<DeploymentMode, string> = {
  managed_connect: "Sink to Kafka",
  broker_only: "Broker",
};

const essentialFields: FieldDefinition[] = [
  { key: "name", label: "Nama Connector", required: true },
  { key: "connector.class", label: "Jenis Connector", required: true },
  { key: "tasks.max", label: "Jumlah Tasks Maksimal", required: true },
  { key: "source.cluster.alias", label: "Source Cluster Alias", required: true },
  { key: "target.cluster.alias", label: "Target Cluster Alias", required: true },
  {
    key: "source.cluster.bootstrap.servers",
    label: "Source Cluster Bootstrap Servers",
    required: true,
  },
  {
    key: "target.cluster.bootstrap.servers",
    label: "Target Cluster Bootstrap Servers",
    required: true,
  },
  { key: "topics", label: "Topik Kafka", required: true },
  { key: "key.converter", label: "Key Converter", required: true },
  { key: "value.converter", label: "Value Converter", required: true },
];

const optionalFields: FieldDefinition[] = [
  { key: "emit.heartbeats.enabled", label: "Emit Heartbeats Enabled", required: false },
  { key: "refresh.topics.enabled", label: "Refresh Topics Enabled", required: false },
  {
    key: "refresh.topics.interval.seconds",
    label: "Refresh Topics Interval Seconds",
    required: false,
  },
  { key: "sync.topic.configs.enabled", label: "Sync Topic Configs Enabled", required: false },
  { key: "sync.topic.acls.enabled", label: "Sync Topic ACLs Enabled", required: false },
  {
    key: "replication.policy.class",
    label: "Replication Policy Class",
    required: false,
  },
];

const defaultConfig: Record<string, string> = {
  name: "mirror-source-a-to-sink-b",
  "connector.class": "org.apache.kafka.connect.mirror.MirrorSourceConnector",
  "tasks.max": "1",
  "source.cluster.alias": "source",
  "target.cluster.alias": "sink",
  "source.cluster.bootstrap.servers": "kafka:19092",
  "target.cluster.bootstrap.servers": "kafka-sink:29093",
  topics: "sample.TestDatabase.dbo.orders",
  "key.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",
  "value.converter": "org.apache.kafka.connect.converters.ByteArrayConverter",
  "emit.heartbeats.enabled": "true",
  "refresh.topics.enabled": "true",
  "refresh.topics.interval.seconds": "30",
  "sync.topic.configs.enabled": "true",
  "sync.topic.acls.enabled": "false",
  "replication.policy.class": "org.apache.kafka.connect.mirror.IdentityReplicationPolicy",
};

const normalizeConnectUrl = (hostPort: string) => {
  const trimmed = hostPort.trim();
  if (!trimmed) return "";
  if (trimmed.startsWith("http://") || trimmed.startsWith("https://")) {
    return trimmed.replace(/\/$/, "");
  }
  return `http://${trimmed.replace(/\/$/, "")}`;
};

const isValidHost = (value: string) => {
  const host = value.trim();
  if (!host) return false;

  const ipv4Pattern = /^(25[0-5]|2[0-4]\d|1?\d?\d)(\.(25[0-5]|2[0-4]\d|1?\d?\d)){3}$/;
  const domainPattern = /^(?=.{1,253}$)(localhost|([a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?\.)+[a-zA-Z]{2,63})$/;

  return ipv4Pattern.test(host) || domainPattern.test(host);
};

const isValidPort = (value: string) => {
  const portNum = Number(value.trim());
  return Number.isInteger(portNum) && portNum >= 1 && portNum <= 65535;
};

const connectorsApiUrl = (path: string, hostPort: string) => {
  const connectUrl = normalizeConnectUrl(hostPort);
  const separator = apiUrl(path).includes("?") ? "&" : "?";
  return `${apiUrl(path)}${separator}connect_url=${encodeURIComponent(connectUrl)}`;
};

const normalizeTopicsValue = (value: string) => value.replace(/\\\./g, ".");

const normalizeSinkTargetLabel = (value: string) => value.trim() || "-";

const normalizeDeploymentModeLabel = (value: DeploymentMode) => deploymentModeLabel[value];

export function KafkaSinkConfigurationForm({
  connectHostPort,
  onSuccess,
  onConnectHostPortChange,
  mode = "add",
  connectorName,
  initialValues,
}: KafkaSinkConfigurationFormProps) {
  const [isSubmitting, setIsSubmitting] = useState(false);
  const [isOptionalOpen, setIsOptionalOpen] = useState(false);
  const [isBrokerDialogOpen, setIsBrokerDialogOpen] = useState(false);
  const [registeredSinkTargets, setRegisteredSinkTargets] = useState<SinkTargetRegistryItem[]>([]);
  const [isRegisteredSinkTargetsLoading, setIsRegisteredSinkTargetsLoading] = useState(false);
  const [deploymentMode, setDeploymentMode] = useState<DeploymentMode>("managed_connect");
  const [connectIp, setConnectIp] = useState(() => {
    const cleaned = connectHostPort
      .replace(/^https?:\/\//, "")
      .replace(/\/$/, "");
    return cleaned.split(":")[0] || "";
  });
  const [connectPort, setConnectPort] = useState(() => {
    const cleaned = connectHostPort
      .replace(/^https?:\/\//, "")
      .replace(/\/$/, "");
    return cleaned.split(":")[1] || "";
  });
  const [sinkTargetName, setSinkTargetName] = useState(() => connectorName || defaultConfig.name);
  const [sinkBootstrapServers, setSinkBootstrapServers] = useState(() => defaultConfig["target.cluster.bootstrap.servers"]);

  const allKnownFieldKeys = useMemo(
    () => new Set(["name", ...Object.keys(defaultConfig)]),
    []
  );

  const preservedConfig = useMemo(() => {
    if (!initialValues) return {} as Record<string, string>;

    return Object.fromEntries(
      Object.entries(initialValues)
        .filter(([key, value]) => !allKnownFieldKeys.has(key) && `${value}`.trim() !== "")
        .map(([key, value]) => [key, `${value}`])
    );
  }, [allKnownFieldKeys, initialValues]);

  const [config, setConfig] = useState<Record<string, string>>(() => ({
    ...defaultConfig,
    ...initialValues,
    topics: normalizeTopicsValue(initialValues?.topics ?? defaultConfig.topics),
  }));

  useEffect(() => {
    if (mode !== "add") return;

    const fetchRegisteredSinkTargets = async () => {
      try {
        setIsRegisteredSinkTargetsLoading(true);
        const response = await fetch(apiUrl("/sink-targets"));
        if (!response.ok) throw new Error("Gagal mengambil daftar broker sink");

        const data = (await response.json()) as SinkTargetRegistryItem[];
        setRegisteredSinkTargets(data.sort((a, b) => a.name.localeCompare(b.name)));
      } catch (error) {
        console.error("Error fetching broker sink targets:", error);
        setRegisteredSinkTargets([]);
      } finally {
        setIsRegisteredSinkTargetsLoading(false);
      }
    };

    fetchRegisteredSinkTargets();
  }, [mode]);

  const handleChange = (key: string, value: string) => {
    setConfig((prev) => ({
      ...prev,
      [key]: key === "topics" ? normalizeTopicsValue(value) : value,
    }));
  };

  const renderField = (field: FieldDefinition) => {
    const value = config[field.key] ?? "";
    const placeholder = defaultConfig[field.key] || `Enter ${field.key}`;
    const hoverDoc = kafkaSinkFieldHoverDocs[field.key] || `Parameter mirror Kafka untuk field ${field.key}.`;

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
        <Input
          type={field.type ?? "text"}
          className="mt-1 bg-background font-mono text-sm"
          value={value}
          onChange={(e) => handleChange(field.key, e.target.value)}
          placeholder={placeholder}
          disabled={mode === "edit" && field.key === "name"}
        />
      </div>
    );
  };

  const handleSubmit = async () => {
    if (!sinkTargetName.trim()) {
      toast.error("Nama sink target wajib diisi");
      return;
    }

    const hostPort = `${connectIp.trim()}:${connectPort.trim()}`;
    const connectUrl = normalizeConnectUrl(hostPort);

    if (deploymentMode === "managed_connect") {
      const missingField = essentialFields.find((field) => !(config[field.key] || "").trim());
      if (missingField) {
        toast.error(`Field wajib belum diisi: ${missingField.label}`);
        return;
      }

      if (!connectUrl) {
        toast.error("IP Address:Port Kafka Connect wajib diisi");
        return;
      }

      if (!isValidHost(connectIp)) {
        toast.error("IP/Host Kafka Connect tidak valid");
        return;
      }

      if (!isValidPort(connectPort)) {
        toast.error("Port Kafka Connect harus 1-65535");
        return;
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
      if (mode === "add") {
        const sinkRegistryResponse = await fetch(apiUrl("/sink-targets"), {
          method: "POST",
          headers: {
            "Content-Type": "application/json",
          },
          body: JSON.stringify({
            name: sinkTargetName.trim(),
            deploymentMode,
            connectUrl: deploymentMode === "managed_connect" ? connectUrl : null,
            bootstrapServers: sinkBootstrapServers.trim() || null,
            description:
              deploymentMode === "broker_only"
                ? "Sink Kafka tanpa Kafka Connect"
                : `Sink Kafka managed via ${connectUrl}`,
            isActive: true,
          }),
        });

        if (!sinkRegistryResponse.ok) {
          const errorData = await sinkRegistryResponse.json().catch(() => null);
          const errorMessage = errorData?.detail || "Gagal mendaftarkan sink target";
          throw new Error(typeof errorMessage === "string" ? errorMessage : JSON.stringify(errorMessage));
        }

        if (deploymentMode === "broker_only") {
          toast.success(`Sink target ${sinkTargetName.trim()} berhasil didaftarkan sebagai broker only`);
          onSuccess?.();
          return;
        }
      }

      const requestConfig =
        mode === "edit"
          ? {
              url: connectorsApiUrl(
                `/connectors/${encodeURIComponent(targetConnectorName)}/config`,
                hostPort
              ),
              method: "PUT",
              body: JSON.stringify({ config: payload.config }),
            }
          : {
              url: connectorsApiUrl("/connectors", hostPort),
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
          (mode === "edit" ? "Gagal memperbarui connector" : "Gagal menambahkan connector");
        throw new Error(typeof errorMessage === "string" ? errorMessage : JSON.stringify(errorMessage));
      }

      toast.success(
        mode === "edit"
          ? `Connector ${targetConnectorName} berhasil diperbarui`
          : `Connector ${targetConnectorName} berhasil ditambahkan`
      );
      onConnectHostPortChange?.(hostPort);
      onSuccess?.(hostPort);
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
        <div className="flex h-8 w-8 items-center justify-center rounded-md bg-accent/10 text-accent">
          <Settings className="h-4 w-4" />
        </div>
        <div>
          <h3 className="font-semibold text-foreground">{mode === "edit" ? "Edit" : "Add"} Sink Kafka Configuration</h3>
          <p className="text-xs text-muted-foreground">Konfigurasi MirrorSourceConnector untuk sink Kafka</p>
        </div>
      </div>

      <ScrollArea className="h-[420px] pr-3">
        <div className="space-y-3">
          {mode === "add" ? (
            <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
              <div>
                <Tooltip>
                  <TooltipTrigger asChild>
                    <Label className="text-xs font-medium text-muted-foreground font-mono decoration-dotted underline-offset-4 hover:underline">
                      Nama Sink Target *
                    </Label>
                  </TooltipTrigger>
                  <TooltipContent side="top" align="start" className="max-w-xs text-xs leading-5">
                    {kafkaSinkFieldHoverDocs.sinkTargetName}
                  </TooltipContent>
                </Tooltip>
                <Input
                  type="text"
                  className="mt-1 bg-background font-mono text-sm"
                  value={sinkTargetName}
                  onChange={(e) => setSinkTargetName(e.target.value)}
                  placeholder="sink-kafka-production"
                />
              </div>
              <div>
                <Tooltip>
                  <TooltipTrigger asChild>
                    <Label className="text-xs font-medium text-muted-foreground font-mono decoration-dotted underline-offset-4 hover:underline">
                      Deployment Mode *
                    </Label>
                  </TooltipTrigger>
                  <TooltipContent side="top" align="start" className="max-w-xs text-xs leading-5">
                    {kafkaSinkFieldHoverDocs.deploymentMode}
                  </TooltipContent>
                </Tooltip>
                <Select value={deploymentMode} onValueChange={(value) => setDeploymentMode(value as DeploymentMode)}>
                  <SelectTrigger className="mt-1 bg-background font-mono text-sm">
                    <SelectValue placeholder="Pilih mode sink" />
                  </SelectTrigger>
                  <SelectContent>
                    <SelectItem value="managed_connect">{deploymentModeLabel.managed_connect}</SelectItem>
                    <SelectItem value="broker_only">{deploymentModeLabel.broker_only}</SelectItem>
                  </SelectContent>
                </Select>
              </div>
            </div>
          ) : null}

          {mode === "add" ? (
            <div>
              <Tooltip>
                <TooltipTrigger asChild>
                  <Label className="text-xs font-medium text-muted-foreground font-mono decoration-dotted underline-offset-4 hover:underline">
                    Bootstrap Servers Sink
                  </Label>
                </TooltipTrigger>
                <TooltipContent side="top" align="start" className="max-w-xs text-xs leading-5">
                  {kafkaSinkFieldHoverDocs.sinkBootstrapServers}
                </TooltipContent>
              </Tooltip>
              <Input
                type="text"
                className="mt-1 bg-background font-mono text-sm"
                value={sinkBootstrapServers}
                onChange={(e) => setSinkBootstrapServers(e.target.value)}
                placeholder="kafka-sink:29093"
              />
            </div>
          ) : null}

          {mode === "add" && deploymentMode === "managed_connect" ? (
            <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
              <div>
                <Tooltip>
                  <TooltipTrigger asChild>
                    <Label className="text-xs font-medium text-muted-foreground font-mono decoration-dotted underline-offset-4 hover:underline">
                      IP Kafka Connect *
                    </Label>
                  </TooltipTrigger>
                  <TooltipContent side="top" align="start" className="max-w-xs text-xs leading-5">
                    Endpoint host Kafka Connect yang menjalankan MirrorSourceConnector.
                  </TooltipContent>
                </Tooltip>
                <Input
                  type="text"
                  className="mt-1 bg-background font-mono text-sm"
                  value={connectIp}
                  onChange={(e) => setConnectIp(e.target.value)}
                  placeholder="76.13.198.32"
                />
              </div>
              <div>
                <Tooltip>
                  <TooltipTrigger asChild>
                    <Label className="text-xs font-medium text-muted-foreground font-mono decoration-dotted underline-offset-4 hover:underline">
                      Port Kafka Connect *
                    </Label>
                  </TooltipTrigger>
                  <TooltipContent side="top" align="start" className="max-w-xs text-xs leading-5">
                    Port REST Kafka Connect (contoh umum: 8083 atau 18083).
                  </TooltipContent>
                </Tooltip>
                <Input
                  type="text"
                  className="mt-1 bg-background font-mono text-sm"
                  value={connectPort}
                  onChange={(e) => setConnectPort(e.target.value)}
                  placeholder="18083"
                />
              </div>
            </div>
          ) : null}

          {deploymentMode === "managed_connect" ? essentialFields.map(renderField) : null}

          <Collapsible open={isOptionalOpen} onOpenChange={setIsOptionalOpen}>
            <CollapsibleTrigger asChild>
              <Button type="button" variant="outline" className="w-full justify-between font-medium">
                Field Tambahan (Opsional)
                <ChevronDown
                  className={`h-4 w-4 transition-transform ${isOptionalOpen ? "rotate-180" : ""}`}
                />
              </Button>
            </CollapsibleTrigger>
            <CollapsibleContent className="space-y-3 pt-3">
              {deploymentMode === "managed_connect" ? optionalFields.map(renderField) : (
                <div className="space-y-3">
                  <div className="rounded-md border border-border bg-muted/30 p-3 text-sm text-muted-foreground">
                    Mode Broker hanya mendaftarkan endpoint broker sink ke backend. Setelah broker target terdaftar,
                    gunakan mode Sink to Kafka untuk menjalankan sinkronisasi lewat Kafka Connect.
                  </div>

                  <div className="flex items-center justify-between gap-3 rounded-md border border-border bg-background p-3">
                    <div>
                      <p className="text-sm font-medium text-foreground">Daftar Broker</p>
                      <p className="text-xs text-muted-foreground">
                        Menampilkan semua sink target yang sudah didaftarkan, termasuk endpoint broker dan Kafka Connect.
                      </p>
                    </div>
                    <Dialog open={isBrokerDialogOpen} onOpenChange={setIsBrokerDialogOpen}>
                      <DialogTrigger asChild>
                        <Button type="button" variant="outline" size="sm">
                          Lihat Daftar Broker
                        </Button>
                      </DialogTrigger>
                      <DialogContent className="max-w-3xl">
                        <DialogHeader>
                          <DialogTitle>Daftar Broker Sink</DialogTitle>
                        </DialogHeader>
                        {isRegisteredSinkTargetsLoading ? (
                          <p className="text-sm text-muted-foreground">Memuat daftar broker...</p>
                        ) : registeredSinkTargets.length === 0 ? (
                          <p className="text-sm text-muted-foreground">Belum ada sink target yang didaftarkan.</p>
                        ) : (
                          <div className="max-h-[420px] overflow-auto rounded-md border border-border">
                            <Table>
                              <TableHeader>
                                <TableRow>
                                  <TableHead>Nama</TableHead>
                                  <TableHead>Bootstrap Servers</TableHead>
                                  <TableHead>Kafka Connect URL</TableHead>
                                  <TableHead>Mode</TableHead>
                                  <TableHead>Status</TableHead>
                                </TableRow>
                              </TableHeader>
                              <TableBody>
                                {registeredSinkTargets.map((item) => (
                                  <TableRow key={item.id}>
                                    <TableCell className="font-medium">{normalizeSinkTargetLabel(item.name)}</TableCell>
                                    <TableCell className="font-mono text-xs">
                                      {normalizeSinkTargetLabel(item.bootstrapServers || "")}
                                    </TableCell>
                                    <TableCell className="font-mono text-xs">
                                      {normalizeSinkTargetLabel(item.connectUrl || "")}
                                    </TableCell>
                                    <TableCell>{normalizeDeploymentModeLabel(item.deploymentMode)}</TableCell>
                                    <TableCell>{normalizeSinkTargetLabel(item.endpointStatus || "unconfigured")}</TableCell>
                                  </TableRow>
                                ))}
                              </TableBody>
                            </Table>
                          </div>
                        )}
                      </DialogContent>
                    </Dialog>
                  </div>

                  <div className="rounded-md border border-border">
                    <Table>
                      <TableHeader>
                        <TableRow>
                          <TableHead>Nama</TableHead>
                          <TableHead>Bootstrap Servers</TableHead>
                          <TableHead>Kafka Connect URL</TableHead>
                          <TableHead>Mode</TableHead>
                          <TableHead>Status</TableHead>
                        </TableRow>
                      </TableHeader>
                      <TableBody>
                        {isRegisteredSinkTargetsLoading ? (
                          <TableRow>
                            <TableCell colSpan={5} className="text-sm text-muted-foreground">
                              Memuat daftar broker...
                            </TableCell>
                          </TableRow>
                        ) : registeredSinkTargets.length === 0 ? (
                          <TableRow>
                            <TableCell colSpan={5} className="text-sm text-muted-foreground">
                              Belum ada sink target yang didaftarkan.
                            </TableCell>
                          </TableRow>
                        ) : (
                          registeredSinkTargets.map((item) => (
                            <TableRow key={`inline-${item.id}`}>
                              <TableCell className="font-medium">{normalizeSinkTargetLabel(item.name)}</TableCell>
                              <TableCell className="font-mono text-xs">
                                {normalizeSinkTargetLabel(item.bootstrapServers || "")}
                              </TableCell>
                              <TableCell className="font-mono text-xs">
                                {normalizeSinkTargetLabel(item.connectUrl || "")}
                              </TableCell>
                              <TableCell>{normalizeDeploymentModeLabel(item.deploymentMode)}</TableCell>
                              <TableCell>{normalizeSinkTargetLabel(item.endpointStatus || "unconfigured")}</TableCell>
                            </TableRow>
                          ))
                        )}
                      </TableBody>
                    </Table>
                  </div>
                </div>
              )}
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
            : deploymentMode === "broker_only"
              ? "Register Broker"
              : "Apply Configuration"}
      </Button>
    </div>
  );
}
