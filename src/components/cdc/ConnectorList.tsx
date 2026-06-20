import { useState, useEffect, useRef, useMemo } from "react";
import { Plus, Pencil, Trash2, Play, Pause, AlertCircle, Copy, RotateCcw, FilterX } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Badge } from "@/components/ui/badge";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog";
import { toast } from "sonner";
import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "@/components/ui/dialog";
import {
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "@/components/ui/tabs";
import {
  Tooltip,
  TooltipContent,
  TooltipProvider,
  TooltipTrigger,
} from "@/components/ui/tooltip";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { ConfigurationForm } from "./ConfigurationForm";
import { KafkaSinkConfigurationForm } from "./KafkaSinkConfigurationForm";
import {
  isOracleClickHouseSinkConfig,
  isOracleClickHouseSourceConfig,
  OracleClickHouseConfigurationForm,
} from "./OracleClickHouseConfigurationForm";
import { DatabaseTypeLabel } from "./DatabaseTypeIcon";
import { type Connector } from "@/lib/mock-data";
import { apiUrl } from "@/lib/api";

const KAFKA_CONNECT_HOST_PORT_STORAGE_KEY = "kafka-connect-host-port";
const KAFKA_CONNECT_HOST_PORTS_STORAGE_KEY = "kafka-connect-host-ports";
const OLD_KAFKA_CONNECT_IP = "76.13.21.134";
const DEFAULT_KAFKA_CONNECT_HOST_PORT =
  import.meta.env.VITE_DEFAULT_KAFKA_CONNECT_HOST_PORT || "localhost:18083";

const detectSourceVariant = (values?: Record<string, string>): "default" | "flat" => {
  const transforms = (values?.transforms || "").toLowerCase();
  const flattenType = (values?.["transforms.flatten.type"] || "").toLowerCase();
  const connectorName = (values?.name || "").toLowerCase();
  const topicPrefix = (values?.["topic.prefix"] || "").toLowerCase();

  if (
    transforms.split(",").map((item) => item.trim()).includes("flatten") ||
    flattenType.includes("flatten") ||
    connectorName.endsWith("-flat") ||
    topicPrefix.endsWith("flat")
  ) {
    return "flat";
  }

  return "default";
};

const mapConnectorDbType = (value: string): "postgres" | "mysql" | "mssql" | "mariadb" | "oracle" | "clickhouse" => {
  const normalized = value.toLowerCase();

  if (normalized.includes("postgres") || normalized.includes("citus")) return "postgres";
  if (normalized.includes("mariadb")) return "mariadb";
  if (normalized.includes("mysql")) return "mysql";
  if (normalized.includes("mssql") || normalized.includes("sql server") || normalized.includes("sqlserver")) {
    return "mssql";
  }
  if (normalized.includes("oracle")) return "oracle";
  if (normalized.includes("clickhouse")) return "clickhouse";
  return "postgres";
};

type KafkaSinkOutputFormat = "normal" | "flat";

interface SinkTargetRuntime {
  id: string;
  name: string;
  deploymentMode: "managed_connect" | "broker_only";
  connectUrl?: string | null;
  bootstrapServers?: string | null;
  outputFormat?: KafkaSinkOutputFormat;
  endpointStatus: "reachable" | "unreachable" | "unconfigured";
  connectorStatus: Connector["status"];
  connectorCount: number;
  mirrorConnectors: Array<{ name: string; status: Connector["status"]; topics?: string; outputFormat?: KafkaSinkOutputFormat }>;
  statusMessage?: string;
}

interface KafkaConnectorRow extends Connector {
  sinkTargetId?: string;
  deploymentMode?: SinkTargetRuntime["deploymentMode"];
  endpointStatus?: SinkTargetRuntime["endpointStatus"];
  statusMessage?: string;
  outputFormat?: KafkaSinkOutputFormat;
  isVirtual?: boolean;
}

const PAGE_SIZE_OPTIONS = ["5", "10", "25", "50"] as const;

const getPageRangeLabel = (totalItems: number, currentPage: number, pageSize: number) => {
  if (totalItems === 0) return "Showing 0-0 of 0";

  const start = (currentPage - 1) * pageSize + 1;
  const end = Math.min(currentPage * pageSize, totalItems);
  return `Showing ${start}-${end} of ${totalItems}`;
};

const migrateKafkaConnectHostPort = (hostPort: string) => {
  const trimmed = hostPort.trim();
  if (!trimmed) return DEFAULT_KAFKA_CONNECT_HOST_PORT;
  return trimmed.replaceAll(OLD_KAFKA_CONNECT_IP, DEFAULT_KAFKA_CONNECT_HOST_PORT.split(":")[0]);
};

export function ConnectorList() {
  const [connectors, setConnectors] = useState<Connector[]>([]);
  const [kafkaConnectors, setKafkaConnectors] = useState<KafkaConnectorRow[]>([]);
  const [sinkTargets, setSinkTargets] = useState<SinkTargetRuntime[]>([]);
  const [isAddConnectorOpen, setIsAddConnectorOpen] = useState(false);
  const [isAddSinkKafkaOpen, setIsAddSinkKafkaOpen] = useState(false);
  const [kafkaConnectHostPort, setKafkaConnectHostPort] = useState(() => {
    if (typeof window === "undefined") return DEFAULT_KAFKA_CONNECT_HOST_PORT;

    const storedHostPort = localStorage.getItem(KAFKA_CONNECT_HOST_PORT_STORAGE_KEY);
    if (!storedHostPort) return DEFAULT_KAFKA_CONNECT_HOST_PORT;

    const migratedHostPort = migrateKafkaConnectHostPort(storedHostPort);
    if (migratedHostPort !== storedHostPort) {
      localStorage.setItem(KAFKA_CONNECT_HOST_PORT_STORAGE_KEY, migratedHostPort);
    }

    return migratedHostPort;
  });
  const [kafkaConnectHostPorts, setKafkaConnectHostPorts] = useState<string[]>(() => {
    if (typeof window === "undefined") return [DEFAULT_KAFKA_CONNECT_HOST_PORT];

    const storedHostPorts = localStorage.getItem(KAFKA_CONNECT_HOST_PORTS_STORAGE_KEY);
    if (!storedHostPorts) {
      return Array.from(new Set([DEFAULT_KAFKA_CONNECT_HOST_PORT, kafkaConnectHostPort]));
    }

    try {
      const parsed = JSON.parse(storedHostPorts);
      if (!Array.isArray(parsed)) return [kafkaConnectHostPort];

      const cleaned = parsed
        .map((value) => migrateKafkaConnectHostPort(`${value}`))
        .map((value) => value.trim())
        .filter(Boolean);

      const unique = Array.from(
        new Set([DEFAULT_KAFKA_CONNECT_HOST_PORT, kafkaConnectHostPort, ...cleaned])
      );
      return unique.length > 0 ? unique : [kafkaConnectHostPort];
    } catch {
      return Array.from(new Set([DEFAULT_KAFKA_CONNECT_HOST_PORT, kafkaConnectHostPort]));
    }
  });
  const [connectorStatusFilter, setConnectorStatusFilter] = useState<string>("all");
  const [connectorDbTypeFilter, setConnectorDbTypeFilter] = useState<string>("all");
  const [connectorTypeFilter, setConnectorTypeFilter] = useState<string>("all");
  const [kafkaEndpointFilter, setKafkaEndpointFilter] = useState<string>("all");
  const [deleteTarget, setDeleteTarget] = useState<{ name: string; connectHostPort?: string; sinkTargetId?: string; isKafkaRow?: boolean } | null>(null);
  const [controlTarget, setControlTarget] = useState<{
    connector: KafkaConnectorRow;
    action: "pause" | "resume" | "restart";
    connectHostPort?: string;
  } | null>(null);
  const [editTarget, setEditTarget] = useState<{ connector: KafkaConnectorRow; connectHostPort?: string } | null>(null);
  const [editConfig, setEditConfig] = useState<Record<string, string> | null>(null);
  const [isEditLoading, setIsEditLoading] = useState(false);
  const [statusTarget, setStatusTarget] = useState<{ name: string; connectHostPort?: string } | null>(null);
  const [statusLog, setStatusLog] = useState<string>("");
  const [isStatusLoading, setIsStatusLoading] = useState(false);
  const [statusError, setStatusError] = useState<string | null>(null);
  const [statusFetchedAt, setStatusFetchedAt] = useState<string | null>(null);
  const [manualCopyMode, setManualCopyMode] = useState(false);
  const [isSecureContext, setIsSecureContext] = useState(true);
  const [actionLoadingKey, setActionLoadingKey] = useState<string | null>(null);
  const [addSourceTemplate, setAddSourceTemplate] = useState<"generic" | "oracle-clickhouse">("generic");
  const [addSinkTemplate, setAddSinkTemplate] = useState<"generic" | "oracle-clickhouse">("generic");
  const [connectorPage, setConnectorPage] = useState(1);
  const [connectorPageSize, setConnectorPageSize] = useState("10");
  const [kafkaPage, setKafkaPage] = useState(1);
  const [kafkaPageSize, setKafkaPageSize] = useState("10");
  const manualCopyRef = useRef<HTMLTextAreaElement | null>(null);
  const rapidRefreshRef = useRef<ReturnType<typeof setInterval> | null>(null);

  const normalizeConnectUrl = (hostPort: string) => {
    const trimmed = hostPort.trim();
    if (!trimmed) return "";
    if (trimmed.startsWith("http://") || trimmed.startsWith("https://")) {
      return trimmed.replace(/\/$/, "");
    }
    return `http://${trimmed.replace(/\/$/, "")}`;
  };

  const connectorApiUrl = (path: string, connectHostPort?: string) => {
    const connectUrl = connectHostPort ? normalizeConnectUrl(connectHostPort) : "";
    if (!connectUrl) return apiUrl(path);
    const separator = apiUrl(path).includes("?") ? "&" : "?";
    return `${apiUrl(path)}${separator}connect_url=${encodeURIComponent(connectUrl)}`;
  };

  const isKafkaSinkConnector = (connector: Connector) =>
    connector.dbType.toLowerCase() === "kafka" ||
    (connector.connectorClass || "").toLowerCase().includes("mirror");

  const normalizeHostPort = (hostPort: string) => {
    const connectUrl = normalizeConnectUrl(hostPort);
    if (!connectUrl) return "";

    try {
      return new URL(connectUrl).host;
    } catch {
      return hostPort.replace(/^https?:\/\//, "").replace(/\/$/, "").trim();
    }
  };

  const mergeHostPorts = (...hostPortGroups: string[][]) =>
    Array.from(
      new Set(
        hostPortGroups
          .flat()
          .map((value) => migrateKafkaConnectHostPort(`${value}`))
          .map(normalizeHostPort)
          .filter(Boolean)
      )
    );

  const fetchConnectors = async () => {
    try {
      const response = await fetch(apiUrl("/connectors"));
      if (!response.ok) throw new Error("Failed to fetch connectors");
      const data = await response.json();
      setConnectors(data.filter((item: Connector) => !isKafkaSinkConnector(item)));
    } catch (error) {
      console.error("Error fetching connectors:", error);
      toast.error("Gagal mengambil data connector dari backend");
    }
  };

  const fetchKafkaConnectors = async () => {
    try {
      const response = await fetch(apiUrl("/sink-targets"));
      if (!response.ok) throw new Error("Failed to fetch sink targets");

      const data = (await response.json()) as SinkTargetRuntime[];
      setSinkTargets(data);

      const rows = data.flatMap<KafkaConnectorRow>((target) => {
        const hostPort = normalizeHostPort(target.connectUrl || "") || undefined;

        if (target.mirrorConnectors.length > 0) {
          return target.mirrorConnectors.map((item) => ({
            name: item.name,
            type: "source",
            dbType: "Kafka",
            status: item.status,
            topic: item.topics || "-",
            connectorClass: "org.apache.kafka.connect.mirror.MirrorSourceConnector",
            connectHostPort: hostPort,
            sinkTargetId: target.id,
            deploymentMode: target.deploymentMode,
            endpointStatus: target.endpointStatus,
            statusMessage: target.statusMessage,
            outputFormat: item.outputFormat || target.outputFormat || "normal",
          }));
        }

        return [
          {
            name: target.name,
            type: "sink",
            dbType: "Kafka",
            status: target.connectorStatus,
            topic: target.bootstrapServers || "-",
            connectHostPort: hostPort,
            sinkTargetId: target.id,
            deploymentMode: target.deploymentMode,
            endpointStatus: target.endpointStatus,
            statusMessage: target.statusMessage,
            outputFormat: target.outputFormat || "normal",
            isVirtual: true,
          },
        ];
      });

      const deduplicatedRows = Array.from(
        rows
          .reduce((map, row) => {
            const dedupeKey = `${row.connectHostPort || "unconfigured"}::${row.name}`;
            const existing = map.get(dedupeKey);

            // Prefer real connector rows over virtual rows if the same connector appears twice.
            if (!existing || (!!existing.isVirtual && !row.isVirtual)) {
              map.set(dedupeKey, row);
            }

            return map;
          }, new Map<string, KafkaConnectorRow>())
          .values()
      );

      setKafkaConnectors(
        deduplicatedRows.sort((a, b) => {
          const hostA = a.connectHostPort || "";
          const hostB = b.connectHostPort || "";
          if (hostA !== hostB) return hostA.localeCompare(hostB);
          return a.name.localeCompare(b.name);
        })
      );
    } catch (error) {
      console.error("Error fetching kafka connectors:", error);
      setKafkaConnectors([]);
      setSinkTargets([]);
      toast.error("Gagal mengambil data sink Kafka dari backend");
    }
  };

  useEffect(() => {
    localStorage.setItem(KAFKA_CONNECT_HOST_PORT_STORAGE_KEY, kafkaConnectHostPort);
    const normalizedHostPort = normalizeHostPort(kafkaConnectHostPort);
    if (!normalizedHostPort) return;

    setKafkaConnectHostPorts((prev) => {
      const merged = mergeHostPorts(prev, [DEFAULT_KAFKA_CONNECT_HOST_PORT, normalizedHostPort]);
      if (merged.length === prev.length && merged.every((value, index) => value === prev[index])) {
        return prev;
      }
      return merged;
    });
  }, [kafkaConnectHostPort]);

  useEffect(() => {
    localStorage.setItem(KAFKA_CONNECT_HOST_PORTS_STORAGE_KEY, JSON.stringify(kafkaConnectHostPorts));
  }, [kafkaConnectHostPorts]);

  useEffect(() => {
    fetchConnectors();
    fetchKafkaConnectors();

    const interval = setInterval(() => {
      fetchConnectors();
      fetchKafkaConnectors();
    }, 5000);

    return () => clearInterval(interval);
  }, [kafkaConnectHostPorts]);

  useEffect(() => {
    setIsSecureContext(window.isSecureContext);
  }, []);

  useEffect(() => {
    return () => {
      if (rapidRefreshRef.current) {
        clearInterval(rapidRefreshRef.current);
      }
    };
  }, []);

  const kafkaEndpointOptions = useMemo(
    () => mergeHostPorts(kafkaConnectors.map((item) => item.connectHostPort || "")),
    [kafkaConnectors]
  );

  const filteredKafkaConnectors = useMemo(() => {
    if (kafkaEndpointFilter === "all") return kafkaConnectors;
    return kafkaConnectors.filter(
      (connector) => (connector.connectHostPort || "unconfigured") === kafkaEndpointFilter
    );
  }, [kafkaConnectors, kafkaEndpointFilter]);

  const editVariant = useMemo(
    () =>
      editTarget?.connector.type === "source"
        ? detectSourceVariant({
            name: editTarget.connector.name,
            ...(editConfig || {}),
          })
        : "default",
    [editConfig, editTarget]
  );
  const isEditOracleClickHouseSource = useMemo(
    () =>
      !!(
        editTarget &&
        editTarget.connector.type === "source" &&
        isOracleClickHouseSourceConfig({
          name: editTarget.connector.name,
          ...(editConfig || {}),
        })
      ),
    [editConfig, editTarget]
  );
  const isEditOracleClickHouseSink = useMemo(
    () =>
      !!(
        editTarget &&
        editTarget.connector.type === "sink" &&
        isOracleClickHouseSinkConfig({
          name: editTarget.connector.name,
          ...(editConfig || {}),
        })
      ),
    [editConfig, editTarget]
  );

  const resetConnectorFilters = () => {
    setConnectorStatusFilter("all");
    setConnectorDbTypeFilter("all");
    setConnectorTypeFilter("all");
  };

  const resetKafkaFilters = () => {
    setKafkaEndpointFilter("all");
  };

  const connectorDbTypeOptions = useMemo(
    () =>
      Array.from(new Set(connectors.map((connector) => connector.dbType).filter(Boolean))).sort((a, b) =>
        a.localeCompare(b)
      ),
    [connectors]
  );

  const filteredConnectors = useMemo(
    () =>
      connectors.filter((connector) => {
        const isStatusMatch =
          connectorStatusFilter === "all" || connector.status === connectorStatusFilter;
        const isDbTypeMatch =
          connectorDbTypeFilter === "all" || connector.dbType === connectorDbTypeFilter;
        const isTypeMatch = connectorTypeFilter === "all" || connector.type === connectorTypeFilter;

        return isStatusMatch && isDbTypeMatch && isTypeMatch;
      }),
    [connectors, connectorDbTypeFilter, connectorStatusFilter, connectorTypeFilter]
  );

  const connectorTotalPages = Math.max(1, Math.ceil(filteredConnectors.length / Number(connectorPageSize)));
  const paginatedConnectors = useMemo(() => {
    const pageSize = Number(connectorPageSize);
    const startIndex = (connectorPage - 1) * pageSize;
    return filteredConnectors.slice(startIndex, startIndex + pageSize);
  }, [connectorPage, connectorPageSize, filteredConnectors]);

  useEffect(() => {
    if (kafkaEndpointFilter !== "all" && !kafkaEndpointOptions.includes(kafkaEndpointFilter)) {
      setKafkaEndpointFilter("all");
    }
  }, [kafkaEndpointFilter, kafkaEndpointOptions]);

  useEffect(() => {
    setConnectorPage(1);
  }, [connectorStatusFilter, connectorDbTypeFilter, connectorTypeFilter, connectorPageSize]);

  useEffect(() => {
    if (connectorPage > connectorTotalPages) {
      setConnectorPage(connectorTotalPages);
    }
  }, [connectorPage, connectorTotalPages]);

  const kafkaTotalPages = Math.max(1, Math.ceil(filteredKafkaConnectors.length / Number(kafkaPageSize)));
  const paginatedKafkaConnectors = useMemo(() => {
    const pageSize = Number(kafkaPageSize);
    const startIndex = (kafkaPage - 1) * pageSize;
    return filteredKafkaConnectors.slice(startIndex, startIndex + pageSize);
  }, [filteredKafkaConnectors, kafkaPage, kafkaPageSize]);

  useEffect(() => {
    setKafkaPage(1);
  }, [kafkaEndpointFilter, kafkaPageSize]);

  useEffect(() => {
    if (kafkaPage > kafkaTotalPages) {
      setKafkaPage(kafkaTotalPages);
    }
  }, [kafkaPage, kafkaTotalPages]);

  const statusIcon = (status: string) => {
    switch (status) {
      case "running":
        return <Play className="h-3 w-3" />;
      case "paused":
        return <Pause className="h-3 w-3" />;
      case "failed":
        return <AlertCircle className="h-3 w-3" />;
      case "unknown":
      case "not_managed":
      case "connect_not_configured":
      case "not_found":
        return <AlertCircle className="h-3 w-3" />;
      default:
        return null;
    }
  };

  const statusVariant = (status: string) => {
    switch (status) {
      case "running":
        return "outline" as const;
      case "paused":
        return "outline" as const;
      case "failed":
        return "outline" as const;
      case "unknown":
      case "connect_not_configured":
      case "not_found":
      case "not_managed":
        return "outline" as const;
      default:
        return "outline" as const;
    }
  };

  const statusClassName = (status: string) => {
    switch (status) {
      case "running":
        return "border-[#16A34A] bg-[#16A34A] text-white hover:bg-[#16A34A]";
      case "paused":
        return "border-[#FACC15] bg-[#FACC15] text-[#713F12] hover:bg-[#FACC15]";
      case "failed":
        return "border-[#C44545] bg-[#C44545] text-white hover:bg-[#C44545]";
      case "unknown":
      case "connect_not_configured":
      case "not_found":
      case "not_managed":
        return "border-border bg-background text-muted-foreground hover:bg-background";
      default:
        return "border-border bg-background text-muted-foreground hover:bg-background";
    }
  };

  const actionButtonClassName =
    "h-8 w-8 text-muted-foreground hover:bg-primary/10 hover:text-primary disabled:hover:bg-transparent disabled:hover:text-muted-foreground";

  const deleteActionButtonClassName =
    "h-8 w-8 text-[#C44545] hover:bg-[#C44545]/10 hover:text-[#C44545] disabled:hover:bg-transparent disabled:hover:text-[#C44545]";

  const isRegistryManagedKafkaRow = (connector: KafkaConnectorRow) =>
    connector.dbType === "Kafka" && !!connector.sinkTargetId;

  const findKafkaConnectorRow = (
    name: string,
    connectHostPort?: string,
    sinkTargetId?: string
  ) =>
    kafkaConnectors.find(
      (item) =>
        item.name === name &&
        (item.connectHostPort || undefined) === (connectHostPort || undefined) &&
        (sinkTargetId ? item.sinkTargetId === sinkTargetId : true)
    );

  const handleDelete = async (
    name: string,
    connectHostPort?: string,
    sinkTargetId?: string,
    isKafkaRow?: boolean
  ) => {
    try {
      const kafkaRow = isKafkaRow
        ? findKafkaConnectorRow(name, connectHostPort, sinkTargetId)
        : undefined;
      const shouldDeleteRuntimeConnector = !isKafkaRow || (!!connectHostPort && !kafkaRow?.isVirtual);

      if (shouldDeleteRuntimeConnector) {
        const response = await fetch(
          connectorApiUrl(`/connectors/${encodeURIComponent(name)}`, connectHostPort),
          { method: "DELETE" }
        );

        if (!response.ok) {
          const errorData = await response.json().catch(() => null);
          const errorMessage =
            errorData?.detail?.message ||
            errorData?.detail ||
            "Gagal menghapus connector";
          throw new Error(
            typeof errorMessage === "string"
              ? errorMessage
              : JSON.stringify(errorMessage)
          );
        }
      }

      if (isKafkaRow && sinkTargetId) {
        const sinkTargetResponse = await fetch(apiUrl(`/sink-targets/${encodeURIComponent(sinkTargetId)}`), {
          method: "DELETE",
        });

        if (!sinkTargetResponse.ok) {
          const errorData = await sinkTargetResponse.json().catch(() => null);
          const errorMessage =
            errorData?.detail ||
            "Gagal menghapus sink target";
          throw new Error(
            typeof errorMessage === "string"
              ? errorMessage
              : JSON.stringify(errorMessage)
          );
        }
      }

      setDeleteTarget(null);
      toast.success(
        isKafkaRow
          ? `Sink Kafka "${name}" berhasil dihapus`
          : `Connector "${name}" berhasil dihapus`
      );
      if (isKafkaRow || connectHostPort) {
        await fetchKafkaConnectors();
      } else {
        await fetchConnectors();
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : "Unknown error";
      toast.error(`Gagal menghapus connector: ${message}`);
    }
  };

  const handleOpenEdit = async (connector: KafkaConnectorRow, connectHostPort?: string) => {
    if (connector.isVirtual || (isRegistryManagedKafkaRow(connector) && !connectHostPort)) {
      toast.info(connector.statusMessage || "Sink ini belum punya Kafka Connect yang bisa diedit");
      return;
    }

    setEditTarget({ connector, connectHostPort });
    setEditConfig(null);
    setIsEditLoading(true);

    try {
      const response = await fetch(
        connectorApiUrl(`/connectors/${encodeURIComponent(connector.name)}/config`, connectHostPort)
      );

      if (!response.ok) {
        const errorData = await response.json().catch(() => null);
        const errorMessage =
          errorData?.detail?.message ||
          errorData?.detail ||
          "Gagal mengambil konfigurasi connector";
        throw new Error(
          typeof errorMessage === "string"
            ? errorMessage
            : JSON.stringify(errorMessage)
        );
      }

      const data = await response.json();
      setEditConfig(data?.config ?? {});
    } catch (error) {
      const message = error instanceof Error ? error.message : "Unknown error";
      toast.error(`Gagal membuka form edit: ${message}`);
      setEditTarget(null);
    } finally {
      setIsEditLoading(false);
    }
  };

  const handleEditSuccess = async () => {
    setEditTarget(null);
    setEditConfig(null);
    await fetchConnectors();
    await fetchKafkaConnectors();
  };

  const triggerRapidRefresh = (connectHostPort?: string) => {
    if (rapidRefreshRef.current) {
      clearInterval(rapidRefreshRef.current);
      rapidRefreshRef.current = null;
    }

    let refreshCount = 0;
    rapidRefreshRef.current = setInterval(() => {
      refreshCount += 1;
      if (connectHostPort) {
        fetchKafkaConnectors();
      } else {
        fetchConnectors();
      }

      if (refreshCount >= 5 && rapidRefreshRef.current) {
        clearInterval(rapidRefreshRef.current);
        rapidRefreshRef.current = null;
      }
    }, 1000);
  };

  const handleConnectorControl = async (
    connector: KafkaConnectorRow,
    action: "pause" | "resume" | "restart",
    connectHostPort?: string
  ) => {
    if (action === "resume" && connector.status === "running") {
      toast.info(`Connector "${connector.name}" sedang berjalan`);
      return;
    }

    if (action === "pause" && connector.status === "paused") {
      toast.info(`Connector "${connector.name}" sedang di-pause`);
      return;
    }

    if (connector.isVirtual || (isRegistryManagedKafkaRow(connector) && !connectHostPort)) {
      toast.info(connector.statusMessage || "Sink ini belum punya Kafka Connect yang bisa dikontrol");
      return;
    }

    const loadingKey = `${connector.name}:${action}`;
    setActionLoadingKey(loadingKey);

    try {
      const method = action === "restart" ? "POST" : "PUT";
      const response = await fetch(
        connectorApiUrl(`/connectors/${encodeURIComponent(connector.name)}/${action}`, connectHostPort),
        { method }
      );

      if (!response.ok) {
        const errorData = await response.json().catch(() => null);
        const errorMessage =
          errorData?.detail?.message ||
          errorData?.detail ||
          `Gagal ${action} connector`;
        throw new Error(
          typeof errorMessage === "string"
            ? errorMessage
            : JSON.stringify(errorMessage)
        );
      }

      if (action === "pause") {
        toast.success(`Connector "${connector.name}" berhasil di-pause. CDC berhenti sementara.`);
      } else if (action === "resume") {
        toast.success(`Connector "${connector.name}" berhasil di-resume. CDC berjalan kembali.`);
      } else {
        toast.success(`Connector "${connector.name}" berhasil di-restart.`);
      }

      if (connectHostPort) {
        await fetchKafkaConnectors();
      } else {
        await fetchConnectors();
      }
      triggerRapidRefresh(connectHostPort);
    } catch (error) {
      const message = error instanceof Error ? error.message : "Unknown error";
      toast.error(`Gagal ${action} connector: ${message}`);
    } finally {
      setActionLoadingKey((prev) => (prev === loadingKey ? null : prev));
    }
  };

  const handleOpenControlConfirm = (
    connector: KafkaConnectorRow,
    action: "pause" | "resume" | "restart",
    connectHostPort?: string
  ) => {
    if (action === "resume" && connector.status === "running") {
      toast.info(`Connector "${connector.name}" sedang berjalan`);
      return;
    }

    if (action === "pause" && connector.status === "paused") {
      toast.info(`Connector "${connector.name}" sedang di-pause`);
      return;
    }

    if (connector.isVirtual || (isRegistryManagedKafkaRow(connector) && !connectHostPort)) {
      toast.info(connector.statusMessage || "Sink ini belum punya Kafka Connect yang bisa dikontrol");
      return;
    }

    setControlTarget({ connector, action, connectHostPort });
  };

  const handleOpenStatus = async (connectorName: string, connectHostPort?: string) => {
    const virtualKafkaRow = kafkaConnectors.find(
      (item) =>
        item.name === connectorName &&
        (item.connectHostPort || undefined) === (connectHostPort || undefined) &&
        item.isVirtual
    );

    if (virtualKafkaRow) {
      setStatusTarget({ name: connectorName, connectHostPort });
      setStatusLog(
        JSON.stringify(
          { message: virtualKafkaRow.statusMessage || "Kafka Connect belum dikonfigurasi untuk sink ini." },
          null,
          2
        )
      );
      setStatusError(null);
      setStatusFetchedAt(new Date().toLocaleString());
      setManualCopyMode(false);
      setIsStatusLoading(false);
      return;
    }

    setStatusTarget({ name: connectorName, connectHostPort });
    setStatusLog("");
    setStatusError(null);
    setStatusFetchedAt(null);
    setManualCopyMode(false);
    setIsStatusLoading(true);

    try {
      const response = await fetch(
        connectorApiUrl(`/connectors/${encodeURIComponent(connectorName)}/status`, connectHostPort)
      );

      if (!response.ok) {
        const errorData = await response.json().catch(() => null);
        const errorMessage =
          errorData?.detail?.message ||
          errorData?.detail ||
          "Gagal mengambil status connector";
        throw new Error(
          typeof errorMessage === "string"
            ? errorMessage
            : JSON.stringify(errorMessage)
        );
      }

      const data = await response.json();
      setStatusLog(JSON.stringify(data, null, 2));
      setStatusFetchedAt(new Date().toLocaleString());
    } catch (error) {
      const message = error instanceof Error ? error.message : "Unknown error";
      setStatusError(message);
      toast.error(`Gagal mengambil log status: ${message}`);
    } finally {
      setIsStatusLoading(false);
    }
  };

  const highlightStatusLine = (line: string, lineIndex: number) => {
    const parts = line.split(/\b(RUNNING|FAILED|PAUSED)\b/g);

    return (
      <div key={`line-${lineIndex}`}>
        {parts.map((part, partIndex) => {
          if (part === "RUNNING") {
            return (
              <span key={`part-${lineIndex}-${partIndex}`} className="font-semibold text-emerald-600">
                {part}
              </span>
            );
          }

          if (part === "FAILED") {
            return (
              <span key={`part-${lineIndex}-${partIndex}`} className="font-semibold text-red-600">
                {part}
              </span>
            );
          }

          if (part === "PAUSED") {
            return (
              <span key={`part-${lineIndex}-${partIndex}`} className="font-semibold text-amber-600">
                {part}
              </span>
            );
          }

          return <span key={`part-${lineIndex}-${partIndex}`}>{part}</span>;
        })}
      </div>
    );
  };

  const handleCopyStatusLog = async () => {
    if (!statusLog) return;

    try {
      if (navigator.clipboard && isSecureContext) {
        await navigator.clipboard.writeText(statusLog);
        toast.success("JSON status berhasil disalin");
      } else {
        setManualCopyMode(true);
        toast.info("Clipboard dibatasi (non-HTTPS). Tekan Ctrl+C pada teks yang terseleksi.");
      }
    } catch {
      toast.error("Gagal menyalin JSON status");
    }
  };

  useEffect(() => {
    if (manualCopyMode && manualCopyRef.current) {
      manualCopyRef.current.focus();
      manualCopyRef.current.select();
    }
  }, [manualCopyMode, statusLog]);

  return (
    <TooltipProvider delayDuration={150}>
      <section>
      <div className="mb-4 flex items-center justify-between">
        <div>
          <h2 className="text-xl font-semibold text-foreground">List All Connectors</h2>
          <p className="text-sm text-muted-foreground">
            Daftar connector CDC yang terdaftar
          </p>
        </div>
        <Dialog
          open={isAddConnectorOpen}
          onOpenChange={(open) => {
            setIsAddConnectorOpen(open);
            if (!open) {
              setAddSourceTemplate("generic");
              setAddSinkTemplate("generic");
            }
          }}
        >
          <DialogTrigger asChild>
            <Button size="sm">
              <Plus className="mr-2 h-4 w-4" />
              Add Connector
            </Button>
          </DialogTrigger>
            <DialogContent className="max-w-5xl">
              <DialogHeader>
                <DialogTitle>Add New Connector</DialogTitle>
              </DialogHeader>
            <Tabs defaultValue="source" className="w-full">
              <TabsList className="grid w-full grid-cols-3">
                <TabsTrigger value="source-flat">Source Configuration Flat JSON</TabsTrigger>
                <TabsTrigger value="source">Source Configuration</TabsTrigger>
                <TabsTrigger value="sink">Sink Configuration</TabsTrigger>
              </TabsList>
              <TabsContent value="source-flat">
                <ConfigurationForm
                  side="source"
                  variant="flat"
                  onSuccess={() => {
                    fetchConnectors();
                    setIsAddConnectorOpen(false);
                  }}
                />
              </TabsContent>
              <TabsContent value="source">
                <ConfigurationForm
                  side="source"
                  specialTemplate={addSourceTemplate}
                  onSpecialTemplateChange={setAddSourceTemplate}
                  specialTemplateConfig={{
                    enabledDbType: "oracle",
                    title: "Template Source",
                    description: "Pilih form generik atau template khusus Oracle ke ClickHouse.",
                    genericLabel: "Generic Source",
                    specialLabel: "Oracle -> ClickHouse Source",
                  }}
                  embeddedSpecialForm={
                    <OracleClickHouseConfigurationForm
                      side="source"
                      embedded
                      onSuccess={() => {
                        fetchConnectors();
                        setIsAddConnectorOpen(false);
                      }}
                    />
                  }
                  onSuccess={() => {
                    fetchConnectors();
                    setIsAddConnectorOpen(false);
                  }}
                />
              </TabsContent>
              <TabsContent value="sink">
                <ConfigurationForm
                  side="sink"
                  specialTemplate={addSinkTemplate}
                  onSpecialTemplateChange={setAddSinkTemplate}
                  specialTemplateConfig={{
                    enabledDbType: "clickhouse",
                    title: "Template Sink",
                    description: "Pilih form generik atau template khusus ClickHouse dari Oracle.",
                    genericLabel: "Generic Sink",
                    specialLabel: "ClickHouse <- Oracle Sink",
                  }}
                  embeddedSpecialForm={
                    <OracleClickHouseConfigurationForm
                      side="sink"
                      embedded
                      onSuccess={() => {
                        fetchConnectors();
                        setIsAddConnectorOpen(false);
                      }}
                    />
                  }
                  onSuccess={() => {
                    fetchConnectors();
                    setIsAddConnectorOpen(false);
                  }}
                />
              </TabsContent>
            </Tabs>
          </DialogContent>
        </Dialog>

        <Dialog open={!!editTarget} onOpenChange={(open) => !open && setEditTarget(null)}>
          <DialogContent className="max-w-4xl">
            <DialogHeader>
              <DialogTitle>
                {isEditOracleClickHouseSource
                  ? "Edit Source Oracle -> ClickHouse"
                  : isEditOracleClickHouseSink
                    ? "Edit Sink ClickHouse <- Oracle"
                    : editTarget?.connector.type === "source"
                  ? editVariant === "flat"
                    ? "Edit Source Flat Configuration"
                    : "Edit Source Configuration"
                  : "Edit Sink Configuration"}
              </DialogTitle>
            </DialogHeader>

            {isEditLoading || !editConfig || !editTarget ? (
              <div className="py-8 text-sm text-muted-foreground">Memuat konfigurasi connector...</div>
            ) : (
              isKafkaSinkConnector(editTarget.connector) ? (
                <KafkaSinkConfigurationForm
                  mode="edit"
                  connectHostPort={editTarget.connectHostPort || kafkaConnectHostPort}
                  connectorName={editTarget.connector.name}
                  initialValues={{ name: editTarget.connector.name, ...editConfig }}
                  onSuccess={handleEditSuccess}
                />
              ) : isEditOracleClickHouseSource || isEditOracleClickHouseSink ? (
                <OracleClickHouseConfigurationForm
                  mode="edit"
                  side={isEditOracleClickHouseSource ? "source" : "sink"}
                  connectorName={editTarget.connector.name}
                  initialValues={{ name: editTarget.connector.name, ...editConfig }}
                  onSuccess={handleEditSuccess}
                />
              ) : (
                <ConfigurationForm
                  mode="edit"
                  side={editTarget.connector.type === "sink" ? "sink" : "source"}
                  variant={editVariant}
                  connectorName={editTarget.connector.name}
                  initialValues={{ name: editTarget.connector.name, ...editConfig }}
                  preferredDbType={mapConnectorDbType(editTarget.connector.dbType)}
                  onSuccess={handleEditSuccess}
                />
              )
            )}
          </DialogContent>
        </Dialog>

        <Dialog
          open={!!statusTarget}
          onOpenChange={(open) => {
            if (!open) {
              setStatusTarget(null);
              setStatusLog("");
              setStatusError(null);
              setStatusFetchedAt(null);
              setManualCopyMode(false);
            }
          }}
        >
          <DialogContent className="max-w-3xl">
            <DialogHeader className="space-y-2">
              <DialogTitle>
                Connector Status Log
                {statusTarget ? `: ${statusTarget.name}` : ""}
              </DialogTitle>

              <div className="flex flex-wrap items-center justify-between gap-2">
                <span className="text-xs text-muted-foreground">
                  {statusFetchedAt ? `Last fetched: ${statusFetchedAt}` : "Last fetched: -"}
                </span>
                <Button
                  type="button"
                  size="sm"
                  variant="outline"
                  className="h-8"
                  onClick={handleCopyStatusLog}
                  disabled={!statusLog || isStatusLoading || !!statusError}
                >
                  <Copy className="mr-2 h-3.5 w-3.5" />
                  Copy JSON
                </Button>
              </div>
            </DialogHeader>

            {isStatusLoading ? (
              <div className="py-8 text-sm text-muted-foreground">Memuat log status connector...</div>
            ) : statusError ? (
              <div className="rounded-md border border-destructive/40 bg-destructive/10 p-3 text-sm text-destructive">
                {statusError}
              </div>
            ) : (
              <pre className="max-h-[60vh] overflow-auto rounded-md border bg-muted/30 p-3 text-xs leading-5">
                {statusLog.split("\n").map((line, lineIndex) => highlightStatusLine(line, lineIndex))}
              </pre>
            )}

            {!isStatusLoading && !statusError && manualCopyMode ? (
              <div className="space-y-2">
                <p className="text-xs text-muted-foreground">
                  Mode manual aktif (non-HTTPS). Teks sudah terseleksi, tekan Ctrl+C lalu paste.
                </p>
                <textarea
                  ref={manualCopyRef}
                  readOnly
                  value={statusLog}
                  className="h-28 w-full rounded-md border bg-background p-2 font-mono text-xs"
                />
              </div>
            ) : null}
          </DialogContent>
        </Dialog>
      </div>

      <div className="mb-3 flex flex-wrap items-center justify-between gap-2 rounded-md border border-border/70 bg-muted/20 p-2">
        <div className="flex flex-wrap items-center gap-2">
          <Select value={connectorStatusFilter} onValueChange={setConnectorStatusFilter}>
            <SelectTrigger className="h-8 w-[130px] bg-background text-xs">
              <SelectValue placeholder="Status" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="all">All Status</SelectItem>
              <SelectItem value="running">Running</SelectItem>
              <SelectItem value="paused">Paused</SelectItem>
              <SelectItem value="failed">Failed</SelectItem>
            </SelectContent>
          </Select>

          <Select value={connectorDbTypeFilter} onValueChange={setConnectorDbTypeFilter}>
            <SelectTrigger className="h-8 w-[170px] bg-background text-xs">
              <SelectValue placeholder="Database" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="all">All Database</SelectItem>
              {connectorDbTypeOptions.map((dbType) => (
                <SelectItem key={`db-filter-${dbType}`} value={dbType}>
                  {dbType}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>

          <Select value={connectorTypeFilter} onValueChange={setConnectorTypeFilter}>
            <SelectTrigger className="h-8 w-[120px] bg-background text-xs">
              <SelectValue placeholder="Tipe" />
            </SelectTrigger>
            <SelectContent>
              <SelectItem value="all">All Type</SelectItem>
              <SelectItem value="source">Source</SelectItem>
              <SelectItem value="sink">Sink</SelectItem>
            </SelectContent>
          </Select>

          <Button
            type="button"
            variant="outline"
            size="sm"
            className="h-8 px-2 text-xs"
            onClick={resetConnectorFilters}
            disabled={
              connectorStatusFilter === "all" &&
              connectorDbTypeFilter === "all" &&
              connectorTypeFilter === "all"
            }
          >
            <FilterX className="mr-1.5 h-3.5 w-3.5" />
            Reset Filter
          </Button>
        </div>

        <span className="text-xs text-muted-foreground">
          Menampilkan {filteredConnectors.length} dari {connectors.length} connector
        </span>
      </div>

      <div className="rounded-lg border border-border bg-card overflow-hidden">
        <Table>
          <TableHeader>
              <TableRow className="bg-muted/50">
                <TableHead className="font-medium">Nama Connector</TableHead>
                <TableHead className="font-medium">Tipe</TableHead>
                <TableHead className="font-medium">Topik</TableHead>
                <TableHead className="font-medium">Database</TableHead>
                <TableHead className="font-medium">Status</TableHead>
                <TableHead className="text-right font-medium">Actions</TableHead>
              </TableRow>
          </TableHeader>
          <TableBody>
            {paginatedConnectors.map((connector) => (
              <TableRow key={connector.name} className="hover:bg-muted/30">
                <TableCell className="font-mono text-sm">{connector.name}</TableCell>
                <TableCell>
                  <Badge variant="outline" className="capitalize">
                    {connector.type}
                  </Badge>
                </TableCell>
                <TableCell className="font-mono text-sm text-muted-foreground">
                  {connector.topic || "-"}
                </TableCell>
                <TableCell className="text-sm text-muted-foreground">
                  <DatabaseTypeLabel type={connector.dbType} />
                </TableCell>
                <TableCell>
                  <Badge
                    variant={statusVariant(connector.status)}
                    className={`gap-1 capitalize ${statusClassName(connector.status)}`}
                    role="button"
                    tabIndex={0}
                    onClick={() => handleOpenStatus(connector.name)}
                    onKeyDown={(event) => {
                      if (event.key === "Enter" || event.key === " ") {
                        event.preventDefault();
                        handleOpenStatus(connector.name);
                      }
                    }}
                  >
                    {statusIcon(connector.status)}
                    {connector.status}
                  </Badge>
                </TableCell>
                <TableCell className="text-right">
                  <div className="flex justify-end gap-1">
                    <Tooltip>
                      <TooltipTrigger asChild>
                        <span className="inline-flex">
                          <Button
                            variant="ghost"
                            size="icon"
                            className={actionButtonClassName}
                            aria-label="Pause connector"
                            disabled={
                              actionLoadingKey === `${connector.name}:pause` ||
                              connector.status === "paused"
                            }
                            onClick={() => handleOpenControlConfirm(connector, "pause")}
                          >
                            <span
                              aria-hidden="true"
                              className="inline-flex w-3 items-center justify-center text-[11px] font-semibold leading-none"
                            >
                              ▐▐
                            </span>
                          </Button>
                        </span>
                      </TooltipTrigger>
                      <TooltipContent>Jeda</TooltipContent>
                    </Tooltip>
                    <Tooltip>
                      <TooltipTrigger asChild>
                        <span className="inline-flex">
                          <Button
                            variant="ghost"
                            size="icon"
                            className={actionButtonClassName}
                            aria-label="Resume connector"
                            disabled={
                              actionLoadingKey === `${connector.name}:resume` ||
                              connector.status === "running"
                            }
                            onClick={() => handleOpenControlConfirm(connector, "resume")}
                          >
                            <span
                              aria-hidden="true"
                              className="inline-flex w-3 items-center justify-center text-[11px] font-semibold leading-none"
                            >
                              ▶
                            </span>
                          </Button>
                        </span>
                      </TooltipTrigger>
                      <TooltipContent>Lanjutkan</TooltipContent>
                    </Tooltip>
                    <Tooltip>
                      <TooltipTrigger asChild>
                        <span className="inline-flex">
                          <Button
                            variant="ghost"
                            size="icon"
                            className={actionButtonClassName}
                            aria-label="Restart connector"
                            disabled={actionLoadingKey === `${connector.name}:restart`}
                            onClick={() => handleOpenControlConfirm(connector, "restart")}
                          >
                            <RotateCcw className="h-3.5 w-3.5" />
                          </Button>
                        </span>
                      </TooltipTrigger>
                      <TooltipContent>Restart</TooltipContent>
                    </Tooltip>
                    <Tooltip>
                      <TooltipTrigger asChild>
                        <Button
                          variant="ghost"
                          size="icon"
                          className={actionButtonClassName}
                          aria-label="Edit connector"
                          onClick={() => handleOpenEdit(connector)}
                        >
                          <Pencil className="h-3.5 w-3.5" />
                        </Button>
                      </TooltipTrigger>
                      <TooltipContent>Ubah</TooltipContent>
                    </Tooltip>
                    <Tooltip>
                      <TooltipTrigger asChild>
                        <Button
                          variant="ghost"
                          size="icon"
                          className={deleteActionButtonClassName}
                          aria-label="Delete connector"
                          onClick={() => setDeleteTarget({ name: connector.name })}
                        >
                          <Trash2 className="h-3.5 w-3.5" />
                        </Button>
                      </TooltipTrigger>
                      <TooltipContent>Hapus</TooltipContent>
                    </Tooltip>
                  </div>
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </div>
      <div className="mt-3 flex flex-col gap-3 rounded-md border border-border/70 bg-muted/10 px-3 py-2 sm:flex-row sm:items-center sm:justify-between">
        <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
          <span>{getPageRangeLabel(filteredConnectors.length, connectorPage, Number(connectorPageSize))}</span>
          <span className="hidden sm:inline">|</span>
          <span>Total pages: {connectorTotalPages}</span>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <div className="flex items-center gap-2">
            <span className="text-xs text-muted-foreground">Rows per page</span>
            <Select value={connectorPageSize} onValueChange={setConnectorPageSize}>
              <SelectTrigger className="h-8 w-[88px] bg-background text-xs">
                <SelectValue placeholder="10" />
              </SelectTrigger>
              <SelectContent>
                {PAGE_SIZE_OPTIONS.map((size) => (
                  <SelectItem key={`connector-page-size-${size}`} value={size}>
                    {size}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
          </div>
          <Button
            type="button"
            variant="outline"
            size="sm"
            className="h-8 px-3 text-xs"
            onClick={() => setConnectorPage((page) => Math.max(1, page - 1))}
            disabled={connectorPage <= 1}
          >
            Previous
          </Button>
          <Button
            type="button"
            variant="outline"
            size="sm"
            className="h-8 px-3 text-xs"
            onClick={() => setConnectorPage((page) => Math.min(connectorTotalPages, page + 1))}
            disabled={connectorPage >= connectorTotalPages}
          >
            Next
          </Button>
        </div>
      </div>
      <div className="mt-8">
        <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
          <div>
            <h2 className="text-xl font-semibold text-foreground">List All Sink Kafka Connectors</h2>
            <p className="text-sm text-muted-foreground">
              Daftar sink Kafka dari registry backend dan MirrorSourceConnector yang terdeteksi ({sinkTargets.length} sink target)
            </p>
          </div>
          <div className="flex items-center gap-2">
            <Dialog open={isAddSinkKafkaOpen} onOpenChange={setIsAddSinkKafkaOpen}>
              <DialogTrigger asChild>
                <Button size="sm">
                  <Plus className="mr-2 h-4 w-4" />
                  Add Sink Kafka
                </Button>
              </DialogTrigger>
              <DialogContent className="max-w-2xl">
                <DialogHeader>
                  <DialogTitle>Add New Sink Kafka Connector</DialogTitle>
                </DialogHeader>
                <KafkaSinkConfigurationForm
                  connectHostPort={kafkaConnectHostPort}
                  onConnectHostPortChange={setKafkaConnectHostPort}
                  onSuccess={(hostPort) => {
                    fetchKafkaConnectors(hostPort || kafkaConnectHostPort);
                    setIsAddSinkKafkaOpen(false);
                  }}
                />
              </DialogContent>
            </Dialog>
          </div>
        </div>

        <div className="mb-3 flex flex-wrap items-center justify-between gap-2 rounded-md border border-border/70 bg-muted/20 p-2">
          <div className="flex flex-wrap items-center gap-2">
            <Select value={kafkaEndpointFilter} onValueChange={setKafkaEndpointFilter}>
              <SelectTrigger className="h-8 w-[220px] bg-background font-mono text-xs">
                <SelectValue placeholder="Endpoint" />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="all">All Endpoints</SelectItem>
                {kafkaEndpointOptions.map((hostPort) => (
                  <SelectItem key={`filter-${hostPort}`} value={hostPort}>
                    {hostPort}
                  </SelectItem>
                ))}
                {kafkaConnectors.some((item) => !item.connectHostPort) ? (
                  <SelectItem value="unconfigured">Unconfigured</SelectItem>
                ) : null}
              </SelectContent>
            </Select>

            <Button
              type="button"
              variant="outline"
              size="sm"
              className="h-8 px-2 text-xs"
              onClick={resetKafkaFilters}
              disabled={kafkaEndpointFilter === "all"}
            >
              <FilterX className="mr-1.5 h-3.5 w-3.5" />
              Reset Filter
            </Button>
          </div>

          <span className="text-xs text-muted-foreground">
            Menampilkan {filteredKafkaConnectors.length} dari {kafkaConnectors.length} sink / connector
          </span>
        </div>

        <div className="rounded-lg border border-border bg-card overflow-hidden">
          <Table>
            <TableHeader>
              <TableRow className="bg-muted/50">
                <TableHead className="font-medium">Nama Sink / Connector</TableHead>
                <TableHead className="font-medium">Tipe</TableHead>
                <TableHead className="font-medium">Format</TableHead>
                <TableHead className="font-medium">Topik / Bootstrap</TableHead>
                <TableHead className="font-medium">IP Address:Port</TableHead>
                <TableHead className="font-medium">Status</TableHead>
                <TableHead className="text-right font-medium">Actions</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {paginatedKafkaConnectors.map((connector) => {
                const rowConnectHostPort = connector.connectHostPort;

                return (
                <TableRow key={`kafka-${rowConnectHostPort}-${connector.name}`} className="hover:bg-muted/30">
                  <TableCell className="font-mono text-sm">{connector.name}</TableCell>
                  <TableCell>
                    <Badge variant="outline" className="capitalize">
                      {connector.type}
                    </Badge>
                  </TableCell>
                  <TableCell>
                    <Badge variant={connector.outputFormat === "flat" ? "default" : "outline"} className="capitalize">
                      {connector.outputFormat === "flat" ? "Flat JSON" : "Normal JSON"}
                    </Badge>
                  </TableCell>
                  <TableCell className="font-mono text-sm text-muted-foreground">
                    {connector.topic || "-"}
                  </TableCell>
                  <TableCell className="font-mono text-sm text-muted-foreground">
                    {rowConnectHostPort || "-"}
                  </TableCell>
                  <TableCell>
                    <Badge
                      variant={statusVariant(connector.status)}
                      className={`gap-1 capitalize ${statusClassName(connector.status)}`}
                      role="button"
                      tabIndex={0}
                      onClick={() => handleOpenStatus(connector.name, rowConnectHostPort)}
                      onKeyDown={(event) => {
                        if (event.key === "Enter" || event.key === " ") {
                          event.preventDefault();
                          handleOpenStatus(connector.name, rowConnectHostPort);
                        }
                      }}
                    >
                      {statusIcon(connector.status)}
                      {connector.status.replaceAll("_", " ")}
                    </Badge>
                  </TableCell>
                  <TableCell className="text-right">
                    <div className="flex justify-end gap-1">
                      <Tooltip>
                        <TooltipTrigger asChild>
                          <span className="inline-flex">
                            <Button
                              variant="ghost"
                              size="icon"
                              className={actionButtonClassName}
                              aria-label="Pause connector"
                              disabled={
                                connector.isVirtual ||
                                actionLoadingKey === `${connector.name}:pause` ||
                                connector.status === "paused"
                              }
                              onClick={() =>
                                handleOpenControlConfirm(connector, "pause", rowConnectHostPort)
                              }
                            >
                              <span
                                aria-hidden="true"
                                className="inline-flex w-3 items-center justify-center text-[11px] font-semibold leading-none"
                              >
                                ▐▐
                              </span>
                            </Button>
                          </span>
                        </TooltipTrigger>
                        <TooltipContent>Jeda</TooltipContent>
                      </Tooltip>
                      <Tooltip>
                        <TooltipTrigger asChild>
                          <span className="inline-flex">
                            <Button
                              variant="ghost"
                              size="icon"
                              className={actionButtonClassName}
                              aria-label="Resume connector"
                              disabled={
                                connector.isVirtual ||
                                actionLoadingKey === `${connector.name}:resume` ||
                                connector.status === "running"
                              }
                              onClick={() =>
                                handleOpenControlConfirm(connector, "resume", rowConnectHostPort)
                              }
                            >
                              <span
                                aria-hidden="true"
                                className="inline-flex w-3 items-center justify-center text-[11px] font-semibold leading-none"
                              >
                                ▶
                              </span>
                            </Button>
                          </span>
                        </TooltipTrigger>
                        <TooltipContent>Lanjutkan</TooltipContent>
                      </Tooltip>
                      <Tooltip>
                        <TooltipTrigger asChild>
                          <span className="inline-flex">
                            <Button
                              variant="ghost"
                              size="icon"
                              className={actionButtonClassName}
                              aria-label="Restart connector"
                              disabled={connector.isVirtual || actionLoadingKey === `${connector.name}:restart`}
                              onClick={() =>
                                handleOpenControlConfirm(connector, "restart", rowConnectHostPort)
                              }
                            >
                              <RotateCcw className="h-3.5 w-3.5" />
                            </Button>
                          </span>
                        </TooltipTrigger>
                        <TooltipContent>Restart</TooltipContent>
                      </Tooltip>
                      <Tooltip>
                        <TooltipTrigger asChild>
                          <Button
                            variant="ghost"
                            size="icon"
                            className={actionButtonClassName}
                            aria-label="Edit connector"
                            disabled={connector.isVirtual}
                            onClick={() => handleOpenEdit(connector, rowConnectHostPort)}
                          >
                            <Pencil className="h-3.5 w-3.5" />
                          </Button>
                        </TooltipTrigger>
                        <TooltipContent>Ubah</TooltipContent>
                      </Tooltip>
                      <Tooltip>
                        <TooltipTrigger asChild>
                          <Button
                            variant="ghost"
                            size="icon"
                            className={deleteActionButtonClassName}
                            aria-label="Delete connector"
                            onClick={() =>
                              setDeleteTarget({
                                name: connector.name,
                                connectHostPort: rowConnectHostPort,
                                sinkTargetId: connector.sinkTargetId,
                                isKafkaRow: true,
                              })
                            }
                          >
                            <Trash2 className="h-3.5 w-3.5" />
                          </Button>
                        </TooltipTrigger>
                        <TooltipContent>Hapus</TooltipContent>
                      </Tooltip>
                    </div>
                  </TableCell>
                </TableRow>
                );
              })}
            </TableBody>
          </Table>
        </div>
        <div className="mt-3 flex flex-col gap-3 rounded-md border border-border/70 bg-muted/10 px-3 py-2 sm:flex-row sm:items-center sm:justify-between">
          <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
            <span>{getPageRangeLabel(filteredKafkaConnectors.length, kafkaPage, Number(kafkaPageSize))}</span>
            <span className="hidden sm:inline">|</span>
            <span>Total pages: {kafkaTotalPages}</span>
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <div className="flex items-center gap-2">
              <span className="text-xs text-muted-foreground">Rows per page</span>
              <Select value={kafkaPageSize} onValueChange={setKafkaPageSize}>
                <SelectTrigger className="h-8 w-[88px] bg-background text-xs">
                  <SelectValue placeholder="10" />
                </SelectTrigger>
                <SelectContent>
                  {PAGE_SIZE_OPTIONS.map((size) => (
                    <SelectItem key={`kafka-page-size-${size}`} value={size}>
                      {size}
                    </SelectItem>
                  ))}
                </SelectContent>
              </Select>
            </div>
            <Button
              type="button"
              variant="outline"
              size="sm"
              className="h-8 px-3 text-xs"
              onClick={() => setKafkaPage((page) => Math.max(1, page - 1))}
              disabled={kafkaPage <= 1}
            >
              Previous
            </Button>
            <Button
              type="button"
              variant="outline"
              size="sm"
              className="h-8 px-3 text-xs"
              onClick={() => setKafkaPage((page) => Math.min(kafkaTotalPages, page + 1))}
              disabled={kafkaPage >= kafkaTotalPages}
            >
              Next
            </Button>
          </div>
        </div>
      </div>

      <AlertDialog open={!!deleteTarget} onOpenChange={() => setDeleteTarget(null)}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Hapus Connector?</AlertDialogTitle>
            <AlertDialogDescription>
              Connector <span className="font-mono font-semibold">{deleteTarget?.name}</span> akan
              dihapus secara permanen. Aksi ini tidak dapat dibatalkan.
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>Batal</AlertDialogCancel>
            <AlertDialogAction
              className="bg-destructive text-destructive-foreground hover:bg-destructive/90"
              onClick={() =>
                deleteTarget &&
                  handleDelete(
                    deleteTarget.name,
                    deleteTarget.connectHostPort,
                    deleteTarget.sinkTargetId,
                    deleteTarget.isKafkaRow
                  )
              }
            >
              Hapus
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
      <AlertDialog open={!!controlTarget} onOpenChange={() => setControlTarget(null)}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>
              {controlTarget?.action === "pause"
                ? "Jeda Connector?"
                : controlTarget?.action === "resume"
                  ? "Lanjutkan Connector?"
                  : "Restart Connector?"}
            </AlertDialogTitle>
            <AlertDialogDescription>
              Connector <span className="font-mono font-semibold">{controlTarget?.connector.name}</span>{" "}
              {controlTarget?.action === "pause"
                ? "akan dijeda dan CDC berhenti sementara sampai dilanjutkan kembali."
                : controlTarget?.action === "resume"
                  ? "akan dilanjutkan dan CDC berjalan kembali."
                  : "akan di-restart untuk memulai ulang proses CDC connector ini."}
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>Batal</AlertDialogCancel>
            <AlertDialogAction
              className={
                controlTarget?.action === "pause"
                  ? "bg-amber-600 text-white hover:bg-amber-700"
                  : controlTarget?.action === "resume"
                    ? "bg-emerald-600 text-white hover:bg-emerald-700"
                    : "bg-sky-600 text-white hover:bg-sky-700"
              }
              onClick={() => {
                if (!controlTarget) return;
                const { connector, action, connectHostPort } = controlTarget;
                setControlTarget(null);
                handleConnectorControl(connector, action, connectHostPort);
              }}
            >
              {controlTarget?.action === "pause"
                ? "Jeda"
                : controlTarget?.action === "resume"
                  ? "Lanjutkan"
                  : "Restart"}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
      </section>
    </TooltipProvider>
  );
}
