import { useEffect, useMemo, useState } from "react";
import { AlertCircle, ChevronLeft, ChevronRight, GitFork, Loader2, RadioTower, RefreshCw, Server } from "lucide-react";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Switch } from "@/components/ui/switch";
import { apiUrl } from "@/lib/api";

interface MirrorClusterRef {
  alias: string;
  bootstrapServers: string;
}

interface MirrorTopicRef {
  name: string;
  clusterAlias: string;
  bootstrapServers: string;
}

interface MirrorPipeline {
  connectorName: string;
  status: string;
  connectEndpoint?: string;
  sourceCluster: MirrorClusterRef;
  targetCluster: MirrorClusterRef;
  sourceTopic: MirrorTopicRef;
  targetTopic: MirrorTopicRef;
  replicationPolicy: string;
  mode: "topics" | "regex";
}

interface MirrorGraphResponse {
  generatedAt: string;
  connectHostPort: string;
  pipelines: MirrorPipeline[];
  warnings: string[];
  stats: {
    clusters: number;
    mirrorConnectors: number;
    topicFlows: number;
  };
}

type MirrorNodeKey =
  | "source-cluster"
  | "source-topic"
  | "mirror-connector"
  | "target-topic"
  | "sink-cluster";

interface MirrorGraphNode {
  id: MirrorNodeKey;
  title: string;
  subtitle: string;
  badges: string[];
  x: number;
  y: number;
  width: number;
  minHeight: number;
  accent: "neutral" | "primary";
}

interface MirrorGraphEdge {
  id: string;
  source: MirrorNodeKey;
  target: MirrorNodeKey;
  label: string;
}

const statusTone = (status?: string) => {
  switch ((status || "").toLowerCase()) {
    case "running":
      return "bg-emerald-500/10 text-emerald-600 border-emerald-500/20";
    case "paused":
      return "bg-amber-500/10 text-amber-600 border-amber-500/20";
    case "failed":
      return "bg-destructive/10 text-destructive border-destructive/20";
    default:
      return "bg-muted text-muted-foreground border-border";
  }
};

const shortenBootstrap = (value?: string) => {
  const normalized = (value || "").trim();
  if (!normalized) return "-";
  return normalized.split(",")[0];
};

export function KafkaMirrorLineage() {
  const [graph, setGraph] = useState<MirrorGraphResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [autoRefresh, setAutoRefresh] = useState(false);
  const [page, setPage] = useState(0);
  const [selectedNode, setSelectedNode] = useState<MirrorNodeKey>("mirror-connector");

  const fetchGraph = async () => {
    setLoading(true);
    setError(null);

    try {
      const response = await fetch(apiUrl("/lineage/mirror-graph"));
      if (!response.ok) {
        throw new Error("Gagal mengambil graph Kafka Mirror dari backend");
      }

      const data = (await response.json()) as MirrorGraphResponse;
      setGraph(data);
    } catch (caughtError) {
      setError(caughtError instanceof Error ? caughtError.message : "Terjadi kesalahan saat memuat Kafka Mirror lineage");
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void fetchGraph();
  }, []);

  useEffect(() => {
    if (!autoRefresh) return undefined;

    const intervalId = window.setInterval(() => {
      void fetchGraph();
    }, 15000);

    return () => window.clearInterval(intervalId);
  }, [autoRefresh]);

  const pipelines = graph?.pipelines || [];
  const activePipeline = pipelines[page] || null;

  useEffect(() => {
    if (pipelines.length === 0) {
      setPage(0);
      return;
    }

    if (page > pipelines.length - 1) {
      setPage(pipelines.length - 1);
    }
  }, [page, pipelines.length]);

  useEffect(() => {
    setSelectedNode("mirror-connector");
  }, [page]);

  const relatedPipelines = useMemo(() => {
    if (!activePipeline) return [];
    return pipelines.filter(
      (pipeline) =>
        pipeline.sourceTopic.name === activePipeline.sourceTopic.name &&
        pipeline.sourceCluster.bootstrapServers === activePipeline.sourceCluster.bootstrapServers,
    );
  }, [activePipeline, pipelines]);

  const branchCount = Math.max(0, relatedPipelines.length - 1);

  const selectedNodeDetail = useMemo(() => {
    if (!activePipeline) return null;

    switch (selectedNode) {
      case "source-cluster":
        return {
          title: "Source Cluster",
          subtitle: activePipeline.sourceCluster.alias,
          description: "Cluster Kafka asal tempat MirrorSourceConnector membaca topic sumber.",
          badges: [activePipeline.sourceCluster.bootstrapServers],
          lines: [
            `Alias: ${activePipeline.sourceCluster.alias}`,
            `Bootstrap: ${activePipeline.sourceCluster.bootstrapServers}`,
            `Topic source: ${activePipeline.sourceTopic.name}`,
          ],
        };
      case "source-topic":
        return {
          title: "Source Topic",
          subtitle: activePipeline.sourceTopic.name,
          description: "Topic pada cluster source yang dikonsumsi oleh connector mirror.",
          badges: [activePipeline.sourceCluster.alias, activePipeline.sourceCluster.bootstrapServers],
          lines: [
            `Cluster: ${activePipeline.sourceCluster.alias}`,
            `Bootstrap: ${activePipeline.sourceCluster.bootstrapServers}`,
            `Mode mirror: ${activePipeline.mode === "regex" ? "topics.regex" : "topics"}`,
          ],
        };
      case "mirror-connector":
        return {
          title: "Mirror Connector",
          subtitle: activePipeline.connectorName,
          description: "Connector Kafka Connect yang mereplikasi event dari source cluster ke target cluster.",
          badges: [activePipeline.connectEndpoint || "-", activePipeline.status, activePipeline.replicationPolicy.split(".").slice(-1)[0]],
          lines: [
            `Kafka Connect: ${activePipeline.connectEndpoint || "-"}`,
            `Status: ${activePipeline.status}`,
            `Policy: ${activePipeline.replicationPolicy}`,
          ],
        };
      case "target-topic":
        return {
          title: "Target Topic",
          subtitle: activePipeline.targetTopic.name,
          description: "Topic hasil mirror pada cluster sink. Untuk IdentityReplicationPolicy namanya tetap sama.",
          badges: [activePipeline.targetCluster.alias, activePipeline.targetCluster.bootstrapServers],
          lines: [
            `Cluster: ${activePipeline.targetCluster.alias}`,
            `Bootstrap: ${activePipeline.targetCluster.bootstrapServers}`,
            `Policy hasil: ${activePipeline.replicationPolicy.split(".").slice(-1)[0]}`,
          ],
        };
      case "sink-cluster":
        return {
          title: "Sink Cluster",
          subtitle: activePipeline.targetCluster.alias,
          description: "Cluster Kafka tujuan tempat topic hasil replikasi dipublikasikan.",
          badges: [activePipeline.targetCluster.bootstrapServers],
          lines: [
            `Alias: ${activePipeline.targetCluster.alias}`,
            `Bootstrap: ${activePipeline.targetCluster.bootstrapServers}`,
            `Topic target: ${activePipeline.targetTopic.name}`,
          ],
        };
      default:
        return null;
    }
  }, [activePipeline, selectedNode]);

  const graphNodes = useMemo<MirrorGraphNode[]>(() => {
    if (!activePipeline) return [];

    return [
      {
        id: "source-cluster",
        title: "Source Cluster",
        subtitle: activePipeline.sourceCluster.alias,
        badges: [activePipeline.sourceCluster.bootstrapServers],
        x: 24,
        y: 24,
        width: 168,
        minHeight: 112,
        accent: "neutral",
      },
      {
        id: "source-topic",
        title: "Source Topic",
        subtitle: activePipeline.sourceTopic.name,
        badges: [activePipeline.sourceCluster.alias, shortenBootstrap(activePipeline.sourceCluster.bootstrapServers)],
        x: 250,
        y: 24,
        width: 240,
        minHeight: 112,
        accent: "neutral",
      },
      {
        id: "mirror-connector",
        title: "Mirror Connector",
        subtitle: activePipeline.connectorName,
        badges: [
          activePipeline.status,
          activePipeline.mode === "regex" ? "Regex" : "Topics",
          activePipeline.replicationPolicy.split(".").slice(-1)[0],
        ],
        x: 560,
        y: 24,
        width: 208,
        minHeight: 112,
        accent: "primary",
      },
      {
        id: "target-topic",
        title: "Target Topic",
        subtitle: activePipeline.targetTopic.name,
        badges: [activePipeline.targetCluster.alias, shortenBootstrap(activePipeline.targetCluster.bootstrapServers)],
        x: 840,
        y: 24,
        width: 240,
        minHeight: 112,
        accent: "neutral",
      },
      {
        id: "sink-cluster",
        title: "Sink Cluster",
        subtitle: activePipeline.targetCluster.alias,
        badges: [activePipeline.targetCluster.bootstrapServers],
        x: 1120,
        y: 24,
        width: 168,
        minHeight: 112,
        accent: "neutral",
      },
    ];
  }, [activePipeline]);

  const graphEdges = useMemo<MirrorGraphEdge[]>(
    () => [
      { id: "edge-1", source: "source-cluster", target: "source-topic", label: "cluster" },
      { id: "edge-2", source: "source-topic", target: "mirror-connector", label: "consume" },
      { id: "edge-3", source: "mirror-connector", target: "target-topic", label: "replicate" },
      { id: "edge-4", source: "target-topic", target: "sink-cluster", label: "publish" },
    ],
    [],
  );

  const nodeMap = useMemo(
    () => new Map(graphNodes.map((node) => [node.id, node])),
    [graphNodes],
  );

  const highlightedEdgeIds = useMemo(
    () =>
      new Set(
        graphEdges
          .filter((edge) => edge.source === selectedNode || edge.target === selectedNode)
          .map((edge) => edge.id),
      ),
    [graphEdges, selectedNode],
  );

  const highlightedNodeIds = useMemo(() => {
    const result = new Set<MirrorNodeKey>([selectedNode]);
    graphEdges.forEach((edge) => {
      if (edge.source === selectedNode || edge.target === selectedNode) {
        result.add(edge.source);
        result.add(edge.target);
      }
    });
    return result;
  }, [graphEdges, selectedNode]);

  const nodeCardClass = (nodeKey: MirrorNodeKey, accent: "neutral" | "primary") =>
    `absolute rounded-2xl border bg-background/95 p-4 text-left shadow-lg shadow-black/5 backdrop-blur transition ${
      selectedNode === nodeKey
        ? accent === "primary"
          ? "border-primary bg-primary/5 ring-2 ring-primary/20 shadow-primary/10"
          : "border-primary/50 bg-background ring-2 ring-primary/15"
        : highlightedNodeIds.size > 0 && !highlightedNodeIds.has(nodeKey)
          ? "border-border/70 opacity-45 hover:opacity-70"
          : "border-border hover:border-primary/40"
    }`;

  return (
    <section className="space-y-6">
      <div className="flex flex-col gap-4 lg:flex-row lg:items-start lg:justify-between">
        <div className="space-y-2">
          <div className="flex items-center gap-2">
            <GitFork className="h-5 w-5 text-primary" />
            <h3 className="text-2xl font-semibold tracking-tight text-foreground">Kafka Mirror</h3>
          </div>
          <p className="max-w-3xl text-sm text-muted-foreground">
            Visualisasi alur MirrorMaker untuk source Kafka cluster, source topic, mirror connector, target topic,
            lalu sink Kafka cluster. Mode ini berdiri sendiri dan tidak mengubah lineage database yang sudah ada.
          </p>
        </div>

        <Button variant="outline" onClick={() => void fetchGraph()} disabled={loading} className="self-start">
          {loading ? <Loader2 className="mr-2 h-4 w-4 animate-spin" /> : <RefreshCw className="mr-2 h-4 w-4" />}
          Refresh Mirror
        </Button>
      </div>

      {graph ? (
        <div className="grid gap-4 md:grid-cols-4">
          <div className="rounded-xl border border-border bg-card p-4">
            <p className="text-xs uppercase tracking-[0.2em] text-muted-foreground">Mirror Connectors</p>
            <p className="mt-2 text-3xl font-semibold text-foreground">{graph.stats.mirrorConnectors}</p>
          </div>
          <div className="rounded-xl border border-border bg-card p-4">
            <p className="text-xs uppercase tracking-[0.2em] text-muted-foreground">Topic Flows</p>
            <p className="mt-2 text-3xl font-semibold text-foreground">{graph.stats.topicFlows}</p>
          </div>
          <div className="rounded-xl border border-border bg-card p-4">
            <p className="text-xs uppercase tracking-[0.2em] text-muted-foreground">Clusters</p>
            <p className="mt-2 text-3xl font-semibold text-foreground">{graph.stats.clusters}</p>
          </div>
          <div className="rounded-xl border border-border bg-card p-4">
            <p className="text-xs uppercase tracking-[0.2em] text-muted-foreground">Connect Endpoint</p>
            <p className="mt-2 text-sm font-medium text-foreground">{graph.connectHostPort}</p>
            <p className="mt-1 text-xs text-muted-foreground">Generated {new Date(graph.generatedAt).toLocaleString()}</p>
          </div>
        </div>
      ) : null}

      <div className="rounded-2xl border border-border bg-card">
        <div className="border-b border-border px-5 py-4">
          <div className="flex flex-col gap-4 lg:flex-row lg:items-start lg:justify-between">
            <div className="space-y-1">
              <h4 className="text-lg font-semibold text-foreground">Mirror Pipeline Stories</h4>
              <p className="text-sm text-muted-foreground">
                Fokus satu mirror flow per halaman agar skenario source cluster ke sink cluster mudah dibaca client.
              </p>
            </div>
            <div className="flex items-center gap-3">
              <div className="flex items-center justify-between rounded-xl border border-border bg-muted/30 px-4 py-3">
                <div className="pr-4">
                  <p className="text-xs uppercase tracking-[0.18em] text-muted-foreground">Auto Refresh</p>
                  <p className="text-sm text-muted-foreground">Refresh otomatis tiap 15 detik.</p>
                </div>
                <Switch checked={autoRefresh} onCheckedChange={setAutoRefresh} />
              </div>
              <div className="flex items-center gap-2">
                <Button
                  variant="outline"
                  size="icon"
                  className="h-9 w-9"
                  onClick={() => setPage((current) => (current > 0 ? current - 1 : pipelines.length - 1))}
                  disabled={pipelines.length <= 1}
                >
                  <ChevronLeft className="h-4 w-4" />
                </Button>
                <div className="rounded-lg border border-border px-3 py-2 text-sm text-muted-foreground">
                  Flow {pipelines.length ? page + 1 : 0} / {pipelines.length}
                </div>
                <Button
                  variant="outline"
                  size="icon"
                  className="h-9 w-9"
                  onClick={() => setPage((current) => (current + 1) % pipelines.length)}
                  disabled={pipelines.length <= 1}
                >
                  <ChevronRight className="h-4 w-4" />
                </Button>
              </div>
            </div>
          </div>
        </div>

        {error ? (
          <div className="border-b border-destructive/20 bg-destructive/5 px-5 py-3 text-sm text-destructive">
            {error}
          </div>
        ) : null}

        {graph?.warnings?.length ? (
          <div className="border-b border-amber-500/20 bg-amber-500/10 px-5 py-3">
            <div className="flex items-center gap-2 text-sm font-medium text-amber-700 dark:text-amber-300">
              <AlertCircle className="h-4 w-4" />
              Peringatan metadata
            </div>
            <ul className="mt-2 space-y-1 text-sm text-amber-700/90 dark:text-amber-200">
              {graph.warnings.map((warning) => (
                <li key={warning}>{warning}</li>
              ))}
            </ul>
          </div>
        ) : null}

        {loading && !graph ? (
          <div className="flex min-h-[320px] items-center justify-center">
            <Loader2 className="h-6 w-6 animate-spin text-primary" />
          </div>
        ) : null}

        {!loading && !pipelines.length ? (
          <div className="px-6 py-12 text-center text-sm text-muted-foreground">
            Belum ada connector MirrorSourceConnector yang terdeteksi untuk divisualisasikan.
          </div>
        ) : null}

        {activePipeline ? (
          <div className="space-y-5 p-5">
            <div className="rounded-2xl border border-border bg-muted/20 p-4">
              <div className="flex flex-col gap-3 lg:flex-row lg:items-start lg:justify-between">
                <div>
                  <div className="flex items-center gap-2 text-primary">
                    <RadioTower className="h-4 w-4" />
                    <span className="text-xs font-medium uppercase tracking-[0.18em] text-muted-foreground">Topic Flow</span>
                  </div>
                  <h5 className="mt-1.5 break-all text-lg font-semibold text-foreground">{activePipeline.sourceTopic.name}</h5>
                  <p className="mt-1 text-sm text-muted-foreground">
                    {shortenBootstrap(activePipeline.sourceCluster.bootstrapServers)} ke{" "}
                    {shortenBootstrap(activePipeline.targetCluster.bootstrapServers)}
                  </p>
                </div>
                <div className="flex flex-wrap items-center gap-2">
                  <Badge variant="outline">{activePipeline.connectorName}</Badge>
                  {activePipeline.connectEndpoint ? <Badge variant="secondary">{activePipeline.connectEndpoint}</Badge> : null}
                  <span className={`rounded-full border px-2 py-1 text-[10px] font-medium uppercase ${statusTone(activePipeline.status)}`}>
                    {activePipeline.status}
                  </span>
                  <Badge variant={branchCount > 0 ? "default" : "secondary"}>
                    {branchCount > 0 ? `Branching +${branchCount}` : "Single Path"}
                  </Badge>
                </div>
              </div>
            </div>

            <div className="overflow-x-auto">
              <div
                className="relative min-w-[1260px] rounded-3xl border border-border bg-[radial-gradient(circle_at_top,_rgba(59,130,246,0.07),_transparent_35%),linear-gradient(180deg,rgba(248,250,252,0.55),rgba(248,250,252,0.15))] p-4 dark:bg-[radial-gradient(circle_at_top,_rgba(56,189,248,0.12),_transparent_35%),linear-gradient(180deg,rgba(15,23,42,0.65),rgba(15,23,42,0.35))]"
                style={{ height: 286 }}
              >
                <svg className="pointer-events-none absolute inset-0 z-[8] h-full w-full overflow-visible" aria-hidden="true">
                  <defs>
                    <linearGradient id="mirror-edge" x1="0%" x2="100%" y1="0%" y2="0%">
                      <stop offset="0%" stopColor="rgb(248 113 113 / 0.88)" />
                      <stop offset="50%" stopColor="rgb(249 115 22 / 0.88)" />
                      <stop offset="100%" stopColor="rgb(56 189 248 / 0.88)" />
                    </linearGradient>
                    <linearGradient id="mirror-edge-motion" x1="0%" x2="100%" y1="0%" y2="0%">
                      <stop offset="0%" stopColor="rgb(254 202 202 / 0.98)" />
                      <stop offset="35%" stopColor="rgb(254 215 170 / 0.98)" />
                      <stop offset="70%" stopColor="rgb(125 211 252 / 0.98)" />
                      <stop offset="100%" stopColor="rgb(186 230 253 / 0.98)" />
                    </linearGradient>
                  </defs>
                  {graphEdges.map((edge) => {
                    const source = nodeMap.get(edge.source);
                    const target = nodeMap.get(edge.target);

                    if (!source || !target) return null;

                    const isHighlighted = highlightedEdgeIds.has(edge.id);
                    const startX = source.x + source.width;
                    const startY = source.y + source.minHeight / 2;
                    const endX = target.x;
                    const endY = target.y + target.minHeight / 2;
                    const curveX = Math.max(36, (endX - startX) * 0.4);
                    const path = `M ${startX} ${startY} C ${startX + curveX} ${startY}, ${endX - curveX} ${endY}, ${endX} ${endY}`;

                    return (
                      <g key={edge.id}>
                        <path
                          d={path}
                          fill="none"
                          stroke="url(#mirror-edge)"
                          strokeWidth={isHighlighted ? "4.5" : "3"}
                          strokeOpacity={selectedNode ? (isHighlighted ? 1 : 0.2) : 1}
                          strokeLinecap="round"
                        />
                        <path
                          d={path}
                          fill="none"
                          stroke="url(#mirror-edge-motion)"
                          strokeWidth={isHighlighted ? "2.4" : "1.65"}
                          strokeOpacity={selectedNode ? (isHighlighted ? 1 : 0.32) : 0.85}
                          strokeLinecap="round"
                          strokeDasharray="10 12"
                        >
                          <animate
                            attributeName="stroke-dashoffset"
                            from="44"
                            to="0"
                            dur={selectedNode ? (isHighlighted ? "1.1s" : "1.9s") : "1.5s"}
                            repeatCount="indefinite"
                          />
                        </path>
                      </g>
                    );
                  })}
                </svg>

                {graphNodes.map((node) => {
                  const isConnector = node.id === "mirror-connector";
                  const Icon = node.id === "mirror-connector" ? GitFork : node.id.includes("topic") ? RadioTower : Server;

                  return (
                    <button
                      key={node.id}
                      type="button"
                      onClick={() => setSelectedNode(node.id)}
                      className={`${nodeCardClass(node.id, node.accent)} z-10`}
                      style={{ left: node.x, top: node.y, width: node.width, minHeight: node.minHeight }}
                    >
                      <div className="flex items-start justify-between gap-3">
                        <div className="min-w-0">
                          <div className="flex items-center gap-2 text-primary">
                            <Icon className="h-4 w-4" />
                            <span className="text-xs font-medium uppercase tracking-[0.18em] text-muted-foreground">{node.title}</span>
                          </div>
                          <h6 className="mt-2 break-all text-sm font-semibold text-foreground">{node.subtitle}</h6>
                        </div>
                        {isConnector ? (
                          <span className={`rounded-full border px-2 py-1 text-[10px] font-medium uppercase ${statusTone(activePipeline.status)}`}>
                            {activePipeline.status}
                          </span>
                        ) : null}
                      </div>
                      <div className="mt-3 flex flex-wrap gap-2">
                        {node.badges.map((badge) => (
                          <Badge key={`${node.id}-${badge}`} variant={isConnector ? "outline" : "secondary"} className="max-w-full break-all">
                            {badge}
                          </Badge>
                        ))}
                      </div>
                    </button>
                  );
                })}

                <div className="absolute bottom-4 left-0 right-0 z-10 px-8">
                  <div className="grid grid-cols-4 gap-4">
                    {graphEdges.map((edge) => (
                      <div
                        key={`legend-${edge.id}`}
                        className={`rounded-full border px-3 py-2 text-center text-[11px] font-medium uppercase tracking-[0.14em] transition ${
                          highlightedEdgeIds.has(edge.id)
                            ? "border-primary/40 bg-primary/10 text-foreground"
                            : "border-border bg-background/70 text-muted-foreground"
                        }`}
                      >
                        {edge.label}
                      </div>
                    ))}
                  </div>
                </div>
              </div>
            </div>

            <div className="grid gap-4 xl:grid-cols-[minmax(0,1.3fr)_minmax(0,0.7fr)]">
              <div className="rounded-2xl border border-border bg-card p-4">
                <h5 className="text-lg font-semibold text-foreground">Node Detail</h5>
                {selectedNodeDetail ? (
                  <div className="mt-3 space-y-4">
                    <div>
                      <p className="text-xs uppercase tracking-[0.18em] text-muted-foreground">{selectedNodeDetail.title}</p>
                      <h6 className="mt-2 break-all text-lg font-semibold text-foreground">{selectedNodeDetail.subtitle}</h6>
                      <p className="mt-2 text-sm text-muted-foreground">{selectedNodeDetail.description}</p>
                    </div>
                    <div className="flex flex-wrap gap-2">
                      {selectedNodeDetail.badges.map((badge) => (
                        <Badge key={`${selectedNode}-${badge}`} variant="outline" className="break-all">
                          {badge}
                        </Badge>
                      ))}
                    </div>
                    <div className="space-y-2">
                      {selectedNodeDetail.lines.map((line) => (
                        <div key={`${selectedNode}-${line}`} className="rounded-xl bg-muted/30 px-3 py-2 text-sm text-foreground">
                          {line}
                        </div>
                      ))}
                    </div>
                  </div>
                ) : null}
              </div>

              <div className="rounded-2xl border border-border bg-card p-4">
                <h5 className="text-lg font-semibold text-foreground">Mirror Narrative</h5>
                <p className="mt-3 text-sm text-muted-foreground">
                  Flow ini mengambil topic <span className="font-medium text-foreground">{activePipeline.sourceTopic.name}</span> dari
                  cluster source <span className="font-medium text-foreground">{shortenBootstrap(activePipeline.sourceCluster.bootstrapServers)}</span>,
                  lalu MirrorSourceConnector <span className="font-medium text-foreground">{activePipeline.connectorName}</span> mereplikasi
                  event ke cluster sink <span className="font-medium text-foreground">{shortenBootstrap(activePipeline.targetCluster.bootstrapServers)}</span>.
                  Nama topic saat ini tetap sama karena policy mirror yang dipakai adalah{" "}
                  <span className="font-medium text-foreground">{activePipeline.replicationPolicy.split(".").slice(-1)[0]}</span>.
                </p>
                <div className="mt-3 space-y-3 text-sm">
                  <div className="rounded-xl bg-muted/30 px-3 py-2">
                    <p className="text-xs uppercase tracking-[0.18em] text-muted-foreground">Connector Class</p>
                    <p className="mt-1 font-medium text-foreground">MirrorSourceConnector</p>
                  </div>
                  <div className="rounded-xl bg-muted/30 px-3 py-2">
                    <p className="text-xs uppercase tracking-[0.18em] text-muted-foreground">Kafka Connect</p>
                    <p className="mt-1 break-all font-medium text-foreground">{activePipeline.connectEndpoint || "-"}</p>
                  </div>
                  <div className="rounded-xl bg-muted/30 px-3 py-2">
                    <p className="text-xs uppercase tracking-[0.18em] text-muted-foreground">Source</p>
                    <p className="mt-1 break-all font-medium text-foreground">{activePipeline.sourceCluster.bootstrapServers}</p>
                  </div>
                  <div className="rounded-xl bg-muted/30 px-3 py-2">
                    <p className="text-xs uppercase tracking-[0.18em] text-muted-foreground">Target</p>
                    <p className="mt-1 break-all font-medium text-foreground">{activePipeline.targetCluster.bootstrapServers}</p>
                  </div>
                </div>
              </div>
            </div>
          </div>
        ) : null}
      </div>
    </section>
  );
}
