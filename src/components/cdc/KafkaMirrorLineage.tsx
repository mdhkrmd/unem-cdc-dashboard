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

type MirrorNodeType =
  | "source-cluster"
  | "source-topic"
  | "mirror-connector"
  | "target-topic"
  | "sink-cluster";

interface MirrorStoryBranch {
  id: string;
  connectorName: string;
  status: string;
  connectEndpoint?: string;
  targetCluster: MirrorClusterRef;
  targetTopic: MirrorTopicRef;
  replicationPolicy: string;
  mode: "topics" | "regex";
}

interface MirrorStory {
  id: string;
  sourceCluster: MirrorClusterRef;
  sourceTopic: MirrorTopicRef;
  branches: MirrorStoryBranch[];
}

interface MirrorGraphNode {
  id: string;
  type: MirrorNodeType;
  title: string;
  subtitle: string;
  badges: string[];
  x: number;
  y: number;
  width: number;
  minHeight: number;
  accent: "neutral" | "primary";
  status?: string;
  description: string;
  lines: string[];
}

interface MirrorEdge {
  id: string;
  sourceId: string;
  targetId: string;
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

const SOURCE_CLUSTER_X = 24;
const SOURCE_TOPIC_X = 250;
const CONNECTOR_X = 548;
const TARGET_TOPIC_X = 836;
const SINK_CLUSTER_X = 1118;
const SOURCE_CLUSTER_WIDTH = 180;
const SOURCE_TOPIC_WIDTH = 250;
const CONNECTOR_WIDTH = 220;
const TARGET_TOPIC_WIDTH = 250;
const SINK_CLUSTER_WIDTH = 180;
const CLUSTER_HEIGHT = 132;
const TOPIC_HEIGHT = 132;
const CONNECTOR_HEIGHT = 152;
const ROW_GAP = 172;
const BASE_Y = 34;
const GRAPH_MIN_WIDTH = 1324;

const buildStories = (pipelines: MirrorPipeline[]): MirrorStory[] => {
  const grouped = new Map<string, MirrorStory>();

  pipelines.forEach((pipeline) => {
    const storyId = [
      pipeline.sourceCluster.bootstrapServers,
      pipeline.sourceCluster.alias,
      pipeline.sourceTopic.name,
    ].join("::");

    if (!grouped.has(storyId)) {
      grouped.set(storyId, {
        id: storyId,
        sourceCluster: pipeline.sourceCluster,
        sourceTopic: pipeline.sourceTopic,
        branches: [],
      });
    }

    const story = grouped.get(storyId);
    if (!story) return;

    const branchId = [
      pipeline.connectorName,
      pipeline.targetCluster.bootstrapServers,
      pipeline.targetCluster.alias,
      pipeline.targetTopic.name,
    ].join("::");

    if (story.branches.some((branch) => branch.id === branchId)) {
      return;
    }

    story.branches.push({
      id: branchId,
      connectorName: pipeline.connectorName,
      status: pipeline.status,
      connectEndpoint: pipeline.connectEndpoint,
      targetCluster: pipeline.targetCluster,
      targetTopic: pipeline.targetTopic,
      replicationPolicy: pipeline.replicationPolicy,
      mode: pipeline.mode,
    });
  });

  return Array.from(grouped.values())
    .map((story) => ({
      ...story,
      branches: [...story.branches].sort((left, right) => {
        return (
          left.targetCluster.bootstrapServers.localeCompare(right.targetCluster.bootstrapServers) ||
          left.targetTopic.name.localeCompare(right.targetTopic.name) ||
          left.connectorName.localeCompare(right.connectorName)
        );
      }),
    }))
    .sort((left, right) => left.sourceTopic.name.localeCompare(right.sourceTopic.name));
};

const buildStoryLayout = (story: MirrorStory | null) => {
  if (!story) {
    return {
      nodes: [] as MirrorGraphNode[],
      edges: [] as MirrorEdge[],
      height: 286,
    };
  }

  if (story.branches.length <= 1) {
    const branch = story.branches[0];
    if (!branch) {
      return {
        nodes: [] as MirrorGraphNode[],
        edges: [] as MirrorEdge[],
        height: 286,
      };
    }

    return {
      nodes: [
        {
          id: "source-cluster",
          type: "source-cluster",
          title: "Source Cluster",
          subtitle: story.sourceCluster.alias,
          badges: [story.sourceCluster.bootstrapServers],
          x: 24,
          y: 24,
          width: 180,
          minHeight: 112,
          accent: "neutral",
          description: "Cluster Kafka asal tempat MirrorSourceConnector membaca topic sumber.",
          lines: [
            `Alias: ${story.sourceCluster.alias}`,
            `Bootstrap: ${story.sourceCluster.bootstrapServers}`,
            `Topic source: ${story.sourceTopic.name}`,
          ],
        },
        {
          id: "source-topic",
          type: "source-topic",
          title: "Source Topic",
          subtitle: story.sourceTopic.name,
          badges: [story.sourceCluster.alias, shortenBootstrap(story.sourceCluster.bootstrapServers)],
          x: 220,
          y: 24,
          width: 260,
          minHeight: 112,
          accent: "neutral",
          description: "Topic pada cluster source yang dikonsumsi oleh connector mirror.",
          lines: [
            `Cluster: ${story.sourceCluster.alias}`,
            `Bootstrap: ${story.sourceCluster.bootstrapServers}`,
            `Mode mirror: ${branch.mode === "regex" ? "topics.regex" : "topics"}`,
          ],
        },
        {
          id: "mirror-connector-0",
          type: "mirror-connector",
          title: "Mirror Connector",
          subtitle: branch.connectorName,
          badges: [branch.status, branch.mode === "regex" ? "Regex" : "Topics", branch.replicationPolicy.split(".").slice(-1)[0]],
          x: 500,
          y: 24,
          width: 220,
          minHeight: 112,
          accent: "primary",
          status: branch.status,
          description: "Connector Kafka Connect yang mereplikasi event dari source cluster ke target cluster.",
          lines: [
            `Kafka Connect: ${branch.connectEndpoint || "-"}`,
            `Status: ${branch.status}`,
            `Policy: ${branch.replicationPolicy}`,
          ],
        },
        {
          id: "target-topic-0",
          type: "target-topic",
          title: "Target Topic",
          subtitle: branch.targetTopic.name,
          badges: [branch.targetCluster.alias, shortenBootstrap(branch.targetCluster.bootstrapServers)],
          x: 760,
          y: 24,
          width: 260,
          minHeight: 112,
          accent: "neutral",
          description: "Topic hasil mirror pada cluster sink. Untuk IdentityReplicationPolicy namanya tetap sama.",
          lines: [
            `Cluster: ${branch.targetCluster.alias}`,
            `Bootstrap: ${branch.targetCluster.bootstrapServers}`,
            `Policy hasil: ${branch.replicationPolicy.split(".").slice(-1)[0]}`,
          ],
        },
        {
          id: "sink-cluster-0",
          type: "sink-cluster",
          title: "Sink Cluster",
          subtitle: branch.targetCluster.alias,
          badges: [branch.targetCluster.bootstrapServers],
          x: 1040,
          y: 24,
          width: 180,
          minHeight: 112,
          accent: "neutral",
          description: "Cluster Kafka tujuan tempat topic hasil replikasi dipublikasikan.",
          lines: [
            `Alias: ${branch.targetCluster.alias}`,
            `Bootstrap: ${branch.targetCluster.bootstrapServers}`,
            `Topic target: ${branch.targetTopic.name}`,
          ],
        },
      ] as MirrorGraphNode[],
      edges: [
        { id: "edge-source-cluster-topic", sourceId: "source-cluster", targetId: "source-topic", label: "cluster" },
        { id: "edge-source-topic-connector-0", sourceId: "source-topic", targetId: "mirror-connector-0", label: "consume" },
        { id: "edge-connector-topic-0", sourceId: "mirror-connector-0", targetId: "target-topic-0", label: "replicate" },
        { id: "edge-topic-sink-0", sourceId: "target-topic-0", targetId: "sink-cluster-0", label: "publish" },
      ] as MirrorEdge[],
      height: 242,
    };
  }

  const branches = story.branches.length > 0 ? story.branches : [];
  const branchRows = branches.map((branch, index) => ({
    branch,
    connectorY: BASE_Y + index * ROW_GAP,
    topicY: BASE_Y + index * ROW_GAP + 10,
    sinkY: BASE_Y + index * ROW_GAP + 10,
  }));

  const firstCenter = branchRows[0]?.connectorY + CONNECTOR_HEIGHT / 2 || BASE_Y + CONNECTOR_HEIGHT / 2;
  const lastCenter =
    branchRows[branchRows.length - 1]?.connectorY + CONNECTOR_HEIGHT / 2 || BASE_Y + CONNECTOR_HEIGHT / 2;
  const midCenter = (firstCenter + lastCenter) / 2;

  const sourceClusterNode: MirrorGraphNode = {
    id: "source-cluster",
    type: "source-cluster",
    title: "Source Cluster",
    subtitle: story.sourceCluster.alias,
    badges: [story.sourceCluster.bootstrapServers],
    x: SOURCE_CLUSTER_X,
    y: Math.max(BASE_Y, midCenter - CLUSTER_HEIGHT / 2),
    width: SOURCE_CLUSTER_WIDTH,
    minHeight: CLUSTER_HEIGHT,
    accent: "neutral",
    description: "Cluster Kafka asal tempat MirrorSourceConnector membaca topic sumber.",
    lines: [
      `Alias: ${story.sourceCluster.alias}`,
      `Bootstrap: ${story.sourceCluster.bootstrapServers}`,
      `Topic source: ${story.sourceTopic.name}`,
    ],
  };

  const sourceTopicNode: MirrorGraphNode = {
    id: "source-topic",
    type: "source-topic",
    title: "Source Topic",
    subtitle: story.sourceTopic.name,
    badges: [story.sourceCluster.alias, shortenBootstrap(story.sourceCluster.bootstrapServers)],
    x: SOURCE_TOPIC_X,
    y: Math.max(BASE_Y, midCenter - TOPIC_HEIGHT / 2),
    width: SOURCE_TOPIC_WIDTH,
    minHeight: TOPIC_HEIGHT,
    accent: "neutral",
    description: "Topic pada cluster source yang dikonsumsi oleh connector mirror.",
    lines: [
      `Cluster: ${story.sourceCluster.alias}`,
      `Bootstrap: ${story.sourceCluster.bootstrapServers}`,
      `Branch count: ${story.branches.length}`,
    ],
  };

  const nodes: MirrorGraphNode[] = [sourceClusterNode, sourceTopicNode];
  const edges: MirrorEdge[] = [
    {
      id: "edge-source-cluster-topic",
      sourceId: "source-cluster",
      targetId: "source-topic",
      label: "cluster",
    },
  ];

  branchRows.forEach(({ branch, connectorY, topicY, sinkY }, index) => {
    const connectorId = `mirror-connector-${index}`;
    const targetTopicId = `target-topic-${index}`;
    const sinkClusterId = `sink-cluster-${index}`;

    nodes.push(
      {
        id: connectorId,
        type: "mirror-connector",
        title: story.branches.length > 1 ? `Mirror Connector ${index + 1}` : "Mirror Connector",
        subtitle: branch.connectorName,
        badges: [
          branch.status,
          branch.mode === "regex" ? "Regex" : "Topics",
          branch.replicationPolicy.split(".").slice(-1)[0],
        ],
        x: CONNECTOR_X,
        y: connectorY,
        width: CONNECTOR_WIDTH,
        minHeight: CONNECTOR_HEIGHT,
        accent: "primary",
        status: branch.status,
        description: "Connector Kafka Connect yang mereplikasi event dari source cluster ke target cluster.",
        lines: [
          `Kafka Connect: ${branch.connectEndpoint || "-"}`,
          `Status: ${branch.status}`,
          `Policy: ${branch.replicationPolicy}`,
        ],
      },
      {
        id: targetTopicId,
        type: "target-topic",
        title: story.branches.length > 1 ? `Target Topic ${index + 1}` : "Target Topic",
        subtitle: branch.targetTopic.name,
        badges: [branch.targetCluster.alias, shortenBootstrap(branch.targetCluster.bootstrapServers)],
        x: TARGET_TOPIC_X,
        y: topicY,
        width: TARGET_TOPIC_WIDTH,
        minHeight: TOPIC_HEIGHT,
        accent: "neutral",
        description: "Topic hasil mirror pada cluster sink. Untuk IdentityReplicationPolicy namanya tetap sama.",
        lines: [
          `Cluster: ${branch.targetCluster.alias}`,
          `Bootstrap: ${branch.targetCluster.bootstrapServers}`,
          `Policy hasil: ${branch.replicationPolicy.split(".").slice(-1)[0]}`,
        ],
      },
      {
        id: sinkClusterId,
        type: "sink-cluster",
        title: story.branches.length > 1 ? `Sink Cluster ${index + 1}` : "Sink Cluster",
        subtitle: branch.targetCluster.alias,
        badges: [branch.targetCluster.bootstrapServers],
        x: SINK_CLUSTER_X,
        y: sinkY,
        width: SINK_CLUSTER_WIDTH,
        minHeight: CLUSTER_HEIGHT,
        accent: "neutral",
        description: "Cluster Kafka tujuan tempat topic hasil replikasi dipublikasikan.",
        lines: [
          `Alias: ${branch.targetCluster.alias}`,
          `Bootstrap: ${branch.targetCluster.bootstrapServers}`,
          `Topic target: ${branch.targetTopic.name}`,
        ],
      },
    );

    edges.push(
      {
        id: `edge-source-topic-connector-${index}`,
        sourceId: "source-topic",
        targetId: connectorId,
        label: "consume",
      },
      {
        id: `edge-connector-topic-${index}`,
        sourceId: connectorId,
        targetId: targetTopicId,
        label: "replicate",
      },
      {
        id: `edge-topic-sink-${index}`,
        sourceId: targetTopicId,
        targetId: sinkClusterId,
        label: "publish",
      },
    );
  });

  const maxBottom = Math.max(...nodes.map((node) => node.y + node.minHeight), 286);

  return {
    nodes,
    edges,
    height: maxBottom + 116,
  };
};

export function KafkaMirrorLineage() {
  const [graph, setGraph] = useState<MirrorGraphResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [autoRefresh, setAutoRefresh] = useState(false);
  const [page, setPage] = useState(0);
  const [selectedNodeId, setSelectedNodeId] = useState<string>("source-topic");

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

  const stories = useMemo(() => buildStories(graph?.pipelines || []), [graph?.pipelines]);
  const activeStory = stories[page] || null;

  useEffect(() => {
    if (stories.length === 0) {
      setPage(0);
      return;
    }

    if (page > stories.length - 1) {
      setPage(stories.length - 1);
    }
  }, [page, stories.length]);

  useEffect(() => {
    setSelectedNodeId("source-topic");
  }, [page]);

  const layout = useMemo(() => buildStoryLayout(activeStory), [activeStory]);

  const nodeMap = useMemo(() => new Map(layout.nodes.map((node) => [node.id, node])), [layout.nodes]);
  const selectedNode = useMemo(() => nodeMap.get(selectedNodeId) || null, [nodeMap, selectedNodeId]);
  const isBranchView = (activeStory?.branches.length || 0) > 1;

  const highlightedEdgeIds = useMemo(() => {
    if (!selectedNodeId) return new Set<string>();
    return new Set(
      layout.edges
        .filter((edge) => edge.sourceId === selectedNodeId || edge.targetId === selectedNodeId)
        .map((edge) => edge.id),
    );
  }, [layout.edges, selectedNodeId]);

  const highlightedNodeIds = useMemo(() => {
    if (!selectedNodeId) return new Set<string>();
    const result = new Set<string>([selectedNodeId]);
    layout.edges.forEach((edge) => {
      if (edge.sourceId === selectedNodeId || edge.targetId === selectedNodeId) {
        result.add(edge.sourceId);
        result.add(edge.targetId);
      }
    });
    return result;
  }, [layout.edges, selectedNodeId]);

  const nodeCardClass = (nodeId: string, accent: "neutral" | "primary") =>
    `absolute rounded-2xl border bg-background/95 p-4 text-left shadow-lg shadow-black/5 backdrop-blur transition ${
      selectedNodeId === nodeId
        ? accent === "primary"
          ? "border-primary bg-primary/5 ring-2 ring-primary/20 shadow-primary/10"
          : "border-primary/50 bg-background ring-2 ring-primary/15"
        : highlightedNodeIds.size > 0 && !highlightedNodeIds.has(nodeId)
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
            Visualisasi alur MirrorMaker dengan layout branch-ready. Saat ada satu source topic yang direplikasi
            ke banyak sink cluster, cabang di sisi kanan akan otomatis menyebar rapi tanpa mengubah mode database
            lineage yang sudah ada.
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
                Satu halaman mewakili satu source topic story. Jika nanti ada lebih dari satu sink cluster, graph
                ini akan otomatis membentuk cabang ke kanan.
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
                  onClick={() => setPage((current) => (current > 0 ? current - 1 : stories.length - 1))}
                  disabled={stories.length <= 1}
                >
                  <ChevronLeft className="h-4 w-4" />
                </Button>
                <div className="rounded-lg border border-border px-3 py-2 text-sm text-muted-foreground">
                  Story {stories.length ? page + 1 : 0} / {stories.length}
                </div>
                <Button
                  variant="outline"
                  size="icon"
                  className="h-9 w-9"
                  onClick={() => setPage((current) => (current + 1) % stories.length)}
                  disabled={stories.length <= 1}
                >
                  <ChevronRight className="h-4 w-4" />
                </Button>
              </div>
            </div>
          </div>
        </div>

        {error ? <div className="border-b border-destructive/20 bg-destructive/5 px-5 py-3 text-sm text-destructive">{error}</div> : null}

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

        {!loading && !stories.length ? (
          <div className="px-6 py-12 text-center text-sm text-muted-foreground">
            Belum ada connector MirrorSourceConnector yang terdeteksi untuk divisualisasikan.
          </div>
        ) : null}

        {activeStory ? (
          <div className="space-y-5 p-5">
            <div className="rounded-2xl border border-border bg-muted/20 p-4">
              <div className="flex flex-col gap-3 lg:flex-row lg:items-start lg:justify-between">
                <div>
                  <div className="flex items-center gap-2 text-primary">
                    <RadioTower className="h-4 w-4" />
                    <span className="text-xs font-medium uppercase tracking-[0.18em] text-muted-foreground">Topic Flow</span>
                  </div>
                  <h5 className="mt-1.5 break-all text-lg font-semibold text-foreground">{activeStory.sourceTopic.name}</h5>
                  <p className="mt-1 text-sm text-muted-foreground">
                    {shortenBootstrap(activeStory.sourceCluster.bootstrapServers)} ke{" "}
                    {activeStory.branches.length === 1
                      ? shortenBootstrap(activeStory.branches[0]?.targetCluster.bootstrapServers)
                      : `${activeStory.branches.length} sink cluster`}
                  </p>
                </div>
                <div className="flex flex-wrap items-center gap-2">
                  {Array.from(new Set(activeStory.branches.map((branch) => branch.connectorName))).map((connectorName) => (
                    <Badge key={connectorName} variant="outline">
                      {connectorName}
                    </Badge>
                  ))}
                  {Array.from(new Set(activeStory.branches.map((branch) => branch.connectEndpoint).filter(Boolean))).map((endpoint) => (
                    <Badge key={endpoint} variant="secondary">
                      {endpoint}
                    </Badge>
                  ))}
                  <Badge variant={activeStory.branches.length > 1 ? "default" : "secondary"}>
                    {activeStory.branches.length > 1 ? `Branching +${activeStory.branches.length - 1}` : "Single Path"}
                  </Badge>
                </div>
              </div>
            </div>

            <div className="overflow-x-auto">
              <div
                className="relative rounded-3xl border border-border bg-[radial-gradient(circle_at_top,_rgba(59,130,246,0.07),_transparent_35%),linear-gradient(180deg,rgba(248,250,252,0.55),rgba(248,250,252,0.15))] p-4 dark:bg-[radial-gradient(circle_at_top,_rgba(56,189,248,0.12),_transparent_35%),linear-gradient(180deg,rgba(15,23,42,0.65),rgba(15,23,42,0.35))]"
                style={{ minWidth: GRAPH_MIN_WIDTH, height: layout.height }}
              >
                <svg className="pointer-events-none absolute inset-0 z-[1] h-full w-full" aria-hidden="true">
                  <defs>
                    <linearGradient id="mirror-branch-edge" x1="0%" x2="100%" y1="0%" y2="0%">
                      <stop offset="0%" stopColor="rgb(248 113 113 / 0.9)" />
                      <stop offset="50%" stopColor="rgb(249 115 22 / 0.88)" />
                      <stop offset="100%" stopColor="rgb(56 189 248 / 0.9)" />
                    </linearGradient>
                  </defs>
                  {layout.edges.map((edge) => {
                    const source = nodeMap.get(edge.sourceId);
                    const target = nodeMap.get(edge.targetId);
                    if (!source || !target) return null;

                    const startX = source.x + source.width;
                    const startY = source.y + source.minHeight / 2;
                    const endX = target.x;
                    const endY = target.y + target.minHeight / 2;
                    const curveX = Math.max(42, (endX - startX) * 0.36);
                    const path = `M ${startX} ${startY} C ${startX + curveX} ${startY}, ${endX - curveX} ${endY}, ${endX} ${endY}`;
                    const isHighlighted = highlightedEdgeIds.has(edge.id);

                    return (
                      <g key={edge.id}>
                        <path
                          d={path}
                          fill="none"
                          stroke="url(#mirror-branch-edge)"
                          strokeWidth={isHighlighted ? "4.5" : "3.2"}
                          strokeOpacity={selectedNode ? (isHighlighted ? 1 : isBranchView ? 0.35 : 0.72) : 1}
                          strokeLinecap="round"
                        />
                        <path
                          d={path}
                          fill="none"
                          stroke="rgb(255 255 255 / 0.88)"
                          strokeWidth={isHighlighted ? "2.2" : "1.5"}
                          strokeOpacity={selectedNode ? (isHighlighted ? 0.95 : isBranchView ? 0.38 : 0.8) : 0.8}
                          strokeLinecap="round"
                          strokeDasharray="10 12"
                        >
                          <animate
                            attributeName="stroke-dashoffset"
                            from="0"
                            to="44"
                            dur={selectedNode ? (isHighlighted ? "1.1s" : "1.9s") : "1.5s"}
                            repeatCount="indefinite"
                          />
                        </path>
                      </g>
                    );
                  })}
                </svg>

                {layout.nodes.map((node) => {
                  const isConnector = node.type === "mirror-connector";
                  const Icon = node.type === "mirror-connector" ? GitFork : node.type.includes("topic") ? RadioTower : Server;

                  return (
                    <button
                      key={node.id}
                      type="button"
                      onClick={() => setSelectedNodeId(node.id)}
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
                        {isConnector && node.status ? (
                          <span className={`rounded-full border px-2 py-1 text-[10px] font-medium uppercase ${statusTone(node.status)}`}>
                            {node.status}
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

                {activeStory.branches.length > 1 ? (
                  <div className="absolute bottom-4 left-0 right-0 z-10 px-8">
                    <div className="grid grid-cols-4 gap-4">
                      {["cluster", "consume", "replicate", "publish"].map((label, index) => {
                        const segmentEdges = layout.edges.filter((edge) => edge.label === label);
                        const isHighlighted = segmentEdges.some((edge) => highlightedEdgeIds.has(edge.id));
                        return (
                          <div
                            key={`${label}-${index}`}
                            className={`rounded-full border px-3 py-2 text-center text-[11px] font-medium uppercase tracking-[0.14em] transition ${
                              isHighlighted
                                ? "border-primary/40 bg-primary/10 text-foreground"
                                : "border-border bg-background/70 text-muted-foreground"
                            }`}
                          >
                            {label}
                          </div>
                        );
                      })}
                    </div>
                  </div>
                ) : null}
              </div>
            </div>

            <div className="grid gap-4 xl:grid-cols-[minmax(0,1.3fr)_minmax(0,0.7fr)]">
              <div className="rounded-2xl border border-border bg-card p-4">
                <h5 className="text-lg font-semibold text-foreground">Node Detail</h5>
                {selectedNode ? (
                  <div className="mt-3 space-y-4">
                    <div>
                      <p className="text-xs uppercase tracking-[0.18em] text-muted-foreground">{selectedNode.title}</p>
                      <h6 className="mt-2 break-all text-lg font-semibold text-foreground">{selectedNode.subtitle}</h6>
                      <p className="mt-2 text-sm text-muted-foreground">{selectedNode.description}</p>
                    </div>
                    <div className="flex flex-wrap gap-2">
                      {selectedNode.badges.map((badge) => (
                        <Badge key={`${selectedNode.id}-${badge}`} variant="outline" className="break-all">
                          {badge}
                        </Badge>
                      ))}
                    </div>
                    <div className="space-y-2">
                      {selectedNode.lines.map((line) => (
                        <div key={`${selectedNode.id}-${line}`} className="rounded-xl bg-muted/30 px-3 py-2 text-sm text-foreground">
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
                  Story ini mengambil topic <span className="font-medium text-foreground">{activeStory.sourceTopic.name}</span> dari
                  cluster source <span className="font-medium text-foreground">{shortenBootstrap(activeStory.sourceCluster.bootstrapServers)}</span>.
                  Saat ini terdeteksi <span className="font-medium text-foreground">{activeStory.branches.length}</span> jalur mirror ke sisi kanan.
                  Jika nanti ada lebih banyak sink cluster untuk source topic yang sama, graph ini akan tetap
                  memakai pola branch yang sama.
                </p>
                <div className="mt-3 space-y-3 text-sm">
                  <div className="rounded-xl bg-muted/30 px-3 py-2">
                    <p className="text-xs uppercase tracking-[0.18em] text-muted-foreground">Source Topic</p>
                    <p className="mt-1 break-all font-medium text-foreground">{activeStory.sourceTopic.name}</p>
                  </div>
                  <div className="rounded-xl bg-muted/30 px-3 py-2">
                    <p className="text-xs uppercase tracking-[0.18em] text-muted-foreground">Source Cluster</p>
                    <p className="mt-1 break-all font-medium text-foreground">{activeStory.sourceCluster.bootstrapServers}</p>
                  </div>
                  <div className="rounded-xl bg-muted/30 px-3 py-2">
                    <p className="text-xs uppercase tracking-[0.18em] text-muted-foreground">Detected Branches</p>
                    <p className="mt-1 font-medium text-foreground">{activeStory.branches.length}</p>
                  </div>
                  <div className="rounded-xl bg-muted/30 px-3 py-2">
                    <p className="text-xs uppercase tracking-[0.18em] text-muted-foreground">Target Clusters</p>
                    <div className="mt-2 flex flex-wrap gap-2">
                      {Array.from(new Set(activeStory.branches.map((branch) => branch.targetCluster.bootstrapServers))).map((cluster) => (
                        <Badge key={cluster} variant="outline" className="break-all">
                          {cluster}
                        </Badge>
                      ))}
                    </div>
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
