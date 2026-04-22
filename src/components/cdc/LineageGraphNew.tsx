import { useEffect, useMemo, useState } from "react";
import {
  AlertCircle,
  ArrowRight,
  Braces,
  Cable,
  ChevronLeft,
  ChevronRight,
  Database,
  Filter,
  GitBranch,
  Loader2,
  Orbit,
  RefreshCw,
  TableProperties,
  Waypoints,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import { Badge } from "@/components/ui/badge";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { Switch } from "@/components/ui/switch";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { apiUrl } from "@/lib/api";
import { KafkaMirrorLineage } from "@/components/cdc/KafkaMirrorLineage";

type LineageLayer = "source" | "topic" | "sink";

interface LineageNode {
  id: string;
  layer: LineageLayer;
  kind: "table" | "topic";
  label: string;
  topic?: string;
  database?: string | null;
  schema?: string | null;
  table?: string | null;
  dbType?: string | null;
  connectorNames?: string[];
  statuses?: string[];
  columns?: string[];
}

interface LineageEdge {
  id: string;
  source: string;
  target: string;
  label?: string;
}

interface LineageGraphResponse {
  generatedAt: string;
  connectHostPort: string;
  nodes: LineageNode[];
  edges: LineageEdge[];
  warnings: string[];
  stats: {
    sources: number;
    topics: number;
    sinks: number;
    connectors: number;
  };
}

interface PositionedNode extends LineageNode {
  x: number;
  y: number;
  width: number;
  height: number;
}

interface TopicStory {
  topicNode: LineageNode;
  sources: LineageNode[];
  sinks: LineageNode[];
  connectors: string[];
  branching: boolean;
}

interface TopicField {
  name: string;
  type?: string;
}

interface TopicDetailsResponse {
  topic: string;
  schemaSource: string;
  schemaSubject?: string | null;
  fields: TopicField[];
  rawSchema?: string | null;
  samplePayload: Record<string, unknown>;
  upstream: LineageNode[];
  downstream: LineageNode[];
  connectorNames: string[];
}

const COLUMN_X: Record<LineageLayer, number> = {
  source: 60,
  topic: 430,
  sink: 800,
};

const NODE_WIDTH: Record<LineageLayer, number> = {
  source: 260,
  topic: 260,
  sink: 260,
};

const BASE_NODE_HEIGHT: Record<LineageLayer, number> = {
  source: 142,
  topic: 128,
  sink: 142,
};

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

const computeHeight = (node: LineageNode) => {
  const columnCount = Math.min(node.columns?.length || 0, 6);
  return BASE_NODE_HEIGHT[node.layer] + columnCount * 18;
};

const average = (values: number[]) => {
  if (values.length === 0) return 0;
  return values.reduce((sum, value) => sum + value, 0) / values.length;
};

const formatTablePath = (node: LineageNode) => {
  const parts = [node.database, node.schema, node.table].filter(Boolean);
  return parts.length > 0 ? parts.join(".") : node.label;
};

const nodeIcon = (node: LineageNode) => {
  if (node.layer === "topic") return <Waypoints className="h-4 w-4" />;
  return <Database className="h-4 w-4" />;
};

const getNodeTitle = (node: LineageNode) => {
  if (node.layer === "topic") return node.topic || node.label;
  return formatTablePath(node);
};

const layoutGraph = (graph: LineageGraphResponse): { nodes: PositionedNode[]; edges: LineageEdge[]; height: number } => {
  const nodesById = new Map(graph.nodes.map((node) => [node.id, node]));
  const topicNodes = graph.nodes
    .filter((node) => node.layer === "topic")
    .sort((left, right) => left.label.localeCompare(right.label));

  const topicIndex = new Map<string, number>();
  topicNodes.forEach((node, index) => topicIndex.set(node.id, index));

  const sourceNodes = graph.nodes
    .filter((node) => node.layer === "source")
    .sort((left, right) => left.label.localeCompare(right.label));
  const sinkNodes = graph.nodes
    .filter((node) => node.layer === "sink")
    .sort((left, right) => left.label.localeCompare(right.label));

  const assignPositions = (nodes: LineageNode[], relationLookup: Map<string, string[]>) => {
    const sorted = [...nodes].sort((left, right) => {
      const leftTopics = (relationLookup.get(left.id) || []).map((id) => topicIndex.get(id) ?? 0);
      const rightTopics = (relationLookup.get(right.id) || []).map((id) => topicIndex.get(id) ?? 0);
      return average(leftTopics) - average(rightTopics) || left.label.localeCompare(right.label);
    });

    let previousY = 40;
    return sorted.map((node) => {
      const nodeHeight = computeHeight(node);
      const relatedTopicIndexes = (relationLookup.get(node.id) || [])
        .map((id) => topicIndex.get(id))
        .filter((value): value is number => typeof value === "number");
      const desiredY = relatedTopicIndexes.length > 0 ? 80 + average(relatedTopicIndexes) * 300 : previousY;
      const y = Math.max(desiredY, previousY);
      previousY = y + nodeHeight + 56;

      return {
        ...node,
        x: COLUMN_X[node.layer],
        y,
        width: NODE_WIDTH[node.layer],
        height: nodeHeight,
      };
    });
  };

  const topicPositions: PositionedNode[] = topicNodes.map((node, index) => ({
    ...node,
    x: COLUMN_X.topic,
    y: 80 + index * 300,
    width: NODE_WIDTH.topic,
    height: computeHeight(node),
  }));

  const sourceRelations = new Map<string, string[]>();
  const sinkRelations = new Map<string, string[]>();

  graph.edges.forEach((edge) => {
    const sourceNode = nodesById.get(edge.source);
    const targetNode = nodesById.get(edge.target);

    if (sourceNode?.layer === "source" && targetNode?.layer === "topic") {
      sourceRelations.set(edge.source, [...(sourceRelations.get(edge.source) || []), edge.target]);
    }

    if (sourceNode?.layer === "topic" && targetNode?.layer === "sink") {
      sinkRelations.set(edge.target, [...(sinkRelations.get(edge.target) || []), edge.source]);
    }
  });

  const positionedNodes = [
    ...assignPositions(sourceNodes, sourceRelations),
    ...topicPositions,
    ...assignPositions(sinkNodes, sinkRelations),
  ];
  const maxBottom = Math.max(...positionedNodes.map((node) => node.y + node.height), 420);

  return {
    nodes: positionedNodes,
    edges: graph.edges,
    height: maxBottom + 80,
  };
};

const buildFilteredGraph = (
  graph: LineageGraphResponse,
  selectedTopic: string,
  selectedConnector: string,
): LineageGraphResponse => {
  const allowedEdges = graph.edges.filter((edge) => {
    const topicMatches =
      selectedTopic === "all" ||
      edge.source === selectedTopic ||
      edge.target === selectedTopic;
    const connectorMatches = selectedConnector === "all" || edge.label === selectedConnector;
    return topicMatches && connectorMatches;
  });

  const includedNodeIds = new Set<string>();
  allowedEdges.forEach((edge) => {
    includedNodeIds.add(edge.source);
    includedNodeIds.add(edge.target);
  });

  const nodes = graph.nodes.filter((node) => includedNodeIds.has(node.id));

  return {
    ...graph,
    nodes,
    edges: allowedEdges,
    stats: {
      sources: nodes.filter((node) => node.layer === "source").length,
      topics: nodes.filter((node) => node.layer === "topic").length,
      sinks: nodes.filter((node) => node.layer === "sink").length,
      connectors: new Set(nodes.flatMap((node) => node.connectorNames || [])).size,
    },
  };
};

export function LineageGraphNew() {
  const [graph, setGraph] = useState<LineageGraphResponse | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [selectedTopic, setSelectedTopic] = useState("all");
  const [topicPage, setTopicPage] = useState(0);
  const [selectedConnector, setSelectedConnector] = useState("all");
  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(null);
  const [autoRefresh, setAutoRefresh] = useState(false);
  const [topicDetails, setTopicDetails] = useState<TopicDetailsResponse | null>(null);
  const [topicDetailsLoading, setTopicDetailsLoading] = useState(false);
  const [topicDetailsError, setTopicDetailsError] = useState<string | null>(null);

  const fetchGraph = async () => {
    setLoading(true);
    setError(null);
    const controller = new AbortController();
    const timeoutId = window.setTimeout(() => controller.abort(), 15000);

    try {
      const response = await fetch(apiUrl("/lineage/graph"), { signal: controller.signal });
      if (!response.ok) {
        let errorMessage = "Gagal mengambil graph lineage dari backend";
        try {
          const errorPayload = (await response.json()) as { detail?: string };
          if (errorPayload?.detail) {
            errorMessage = `${errorMessage}: ${errorPayload.detail}`;
          }
        } catch {
          // Ignore invalid error payloads and use the default message.
        }
        throw new Error(errorMessage);
      }

      const data = (await response.json()) as LineageGraphResponse;
      setGraph(data);
    } catch (caughtError) {
      if (caughtError instanceof DOMException && caughtError.name === "AbortError") {
        setError("Permintaan lineage timeout setelah 15 detik. Cek proxy frontend atau backend metadata connector.");
      } else {
        setError(caughtError instanceof Error ? caughtError.message : "Terjadi kesalahan saat memuat lineage");
      }
    } finally {
      window.clearTimeout(timeoutId);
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

  const topicOptions = useMemo(() => {
    if (!graph) return [];
    return graph.nodes
      .filter((node) => node.layer === "topic")
      .map((node) => ({ id: node.id, label: node.topic || node.label }))
      .sort((left, right) => left.label.localeCompare(right.label));
  }, [graph]);

  const connectorOptions = useMemo(() => {
    if (!graph) return [];
    return Array.from(new Set(graph.edges.map((edge) => edge.label).filter(Boolean) as string[])).sort((a, b) =>
      a.localeCompare(b),
    );
  }, [graph]);

  const connectorFilteredGraph = useMemo(() => {
    if (!graph) return null;
    return buildFilteredGraph(graph, "all", selectedConnector);
  }, [graph, selectedConnector]);

  const topicStories = useMemo(() => {
    if (!connectorFilteredGraph) return [] as TopicStory[];

    const nodeMap = new Map(connectorFilteredGraph.nodes.map((node) => [node.id, node]));

    return connectorFilteredGraph.nodes
      .filter((node) => node.layer === "topic")
      .map((topicNode) => {
        const sources = connectorFilteredGraph.edges
          .filter((edge) => edge.target === topicNode.id)
          .map((edge) => nodeMap.get(edge.source))
          .filter((node): node is LineageNode => Boolean(node) && node.layer === "source");

        const sinks = connectorFilteredGraph.edges
          .filter((edge) => edge.source === topicNode.id)
          .map((edge) => nodeMap.get(edge.target))
          .filter((node): node is LineageNode => Boolean(node) && node.layer === "sink");

        const connectors = Array.from(
          new Set([
            ...sources.flatMap((node) => node.connectorNames || []),
            ...sinks.flatMap((node) => node.connectorNames || []),
          ]),
        );

        return {
          topicNode,
          sources,
          sinks,
          connectors,
          branching: sinks.length > 1,
        };
      })
      .sort((left, right) => (left.topicNode.topic || left.topicNode.label).localeCompare(right.topicNode.topic || right.topicNode.label));
  }, [connectorFilteredGraph]);

  useEffect(() => {
    if (topicStories.length === 0) {
      setTopicPage(0);
      return;
    }

    if (topicPage > topicStories.length - 1) {
      setTopicPage(topicStories.length - 1);
    }
  }, [topicStories, topicPage]);

  useEffect(() => {
    if (selectedTopic === "all") return;
    const index = topicStories.findIndex((story) => story.topicNode.id === selectedTopic);
    if (index >= 0 && index !== topicPage) {
      setTopicPage(index);
    }
  }, [selectedTopic, topicStories, topicPage]);

  const activePagedTopicId = topicStories[topicPage]?.topicNode.id || "all";
  const effectiveTopicFilter = selectedTopic === "all" ? activePagedTopicId : selectedTopic;

  const filteredGraph = useMemo(() => {
    if (!graph) return null;
    return buildFilteredGraph(graph, effectiveTopicFilter, selectedConnector);
  }, [graph, effectiveTopicFilter, selectedConnector]);

  const layout = useMemo(() => {
    if (!filteredGraph) return null;
    return layoutGraph(filteredGraph);
  }, [filteredGraph]);

  useEffect(() => {
    if (!filteredGraph?.nodes.length) {
      setSelectedNodeId(null);
      return;
    }

    if (selectedNodeId && filteredGraph.nodes.some((node) => node.id === selectedNodeId)) {
      return;
    }

    const preferredTopicNode = filteredGraph.nodes.find((node) => node.layer === "topic");
    setSelectedNodeId(preferredTopicNode?.id || filteredGraph.nodes[0]?.id || null);
  }, [filteredGraph, selectedNodeId]);

  const selectedNode = useMemo(
    () => filteredGraph?.nodes.find((node) => node.id === selectedNodeId) || null,
    [filteredGraph, selectedNodeId],
  );

  useEffect(() => {
    if (!selectedNode || selectedNode.layer !== "topic" || !selectedNode.topic) {
      setTopicDetails(null);
      setTopicDetailsLoading(false);
      setTopicDetailsError(null);
      return;
    }

    let cancelled = false;

    const loadTopicDetails = async () => {
      setTopicDetailsLoading(true);
      setTopicDetailsError(null);
      try {
        const response = await fetch(`${apiUrl("/lineage/topic-details")}?topic=${encodeURIComponent(selectedNode.topic || "")}`);
        if (!response.ok) {
          throw new Error("Gagal mengambil detail topic");
        }
        const data = (await response.json()) as TopicDetailsResponse;
        if (!cancelled) {
          setTopicDetails(data);
        }
      } catch (caughtError) {
        if (!cancelled) {
          setTopicDetails(null);
          setTopicDetailsError(caughtError instanceof Error ? caughtError.message : "Gagal mengambil detail topic");
        }
      } finally {
        if (!cancelled) {
          setTopicDetailsLoading(false);
        }
      }
    };

    void loadTopicDetails();

    return () => {
      cancelled = true;
    };
  }, [selectedNode]);

  const selectedNodeRelations = useMemo(() => {
    if (!filteredGraph || !selectedNode) {
      return { upstream: [] as LineageNode[], downstream: [] as LineageNode[] };
    }

    const nodeMap = new Map(filteredGraph.nodes.map((node) => [node.id, node]));
    const upstream = filteredGraph.edges
      .filter((edge) => edge.target === selectedNode.id)
      .map((edge) => nodeMap.get(edge.source))
      .filter((node): node is LineageNode => Boolean(node));
    const downstream = filteredGraph.edges
      .filter((edge) => edge.source === selectedNode.id)
      .map((edge) => nodeMap.get(edge.target))
      .filter((node): node is LineageNode => Boolean(node));

    return { upstream, downstream };
  }, [filteredGraph, selectedNode]);

  const inferredMappings = useMemo(() => {
    if (!filteredGraph) return [];

    const nodeMap = new Map(filteredGraph.nodes.map((node) => [node.id, node]));
    const results: Array<{
      source: LineageNode;
      topic: LineageNode;
      sink: LineageNode;
      matchedColumns: string[];
    }> = [];

    filteredGraph.edges
      .filter((edge) => {
        const source = nodeMap.get(edge.source);
        const target = nodeMap.get(edge.target);
        return source?.layer === "source" && target?.layer === "topic";
      })
      .forEach((sourceEdge) => {
        const topicNode = nodeMap.get(sourceEdge.target);
        const sourceNode = nodeMap.get(sourceEdge.source);
        if (!topicNode || !sourceNode) return;

        filteredGraph.edges
          .filter((edge) => edge.source === topicNode.id)
          .forEach((sinkEdge) => {
            const sinkNode = nodeMap.get(sinkEdge.target);
            if (!sinkNode) return;

            const sourceColumns = new Set((sourceNode.columns || []).map((column) => column.toLowerCase()));
            const matchedColumns = (sinkNode.columns || []).filter((column) => sourceColumns.has(column.toLowerCase()));

            results.push({
              source: sourceNode,
              topic: topicNode,
              sink: sinkNode,
              matchedColumns,
            });
          });
      });

    return results;
  }, [filteredGraph]);

  const selectedMappings = useMemo(() => {
    if (!selectedNode) return inferredMappings;

    return inferredMappings.filter((mapping) => {
      if (selectedNode.layer === "topic") return mapping.topic.id === selectedNode.id;
      if (selectedNode.layer === "source") return mapping.source.id === selectedNode.id;
      if (selectedNode.layer === "sink") return mapping.sink.id === selectedNode.id;
      return true;
    });
  }, [inferredMappings, selectedNode]);

  const highlightedNodeIds = useMemo(() => {
    if (!filteredGraph || !selectedNode) return new Set<string>();

    const nodeIds = new Set<string>([selectedNode.id]);
    filteredGraph.edges.forEach((edge) => {
      if (edge.source === selectedNode.id || edge.target === selectedNode.id) {
        nodeIds.add(edge.source);
        nodeIds.add(edge.target);
      }
    });
    return nodeIds;
  }, [filteredGraph, selectedNode]);

  const highlightedEdgeIds = useMemo(() => {
    if (!filteredGraph || !selectedNode) return new Set<string>();

    return new Set(
      filteredGraph.edges
        .filter((edge) => edge.source === selectedNode.id || edge.target === selectedNode.id)
        .map((edge) => edge.id),
    );
  }, [filteredGraph, selectedNode]);

  const activeStory = topicStories[topicPage] || null;

  return (
    <Tabs defaultValue="database" className="space-y-6">
      <div className="flex flex-col gap-4 lg:flex-row lg:items-start lg:justify-between">
        <div className="space-y-2">
          <div className="flex items-center gap-2">
            <GitBranch className="h-5 w-5 text-primary" />
            <h2 className="text-2xl font-semibold tracking-tight text-foreground">Data Lineage New</h2>
          </div>
          <p className="max-w-3xl text-sm text-muted-foreground">
            Visualisasi data lineage dari connector aktif. Mode database tetap menampilkan alur
            source table ke Kafka topic lalu bercabang ke sink table, sementara mode Kafka Mirror
            menampilkan replikasi topic antar cluster.
          </p>
        </div>

        <Button variant="outline" onClick={() => void fetchGraph()} disabled={loading} className="self-start">
          {loading ? <Loader2 className="mr-2 h-4 w-4 animate-spin" /> : <RefreshCw className="mr-2 h-4 w-4" />}
          Refresh Graph
        </Button>
      </div>

      <TabsList className="grid w-full max-w-[420px] grid-cols-2">
        <TabsTrigger value="database">Database CDC</TabsTrigger>
        <TabsTrigger value="mirror">Kafka Mirror</TabsTrigger>
      </TabsList>

      <TabsContent value="database" className="mt-0 space-y-6">

      {filteredGraph ? (
        <div className="grid gap-4 md:grid-cols-4">
          <div className="rounded-xl border border-border bg-card p-4">
            <p className="text-xs uppercase tracking-[0.2em] text-muted-foreground">Source Tables</p>
            <p className="mt-2 text-3xl font-semibold text-foreground">{filteredGraph.stats.sources}</p>
          </div>
          <div className="rounded-xl border border-border bg-card p-4">
            <p className="text-xs uppercase tracking-[0.2em] text-muted-foreground">Kafka Topics</p>
            <p className="mt-2 text-3xl font-semibold text-foreground">{filteredGraph.stats.topics}</p>
          </div>
          <div className="rounded-xl border border-border bg-card p-4">
            <p className="text-xs uppercase tracking-[0.2em] text-muted-foreground">Sink Tables</p>
            <p className="mt-2 text-3xl font-semibold text-foreground">{filteredGraph.stats.sinks}</p>
          </div>
          <div className="rounded-xl border border-border bg-card p-4">
            <p className="text-xs uppercase tracking-[0.2em] text-muted-foreground">Connect Endpoint</p>
            <p className="mt-2 text-sm font-medium text-foreground">{filteredGraph.connectHostPort}</p>
            <p className="mt-1 text-xs text-muted-foreground">
              Generated {new Date(filteredGraph.generatedAt).toLocaleString()}
            </p>
          </div>
        </div>
      ) : null}

      {topicStories.length ? (
        <div className="rounded-2xl border border-border bg-card">
          <div className="border-b border-border px-5 py-4">
            <div className="flex flex-col gap-3 md:flex-row md:items-center md:justify-between">
              <div>
                <h3 className="text-lg font-semibold text-foreground">Pipeline Stories</h3>
                <p className="text-sm text-muted-foreground">
                  Fokus satu topic flow per halaman supaya tampilan tetap bersih saat pipeline bertambah.
                </p>
              </div>
              <div className="flex items-center gap-2 self-start md:self-auto">
                <Button
                  variant="outline"
                  size="icon"
                  className="h-9 w-9"
                  onClick={() => {
                    setSelectedTopic("all");
                    setTopicPage((current) => (current > 0 ? current - 1 : topicStories.length - 1));
                  }}
                  disabled={topicStories.length <= 1}
                >
                  <ChevronLeft className="h-4 w-4" />
                </Button>
                <div className="rounded-lg border border-border px-3 py-2 text-sm text-muted-foreground">
                  Topic {topicPage + 1} / {topicStories.length}
                </div>
                <Button
                  variant="outline"
                  size="icon"
                  className="h-9 w-9"
                  onClick={() => {
                    setSelectedTopic("all");
                    setTopicPage((current) => (current + 1) % topicStories.length);
                  }}
                  disabled={topicStories.length <= 1}
                >
                  <ChevronRight className="h-4 w-4" />
                </Button>
              </div>
            </div>
          </div>
          <div className="p-4">
            {activeStory ? (
              <button
                key={activeStory.topicNode.id}
                type="button"
                onClick={() => {
                  setSelectedTopic(activeStory.topicNode.id);
                  setSelectedNodeId(activeStory.topicNode.id);
                }}
                className={`w-full rounded-2xl border p-3.5 text-left transition ${
                  effectiveTopicFilter === activeStory.topicNode.id
                    ? "border-primary bg-primary/5 shadow-sm"
                    : "border-border hover:border-primary/40"
                }`}
              >
                <div className="flex items-start justify-between gap-3">
                  <div className="min-w-0">
                    <div className="flex items-center gap-2 text-primary">
                      <Orbit className="h-4 w-4" />
                      <span className="text-xs font-medium uppercase tracking-[0.2em] text-muted-foreground">
                        Topic Flow
                      </span>
                    </div>
                    <h4 className="mt-1.5 break-all text-lg font-semibold leading-6 text-foreground">
                      {activeStory.topicNode.topic || activeStory.topicNode.label}
                    </h4>
                  </div>
                  <div className="flex flex-col items-end gap-2">
                    <Badge variant={activeStory.branching ? "default" : "outline"}>
                      {activeStory.branching ? "Branching" : "Linear"}
                    </Badge>
                    <Button
                      type="button"
                      variant={selectedTopic === "all" ? "outline" : "secondary"}
                      className="h-8 px-3 text-xs"
                      onClick={(event) => {
                        event.stopPropagation();
                        setSelectedTopic(selectedTopic === "all" ? activeStory.topicNode.id : "all");
                        setSelectedNodeId(activeStory.topicNode.id);
                      }}
                    >
                      {selectedTopic === "all" ? "Pin Topic" : "Unpin Topic"}
                    </Button>
                  </div>
                </div>

                <div className="mt-3 grid gap-2.5 md:grid-cols-3">
                  <div className="rounded-xl bg-muted/40 p-2.5">
                    <p className="text-[11px] uppercase tracking-[0.18em] text-muted-foreground">Source</p>
                    <p className="mt-1 text-2xl font-semibold leading-none text-foreground">{activeStory.sources.length}</p>
                  </div>
                  <div className="rounded-xl bg-muted/40 p-2.5">
                    <p className="text-[11px] uppercase tracking-[0.18em] text-muted-foreground">Connectors</p>
                    <p className="mt-1 text-2xl font-semibold leading-none text-foreground">{activeStory.connectors.length}</p>
                  </div>
                  <div className="rounded-xl bg-muted/40 p-2.5">
                    <p className="text-[11px] uppercase tracking-[0.18em] text-muted-foreground">Sinks</p>
                    <p className="mt-1 text-2xl font-semibold leading-none text-foreground">{activeStory.sinks.length}</p>
                  </div>
                </div>

                <div className="mt-3 flex flex-wrap items-center gap-1.5 text-sm text-muted-foreground">
                  {activeStory.sources.slice(0, 2).map((node) => (
                    <span key={`${activeStory.topicNode.id}-${node.id}`} className="rounded-full bg-muted px-2.5 py-1">
                      {node.table || node.label}
                    </span>
                  ))}
                  <ArrowRight className="h-4 w-4" />
                  <span className="rounded-full bg-primary/10 px-2.5 py-1 text-primary">
                    {activeStory.topicNode.label}
                  </span>
                  <ArrowRight className="h-4 w-4" />
                  {activeStory.sinks.slice(0, 2).map((node) => (
                    <span key={`${activeStory.topicNode.id}-${node.id}`} className="rounded-full bg-muted px-2.5 py-1">
                      {node.table || node.label}
                    </span>
                  ))}
                  {activeStory.sinks.length > 2 ? <span>+{activeStory.sinks.length - 2} sink lainnya</span> : null}
                </div>
              </button>
            ) : null}
          </div>
        </div>
      ) : null}

      <div className="space-y-4">
        <div className="rounded-2xl border border-border bg-card">
          <div className="border-b border-border px-5 py-4">
            <div className="flex flex-col gap-5 xl:flex-row xl:items-start xl:justify-between">
              <div className="max-w-xl">
                <h3 className="text-lg font-semibold text-foreground">Lineage Graph</h3>
                <p className="text-sm text-muted-foreground">
                  Arah aliran: source table di kiri, Kafka topic di tengah, sink table di kanan.
                </p>
              </div>

              <div className="grid gap-3 md:grid-cols-2 xl:w-[640px]">
                <div className="space-y-2">
                  <div className="flex items-center gap-2 text-xs uppercase tracking-[0.18em] text-muted-foreground">
                    <Filter className="h-3.5 w-3.5" />
                    Filter topic
                  </div>
                  <Select value={selectedTopic} onValueChange={setSelectedTopic}>
                    <SelectTrigger className="w-full">
                      <SelectValue placeholder="Semua topic" />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="all">Semua topic</SelectItem>
                      {topicOptions.map((topic) => (
                        <SelectItem key={topic.id} value={topic.id}>
                          {topic.label}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>

                <div className="space-y-2">
                  <div className="flex items-center gap-2 text-xs uppercase tracking-[0.18em] text-muted-foreground">
                    <Filter className="h-3.5 w-3.5" />
                    Filter connector
                  </div>
                  <Select value={selectedConnector} onValueChange={setSelectedConnector}>
                    <SelectTrigger className="w-full">
                      <SelectValue placeholder="Semua connector" />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="all">Semua connector</SelectItem>
                      {connectorOptions.map((connector) => (
                        <SelectItem key={connector} value={connector}>
                          {connector}
                        </SelectItem>
                      ))}
                    </SelectContent>
                  </Select>
                </div>

                <div className="md:col-span-2">
                  <div className="flex items-center justify-between rounded-xl border border-border bg-muted/30 px-4 py-3">
                    <div>
                      <p className="text-xs uppercase tracking-[0.18em] text-muted-foreground">Auto Refresh</p>
                      <p className="text-sm text-muted-foreground">Refresh otomatis tiap 15 detik.</p>
                    </div>
                    <Switch checked={autoRefresh} onCheckedChange={setAutoRefresh} />
                  </div>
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
            <div className="flex min-h-[420px] items-center justify-center">
              <Loader2 className="h-6 w-6 animate-spin text-primary" />
            </div>
          ) : null}

          {!loading && filteredGraph && layout && layout.nodes.length === 0 ? (
            <div className="flex min-h-[420px] items-center justify-center px-6 py-10 text-center text-sm text-muted-foreground">
              Tidak ada node yang cocok dengan filter saat ini.
            </div>
          ) : null}

          {layout && layout.nodes.length > 0 ? (
            <div className="overflow-x-auto px-4 py-5">
              <div className="relative min-w-[1160px]" style={{ height: layout.height }}>
                <svg className="absolute inset-0 h-full w-full" aria-hidden="true">
                    <defs>
                      <linearGradient id="lineage-edge" x1="0%" x2="100%" y1="0%" y2="0%">
                        <stop offset="0%" stopColor="rgb(248 113 113 / 0.85)" />
                        <stop offset="50%" stopColor="rgb(249 115 22 / 0.85)" />
                        <stop offset="100%" stopColor="rgb(56 189 248 / 0.85)" />
                      </linearGradient>
                    </defs>
                    {layout.edges.map((edge) => {
                      const source = layout.nodes.find((node) => node.id === edge.source);
                      const target = layout.nodes.find((node) => node.id === edge.target);

                      if (!source || !target) return null;

                      const startX = source.x + source.width;
                      const startY = source.y + source.height / 2;
                      const endX = target.x;
                      const endY = target.y + target.height / 2;
                      const curveX = (endX - startX) * 0.42;
                      const path = `M ${startX} ${startY} C ${startX + curveX} ${startY}, ${endX - curveX} ${endY}, ${endX} ${endY}`;

                      return (
                        <g key={edge.id}>
                          <path
                            d={path}
                            fill="none"
                            stroke="url(#lineage-edge)"
                            strokeWidth={highlightedEdgeIds.has(edge.id) ? "4.5" : "3"}
                            strokeOpacity={selectedNode ? (highlightedEdgeIds.has(edge.id) ? 1 : 0.18) : 1}
                            strokeLinecap="round"
                          />
                          <path
                            d={path}
                            fill="none"
                            stroke="rgb(255 255 255 / 0.88)"
                            strokeWidth={highlightedEdgeIds.has(edge.id) ? "2.2" : "1.5"}
                            strokeOpacity={selectedNode ? (highlightedEdgeIds.has(edge.id) ? 0.95 : 0.28) : 0.7}
                            strokeLinecap="round"
                            strokeDasharray="10 12"
                          >
                            <animate
                              attributeName="stroke-dashoffset"
                              from="44"
                              to="0"
                              dur={selectedNode ? (highlightedEdgeIds.has(edge.id) ? "1.1s" : "1.9s") : "1.5s"}
                              repeatCount="indefinite"
                            />
                          </path>
                          {edge.label ? (
                            <text
                              x={(startX + endX) / 2}
                              y={(startY + endY) / 2 - 8}
                              textAnchor="middle"
                              className="fill-muted-foreground text-[10px]"
                              opacity={selectedNode ? (highlightedEdgeIds.has(edge.id) ? 1 : 0.35) : 1}
                            >
                              {edge.label}
                            </text>
                          ) : null}
                        </g>
                      );
                    })}
                </svg>

                {layout.nodes.map((node) => {
                  const isSelected = node.id === selectedNodeId;

                  return (
                    <button
                      key={node.id}
                      type="button"
                      onClick={() => setSelectedNodeId(node.id)}
                      className={`absolute rounded-2xl border bg-background/95 p-3.5 text-left shadow-lg shadow-black/5 backdrop-blur transition ${
                        isSelected
                          ? "border-primary shadow-primary/20 ring-2 ring-primary/20"
                          : highlightedNodeIds.size > 0 && !highlightedNodeIds.has(node.id)
                            ? "border-border opacity-35"
                            : "border-border hover:border-primary/40"
                      }`}
                      style={{
                        left: node.x,
                        top: node.y,
                        width: node.width,
                        minHeight: node.height,
                      }}
                    >
                      <div className="flex items-start justify-between gap-3">
                        <div className="min-w-0 space-y-1">
                          <div className="flex items-center gap-2 text-primary">
                            {nodeIcon(node)}
                            <span className="text-xs font-medium uppercase tracking-[0.2em] text-muted-foreground">
                              {node.layer}
                            </span>
                          </div>
                          <h4 className="break-words text-sm font-semibold leading-5 text-foreground">{node.label}</h4>
                        </div>
                        <Badge variant="outline" className="shrink-0 self-start capitalize">
                          {node.kind}
                        </Badge>
                      </div>

                      {node.layer === "topic" ? (
                        <p className="mt-2.5 break-all pr-2 text-xs text-muted-foreground">{node.topic}</p>
                      ) : (
                        <>
                          <p className="mt-2.5 break-words text-xs text-muted-foreground">{formatTablePath(node)}</p>
                          <div className="mt-2 flex flex-wrap gap-1.5">
                            {node.dbType ? <Badge variant="secondary">{node.dbType}</Badge> : null}
                            {(node.statuses || []).slice(0, 2).map((status) => (
                              <span
                                key={`${node.id}-${status}`}
                                className={`rounded-full border px-2 py-0.5 text-[10px] font-medium uppercase ${statusTone(status)}`}
                              >
                                {status}
                              </span>
                            ))}
                          </div>
                        </>
                      )}

                      {node.connectorNames?.length ? (
                        <div className="mt-3.5">
                          <p className="text-[11px] font-medium uppercase tracking-[0.18em] text-muted-foreground">
                            Connectors
                          </p>
                          <div className="mt-2 flex flex-wrap gap-1.5">
                            {node.connectorNames.slice(0, 4).map((connectorName) => (
                              <Badge
                                key={`${node.id}-${connectorName}`}
                                variant="outline"
                                className="max-w-full break-all whitespace-normal"
                              >
                                {connectorName}
                              </Badge>
                            ))}
                          </div>
                        </div>
                      ) : null}

                      {node.columns?.length ? (
                        <div className="mt-3.5">
                          <div className="mb-2 flex items-center gap-2 text-[11px] font-medium uppercase tracking-[0.18em] text-muted-foreground">
                            <TableProperties className="h-3.5 w-3.5" />
                            Columns
                          </div>
                          <div className="flex flex-wrap gap-1.5">
                            {node.columns.slice(0, 4).map((column) => (
                              <span
                                key={`${node.id}-${column}`}
                                className="rounded-full bg-muted px-2 py-1 text-[11px] font-medium text-muted-foreground"
                              >
                                {column}
                              </span>
                            ))}
                          </div>
                        </div>
                      ) : null}
                    </button>
                  );
                })}
              </div>
            </div>
          ) : null}
        </div>

        <div className="grid gap-4 xl:grid-cols-[380px_minmax(0,1fr)]">
          <div className="rounded-2xl border border-border bg-card">
            <div className="border-b border-border px-5 py-4">
              <h3 className="text-lg font-semibold text-foreground">Node Detail</h3>
              <p className="text-sm text-muted-foreground">Klik node di graph untuk melihat metadata dan hubungan lineage.</p>
            </div>

            {selectedNode ? (
              <div className="space-y-6 px-5 py-5">
                <div>
                  <div className="flex items-center gap-2 text-primary">
                    {nodeIcon(selectedNode)}
                    <span className="text-xs font-medium uppercase tracking-[0.18em] text-muted-foreground">
                      {selectedNode.layer}
                    </span>
                  </div>
                  <h4 className="mt-2 text-lg font-semibold text-foreground">{selectedNode.label}</h4>
                  <p className="mt-1 break-words text-sm text-muted-foreground">{getNodeTitle(selectedNode)}</p>
                </div>

                {selectedNode.connectorNames?.length ? (
                  <div>
                    <p className="text-xs uppercase tracking-[0.18em] text-muted-foreground">Connectors</p>
                    <div className="mt-2 flex flex-wrap gap-2">
                      {selectedNode.connectorNames.map((connectorName) => (
                        <Badge key={`${selectedNode.id}-${connectorName}`} variant="outline">
                          {connectorName}
                        </Badge>
                      ))}
                    </div>
                  </div>
                ) : null}

                <div className="space-y-4">
                  <div>
                    <p className="text-xs uppercase tracking-[0.18em] text-muted-foreground">Upstream</p>
                    <div className="mt-2 space-y-2">
                      {selectedNodeRelations.upstream.length ? (
                        selectedNodeRelations.upstream.map((node) => (
                          <button
                            key={`${selectedNode.id}-up-${node.id}`}
                            type="button"
                            onClick={() => setSelectedNodeId(node.id)}
                            className="block w-full rounded-xl border border-border bg-muted/40 px-3 py-2 text-left text-sm leading-5 hover:border-primary/40 break-words"
                          >
                            {getNodeTitle(node)}
                          </button>
                        ))
                      ) : (
                        <div className="rounded-xl border border-dashed border-border bg-muted/20 px-3 py-2 text-sm text-muted-foreground">
                          Tidak ada upstream node.
                        </div>
                      )}
                    </div>
                  </div>
                  <div>
                    <p className="text-xs uppercase tracking-[0.18em] text-muted-foreground">Downstream</p>
                    <div className="mt-2 space-y-2">
                      {selectedNodeRelations.downstream.length ? (
                        selectedNodeRelations.downstream.map((node) => (
                          <button
                            key={`${selectedNode.id}-down-${node.id}`}
                            type="button"
                            onClick={() => setSelectedNodeId(node.id)}
                            className="block w-full rounded-xl border border-border bg-muted/40 px-3 py-2 text-left text-sm leading-5 hover:border-primary/40 break-words"
                          >
                            {getNodeTitle(node)}
                          </button>
                        ))
                      ) : (
                        <div className="rounded-xl border border-dashed border-border bg-muted/20 px-3 py-2 text-sm text-muted-foreground">
                          Tidak ada downstream node.
                        </div>
                      )}
                    </div>
                  </div>
                </div>

                {selectedNode.layer === "topic" ? (
                  <div className="rounded-xl border border-primary/20 bg-primary/5 p-4">
                    <p className="text-xs uppercase tracking-[0.18em] text-primary/80">Narrative</p>
                    <p className="mt-2 text-sm text-foreground">
                      Topic ini menerima data dari {selectedNodeRelations.upstream.length || 0} source dan mendistribusikan
                      event ke {selectedNodeRelations.downstream.length || 0} sink. Ini adalah titik terbaik untuk
                      menjelaskan branching pipeline ke client.
                    </p>
                  </div>
                ) : null}

                {selectedNode.layer === "topic" ? (
                  <div className="space-y-4">
                    <div className="flex items-center gap-2 text-xs uppercase tracking-[0.18em] text-muted-foreground">
                      <Braces className="h-3.5 w-3.5" />
                      Topic Schema
                    </div>

                    {topicDetailsLoading ? (
                      <div className="flex items-center gap-2 text-sm text-muted-foreground">
                        <Loader2 className="h-4 w-4 animate-spin" />
                        Memuat schema topic...
                      </div>
                    ) : topicDetailsError ? (
                      <div className="rounded-xl border border-destructive/20 bg-destructive/5 p-3 text-sm text-destructive">
                        {topicDetailsError}
                      </div>
                    ) : topicDetails ? (
                      <div className="space-y-4">
                        <div className="rounded-xl border border-border bg-muted/30 p-4">
                          <div className="flex flex-wrap items-center gap-2">
                            <Badge variant="outline">Source: {topicDetails.schemaSource}</Badge>
                            {topicDetails.schemaSubject ? <Badge variant="secondary">{topicDetails.schemaSubject}</Badge> : null}
                          </div>
                          <div className="mt-3 flex flex-wrap gap-2">
                            {topicDetails.fields.length ? (
                              topicDetails.fields.map((field) => (
                                <span
                                  key={`${topicDetails.topic}-${field.name}`}
                                  className="rounded-full bg-background px-2.5 py-1 text-xs font-medium text-muted-foreground"
                                >
                                  {field.name}
                                  {field.type ? ` : ${typeof field.type === "string" ? field.type : JSON.stringify(field.type)}` : ""}
                                </span>
                              ))
                            ) : (
                              <span className="text-sm text-muted-foreground">Schema field belum tersedia.</span>
                            )}
                          </div>
                        </div>

                        <div className="rounded-xl border border-border bg-[#111827] p-4 text-slate-100">
                          <div className="mb-3 flex items-center gap-2 text-xs uppercase tracking-[0.18em] text-slate-400">
                            <Braces className="h-3.5 w-3.5" />
                            Sample Payload
                          </div>
                          <pre className="overflow-x-auto whitespace-pre-wrap break-words text-xs leading-6">
                            {JSON.stringify(topicDetails.samplePayload, null, 2)}
                          </pre>
                        </div>
                      </div>
                    ) : (
                      <p className="text-sm text-muted-foreground">Belum ada detail schema untuk topic ini.</p>
                    )}
                  </div>
                ) : null}

                <div className="space-y-4">
                  <div className="flex items-center gap-2 text-xs uppercase tracking-[0.18em] text-muted-foreground">
                    <Cable className="h-3.5 w-3.5" />
                    Column Flow
                  </div>

                  {selectedMappings.length ? (
                    selectedMappings.slice(0, 4).map((mapping, index) => (
                      <div
                        key={`${mapping.source.id}-${mapping.sink.id}-${index}-detail`}
                        className="rounded-xl border border-border bg-muted/20 p-4"
                      >
                        <div className="flex flex-wrap items-center gap-2 text-sm text-foreground">
                          <span className="font-medium">{mapping.source.table || mapping.source.label}</span>
                          <ArrowRight className="h-4 w-4 text-muted-foreground" />
                          <span className="text-muted-foreground">{mapping.topic.topic || mapping.topic.label}</span>
                          <ArrowRight className="h-4 w-4 text-muted-foreground" />
                          <span className="font-medium">{mapping.sink.table || mapping.sink.label}</span>
                        </div>
                        <div className="mt-3 space-y-2">
                          {mapping.matchedColumns.length ? (
                            mapping.matchedColumns.map((column) => (
                              <div
                                key={`${mapping.source.id}-${mapping.sink.id}-${column}-flow`}
                                className="flex items-center justify-between gap-3 rounded-lg bg-background px-3 py-2 text-sm"
                              >
                                <span className="font-medium text-foreground">{column}</span>
                                <ArrowRight className="h-4 w-4 text-primary" />
                                <span className="font-medium text-foreground">{column}</span>
                              </div>
                            ))
                          ) : (
                            <p className="text-sm text-muted-foreground">
                              Belum ada kolom dengan nama yang sama antara source dan sink.
                            </p>
                          )}
                        </div>
                      </div>
                    ))
                  ) : (
                    <p className="text-sm text-muted-foreground">Belum ada flow kolom yang bisa ditampilkan untuk node ini.</p>
                  )}
                </div>

                {selectedNode.columns?.length ? (
                  <div>
                    <p className="text-xs uppercase tracking-[0.18em] text-muted-foreground">Columns</p>
                    <div className="mt-2 flex flex-wrap gap-2">
                      {selectedNode.columns.map((column) => (
                        <span
                          key={`${selectedNode.id}-column-${column}`}
                          className="rounded-full bg-muted px-2.5 py-1 text-xs font-medium text-muted-foreground"
                        >
                          {column}
                        </span>
                      ))}
                    </div>
                  </div>
                ) : null}
              </div>
            ) : (
              <div className="px-5 py-8 text-sm text-muted-foreground">Belum ada node yang dipilih.</div>
            )}
        </div>

          <div className="rounded-2xl border border-border bg-card">
            <div className="border-b border-border px-5 py-4">
              <h3 className="text-lg font-semibold text-foreground">Inferred Column Mapping</h3>
              <p className="text-sm text-muted-foreground">
                Pemetaan ini masih heuristik tahap awal: kolom dianggap match bila nama kolom source dan sink sama.
              </p>
            </div>

            <div className="space-y-4 px-5 py-5">
              {selectedMappings.length ? (
                selectedMappings.map((mapping, index) => (
                  <div key={`${mapping.source.id}-${mapping.sink.id}-${index}`} className="rounded-xl border border-border p-4">
                    <div className="flex flex-col gap-2 lg:flex-row lg:items-center lg:justify-between">
                      <div className="flex flex-wrap items-center gap-2 text-sm text-foreground">
                        <span className="font-medium">{getNodeTitle(mapping.source)}</span>
                        <ArrowRight className="h-4 w-4 text-muted-foreground" />
                        <span className="text-muted-foreground">{mapping.topic.topic || mapping.topic.label}</span>
                        <ArrowRight className="h-4 w-4 text-muted-foreground" />
                        <span className="font-medium">{getNodeTitle(mapping.sink)}</span>
                      </div>
                      <Badge variant="outline">{mapping.matchedColumns.length} matched columns</Badge>
                    </div>

                    <div className="mt-3 flex flex-wrap gap-2">
                      {mapping.matchedColumns.length ? (
                        mapping.matchedColumns.map((column) => (
                          <span
                            key={`${mapping.source.id}-${mapping.sink.id}-${column}`}
                            className="rounded-full bg-primary/10 px-2.5 py-1 text-xs font-medium text-primary"
                          >
                            {column}
                          </span>
                        ))
                      ) : (
                        <span className="text-sm text-muted-foreground">
                          Belum ada kecocokan nama kolom yang bisa diinfer otomatis.
                        </span>
                      )}
                    </div>
                  </div>
                ))
              ) : (
                <p className="text-sm text-muted-foreground">Belum ada pasangan source-topic-sink yang bisa dihitung mapping-nya.</p>
              )}
            </div>
          </div>
        </div>
      </div>
      </TabsContent>

      <TabsContent value="mirror" className="mt-0">
        <KafkaMirrorLineage />
      </TabsContent>
    </Tabs>
  );
}
