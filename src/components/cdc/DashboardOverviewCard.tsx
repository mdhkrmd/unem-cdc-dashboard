import { useEffect, useMemo, useState } from "react";
import {
  Activity,
  AlertTriangle,
  CirclePause,
  DatabaseZap,
  LoaderCircle,
  RadioTower,
  ServerCog,
  Target,
} from "lucide-react";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { cn } from "@/lib/utils";
import { apiUrl } from "@/lib/api";
import { type Connector } from "@/lib/mock-data";

interface SinkTargetRuntime {
  id: string;
  name: string;
  deploymentMode: "managed_connect" | "broker_only";
  connectUrl?: string | null;
  bootstrapServers?: string | null;
  endpointStatus: "reachable" | "unreachable" | "unconfigured";
  connectorStatus: Connector["status"];
  connectorCount: number;
  mirrorConnectors: Array<{ name: string; status: Connector["status"]; topics?: string }>;
  statusMessage?: string;
}

interface SummaryMetric {
  label: string;
  value: number;
  helper: string;
  icon: typeof DatabaseZap;
  tone: string;
}

const splitTopicValues = (value?: string | null) =>
  `${value || ""}`
    .split(",")
    .map((item) => item.trim())
    .filter((item) => item && item !== "-");

export function DashboardOverviewCard() {
  const [connectors, setConnectors] = useState<Connector[]>([]);
  const [sinkTargets, setSinkTargets] = useState<SinkTargetRuntime[]>([]);
  const [isLoading, setIsLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let isMounted = true;

    const fetchSummary = async () => {
      try {
        const [connectorsResponse, sinkTargetsResponse] = await Promise.all([
          fetch(apiUrl("/connectors")),
          fetch(apiUrl("/sink-targets")),
        ]);

        if (!connectorsResponse.ok || !sinkTargetsResponse.ok) {
          throw new Error("Gagal mengambil ringkasan dashboard.");
        }

        const [connectorsData, sinkTargetsData] = await Promise.all([
          connectorsResponse.json() as Promise<Connector[]>,
          sinkTargetsResponse.json() as Promise<SinkTargetRuntime[]>,
        ]);

        if (!isMounted) return;

        setConnectors(
          connectorsData.filter(
            (item) =>
              item.dbType.toLowerCase() !== "kafka" &&
              !(item.connectorClass || "").toLowerCase().includes("mirror"),
          ),
        );
        setSinkTargets(sinkTargetsData);
        setError(null);
      } catch (fetchError) {
        if (!isMounted) return;
        console.error(fetchError);
        setError("Ringkasan belum bisa dimuat dari backend.");
      } finally {
        if (isMounted) {
          setIsLoading(false);
        }
      }
    };

    fetchSummary();
    const interval = window.setInterval(fetchSummary, 5000);

    return () => {
      isMounted = false;
      window.clearInterval(interval);
    };
  }, []);

  const summary = useMemo(() => {
    let sourceCount = 0;
    let sinkCount = 0;
    let runningCount = 0;
    let pausedCount = 0;
    let failedCount = 0;
    const topicSet = new Set<string>();

    const trackStatus = (status: Connector["status"]) => {
      if (status === "running") runningCount += 1;
      if (status === "paused") pausedCount += 1;
      if (status === "failed") failedCount += 1;
    };

    for (const connector of connectors) {
      if (connector.type === "source") sourceCount += 1;
      if (connector.type === "sink") sinkCount += 1;
      trackStatus(connector.status);

      for (const topic of splitTopicValues(connector.topic)) {
        topicSet.add(topic);
      }
    }

    for (const sinkTarget of sinkTargets) {
      if (sinkTarget.mirrorConnectors.length > 0) {
        for (const mirrorConnector of sinkTarget.mirrorConnectors) {
          sourceCount += 1;
          trackStatus(mirrorConnector.status);

          for (const topic of splitTopicValues(mirrorConnector.topics)) {
            topicSet.add(topic);
          }
        }
        continue;
      }

      sinkCount += 1;
      trackStatus(sinkTarget.connectorStatus);
    }

    return {
      uniqueTopics: topicSet.size,
      sourceCount,
      sinkCount,
      runningCount,
      pausedCount,
      failedCount,
    };
  }, [connectors, sinkTargets]);

  const metrics: SummaryMetric[] = [
    {
      label: "Topik Kafka Unik",
      value: summary.uniqueTopics,
      helper: "Topik yang terdeteksi dari source dan mirror connector.",
      icon: RadioTower,
      tone: "from-sky-500/20 via-sky-500/10 to-transparent text-sky-600 dark:text-sky-300",
    },
    {
      label: "Source",
      value: summary.sourceCount,
      helper: "Connector source aktif yang tampil di dashboard.",
      icon: DatabaseZap,
      tone: "from-indigo-500/20 via-indigo-500/10 to-transparent text-indigo-600 dark:text-indigo-300",
    },
    {
      label: "Sink",
      value: summary.sinkCount,
      helper: "Connector sink database dan sink target Kafka.",
      icon: Target,
      tone: "from-amber-500/20 via-amber-500/10 to-transparent text-amber-600 dark:text-amber-300",
    },
    {
      label: "Running",
      value: summary.runningCount,
      helper: "Pipeline berjalan normal tanpa task gagal.",
      icon: Activity,
      tone: "from-emerald-500/20 via-emerald-500/10 to-transparent text-emerald-600 dark:text-emerald-300",
    },
    {
      label: "Paused",
      value: summary.pausedCount,
      helper: "Connector atau task dalam status jeda.",
      icon: CirclePause,
      tone: "from-yellow-500/20 via-yellow-500/10 to-transparent text-yellow-600 dark:text-yellow-300",
    },
    {
      label: "Failed",
      value: summary.failedCount,
      helper: "Perlu perhatian karena konektor gagal berjalan.",
      icon: AlertTriangle,
      tone: "from-rose-500/20 via-rose-500/10 to-transparent text-rose-600 dark:text-rose-300",
    },
  ];

  return (
    <section>
      <Card className="overflow-hidden border-border/70 bg-card/95 shadow-[0_20px_60px_-40px_rgba(15,23,42,0.65)]">
        <CardHeader className="relative border-b border-border/60 bg-gradient-to-br from-primary/[0.14] via-background to-background">
          <div className="absolute inset-y-0 right-0 hidden w-1/3 bg-[radial-gradient(circle_at_top_right,rgba(239,68,68,0.18),transparent_58%)] lg:block" />
          <div className="relative flex flex-col gap-3 lg:flex-row lg:items-end lg:justify-between">
            <div>
              <CardDescription className="flex items-center gap-2 text-[11px] font-semibold uppercase tracking-[0.28em] text-primary">
                <ServerCog className="h-3.5 w-3.5" />
                CDC Overview
              </CardDescription>
              <CardTitle className="mt-2 text-2xl">Ringkasan Connector Kafka & CDC</CardTitle>
              <p className="mt-2 max-w-2xl text-sm text-muted-foreground">
                Memantau sebaran topik, komposisi source dan sink, serta status utama pipeline pada dashboard.
              </p>
            </div>
            <div className="rounded-full border border-border/70 bg-background/80 px-3 py-1 text-xs text-muted-foreground backdrop-blur">
              Refresh otomatis setiap 5 detik
            </div>
          </div>
        </CardHeader>
        <CardContent className="p-5 md:p-6">
          {isLoading ? (
            <div className="flex min-h-28 items-center justify-center gap-3 rounded-2xl border border-dashed border-border/70 bg-muted/30 text-sm text-muted-foreground">
              <LoaderCircle className="h-4 w-4 animate-spin" />
              Memuat ringkasan connector...
            </div>
          ) : error ? (
            <div className="rounded-2xl border border-rose-500/30 bg-rose-500/10 px-4 py-3 text-sm text-rose-700 dark:text-rose-300">
              {error}
            </div>
          ) : (
            <div className="grid gap-4 md:grid-cols-2 xl:grid-cols-3">
              {metrics.map((metric) => {
                const Icon = metric.icon;

                return (
                  <div
                    key={metric.label}
                    className="group relative overflow-hidden rounded-2xl border border-border/60 bg-background/80 p-4 transition-all duration-300 hover:-translate-y-0.5 hover:border-primary/30 hover:shadow-lg hover:shadow-primary/5"
                  >
                    <div className={cn("absolute inset-0 bg-gradient-to-br opacity-90", metric.tone)} />
                    <div className="absolute -right-6 -top-6 h-20 w-20 rounded-full bg-white/20 blur-2xl dark:bg-white/10" />
                    <div className="relative flex items-start justify-between gap-4">
                      <div>
                        <p className="text-xs font-medium uppercase tracking-[0.18em] text-muted-foreground">
                          {metric.label}
                        </p>
                        <p className="mt-3 text-3xl font-semibold tracking-tight text-foreground">
                          {metric.value}
                        </p>
                      </div>
                      <div className="rounded-2xl border border-white/40 bg-background/80 p-3 shadow-sm dark:border-white/10 dark:bg-background/60">
                        <Icon className="h-5 w-5" />
                      </div>
                    </div>
                    <p className="relative mt-4 text-sm leading-6 text-muted-foreground">
                      {metric.helper}
                    </p>
                  </div>
                );
              })}
            </div>
          )}
        </CardContent>
      </Card>
    </section>
  );
}
