import { ExternalLink, Workflow } from "lucide-react";
import { Button } from "@/components/ui/button";

const DEFAULT_MARQUEZ_URL = import.meta.env.VITE_MARQUEZ_UI_URL || "http://localhost:3000";

const normalizeBaseUrl = (value?: string): string => {
  const raw = (value || "").trim();
  if (!raw) {
    return DEFAULT_MARQUEZ_URL;
  }
  return raw.replace(/\/$/, "");
};

export function LineageViewer() {
  const baseUrl = normalizeBaseUrl(import.meta.env.VITE_MARQUEZ_UI_URL);

  return (
    <section>
      <div className="mb-4 flex items-start justify-between gap-4">
        <div>
          <h2 className="text-xl font-semibold text-foreground">Data Lineage</h2>
          <p className="text-sm text-muted-foreground">
            Visualisasi lineage OpenLineage dari Marquez untuk memantau alur source ke sink.
          </p>
        </div>
        <Button asChild variant="outline" className="shrink-0">
          <a href={baseUrl} target="_blank" rel="noreferrer">
            Buka Marquez
            <ExternalLink className="ml-2 h-4 w-4" />
          </a>
        </Button>
      </div>

      <div className="overflow-hidden rounded-lg border border-border bg-card">
        <div className="flex items-center gap-2 border-b border-border px-4 py-2 text-xs text-muted-foreground">
          <Workflow className="h-4 w-4" />
          <span>Embedded view: {baseUrl}</span>
        </div>
        <iframe
          title="Marquez Lineage"
          src={baseUrl}
          className="h-[calc(100vh-170px)] min-h-[1100px] w-full bg-background"
          loading="lazy"
          referrerPolicy="strict-origin-when-cross-origin"
        />
      </div>
    </section>
  );
}
