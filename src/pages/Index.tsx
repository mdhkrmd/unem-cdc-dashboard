import { Header } from "@/components/cdc/Header";
import { ConnectorList } from "@/components/cdc/ConnectorList";
import { DatabaseConnection } from "@/components/cdc/DatabaseConnection";
import { ConfigurationForm } from "@/components/cdc/ConfigurationForm";
import { DataTableSection } from "@/components/cdc/DataTableSection";
import { QueryExecutor } from "@/components/cdc/QueryExecutor";
import { Separator } from "@/components/ui/separator";

const Index = () => {
  return (
    <div className="min-h-screen bg-background">
      <Header />

      <main className="container mx-auto max-w-7xl space-y-10 px-6 py-8">
        {/* Section 1: Connector List */}
        <ConnectorList />

        <Separator />

        {/* Section 2: Database Connection — Source & Sink */}
        <section>
          <div className="mb-4">
            <h2 className="text-xl font-semibold text-foreground">Connect Database</h2>
            <p className="text-sm text-muted-foreground">
              Hubungkan source dan sink database untuk CDC pipeline
            </p>
          </div>
          <div className="grid gap-6 md:grid-cols-2">
            <DatabaseConnection side="source" />
            <DatabaseConnection side="sink" />
          </div>
        </section>

        <Separator />

        {/* Section 3: Configuration — Source & Sink */}
        <section>
          <div className="mb-4">
            <h2 className="text-xl font-semibold text-foreground">Configuration</h2>
            <p className="text-sm text-muted-foreground">
              Konfigurasi detail untuk source dan sink connector
            </p>
          </div>
          <div className="grid gap-6 md:grid-cols-2">
            <ConfigurationForm side="source" />
            <ConfigurationForm side="sink" />
          </div>
        </section>

        <Separator />

        {/* Section 4: Show Table Data — Source & Sink */}
        <section>
          <div className="mb-4">
            <h2 className="text-xl font-semibold text-foreground">Table Data</h2>
            <p className="text-sm text-muted-foreground">
              Lihat data tabel dari source dan sink database
            </p>
          </div>
          <div className="grid gap-6 md:grid-cols-2">
            <DataTableSection side="source" />
            <DataTableSection side="sink" />
          </div>
        </section>

        <Separator />

        {/* Section 5: Query Executor — Source & Sink */}
        <section>
          <div className="mb-4">
            <h2 className="text-xl font-semibold text-foreground">Query Executor</h2>
            <p className="text-sm text-muted-foreground">
              Eksekusi SQL query langsung pada source dan sink database
            </p>
          </div>
          <div className="grid gap-6 md:grid-cols-2">
            <QueryExecutor side="source" />
            <QueryExecutor side="sink" />
          </div>
        </section>
      </main>

      {/* Footer */}
      <footer className="border-t border-border py-6 text-center text-xs text-muted-foreground">
        CDC Dashboard — Change Data Capture Management
      </footer>
    </div>
  );
};

export default Index;
