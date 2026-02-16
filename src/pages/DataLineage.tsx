import { Header } from "@/components/cdc/Header";
import { LineageViewer } from "@/components/cdc/LineageViewer";

const DataLineage = () => {
  return (
    <div className="min-h-screen bg-background">
      <Header />

      <main className="container mx-auto max-w-7xl px-6 py-8">
        <section className="mb-6">
          <h2 className="text-2xl font-semibold tracking-tight text-foreground">Data Lineage</h2>
          <p className="mt-1 text-sm text-muted-foreground">
            Pantau alur data CDC dari source ke sink melalui visualisasi OpenLineage di Marquez.
          </p>
        </section>
        <LineageViewer />
      </main>

      <footer className="border-t border-border py-6 text-center text-xs text-muted-foreground">
        CDC Dashboard — Change Data Capture Management
      </footer>
    </div>
  );
};

export default DataLineage;
