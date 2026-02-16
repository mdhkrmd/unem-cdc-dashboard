import { Header } from "@/components/cdc/Header";
import { LineageViewer } from "@/components/cdc/LineageViewer";

const DataLineage = () => {
  return (
    <div className="min-h-screen bg-background">
      <Header />

      <main className="container mx-auto max-w-7xl px-6 py-8">
        <LineageViewer />
      </main>

      <footer className="border-t border-border py-6 text-center text-xs text-muted-foreground">
        CDC Dashboard — Change Data Capture Management
      </footer>
    </div>
  );
};

export default DataLineage;
