import { Header } from "@/components/cdc/Header";
import { LineageGraphNew } from "@/components/cdc/LineageGraphNew";

const DataLineageNew = () => {
  return (
    <div className="min-h-screen bg-background">
      <Header />

      <main className="container mx-auto max-w-[1440px] px-6 py-8">
        <LineageGraphNew />
      </main>

      <footer className="border-t border-border py-6 text-center text-xs text-muted-foreground">
        CDC Dashboard — Experimental lineage view
      </footer>
    </div>
  );
};

export default DataLineageNew;
