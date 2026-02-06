import { useState } from "react";
import { Terminal, Play } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Textarea } from "@/components/ui/textarea";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { toast } from "sonner";
import { mockQueryResult } from "@/lib/mock-data";

interface QueryExecutorProps {
  side: "source" | "sink";
}

export function QueryExecutor({ side }: QueryExecutorProps) {
  const isSource = side === "source";
  const [query, setQuery] = useState(
    isSource
      ? "SELECT * FROM customers LIMIT 10;"
      : "SELECT * FROM customers LIMIT 10;"
  );
  const [result, setResult] = useState<typeof mockQueryResult | null>(null);
  const [isExecuting, setIsExecuting] = useState(false);

  const handleExecute = async () => {
    if (!query.trim()) {
      toast.error("Query tidak boleh kosong");
      return;
    }
    setIsExecuting(true);
    await new Promise((r) => setTimeout(r, 1000));
    setResult(mockQueryResult);
    setIsExecuting(false);
    toast.success(`Query berhasil dieksekusi pada ${isSource ? "source" : "sink"} database`);
  };

  return (
    <div className="rounded-lg border border-border bg-card p-5">
      <div className="mb-4 flex items-center gap-2">
        <div className={`flex h-8 w-8 items-center justify-center rounded-md ${isSource ? "bg-primary/10 text-primary" : "bg-accent/10 text-accent"}`}>
          <Terminal className="h-4 w-4" />
        </div>
        <div>
          <h3 className="font-semibold text-foreground">
            {isSource ? "Source" : "Sink"} Query Executor
          </h3>
          <p className="text-xs text-muted-foreground">
            Eksekusi SQL query pada {isSource ? "source" : "sink"} database
          </p>
        </div>
      </div>

      <Textarea
        className="min-h-[120px] bg-background font-mono text-sm resize-y"
        placeholder="Tulis SQL query di sini..."
        value={query}
        onChange={(e) => setQuery(e.target.value)}
      />

      <Button
        className="mt-3 w-full"
        onClick={handleExecute}
        disabled={isExecuting}
      >
        <Play className="mr-2 h-4 w-4" />
        {isExecuting ? "Executing..." : "Execute Query"}
      </Button>

      {result && (
        <div className="mt-4">
          <p className="mb-2 text-xs font-medium text-muted-foreground">
            Result: {result.rows.length} rows
          </p>
          <div className="overflow-hidden rounded-md border border-border">
            <div className="overflow-x-auto">
              <Table>
                <TableHeader>
                  <TableRow className="bg-muted/50">
                    {result.columns.map((col) => (
                      <TableHead key={col} className="font-mono text-xs font-medium whitespace-nowrap">
                        {col}
                      </TableHead>
                    ))}
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {result.rows.map((row, i) => (
                    <TableRow key={i} className="hover:bg-muted/30">
                      {row.map((cell, j) => (
                        <TableCell key={j} className="font-mono text-xs whitespace-nowrap">
                          {String(cell)}
                        </TableCell>
                      ))}
                    </TableRow>
                  ))}
                </TableBody>
              </Table>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
