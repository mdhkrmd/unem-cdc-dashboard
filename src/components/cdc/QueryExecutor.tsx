import { useState } from "react";
import { Terminal, Play, ChevronLeft, ChevronRight } from "lucide-react";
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
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { toast } from "sonner";
import { mockQueryResult, type DatabaseConfig } from "@/lib/mock-data";
import { apiUrl } from "@/lib/api";

interface QueryExecutorProps {
  side: "source" | "sink";
  connectionConfig?: DatabaseConfig;
}

export function QueryExecutor({ side, connectionConfig }: QueryExecutorProps) {
  const isSource = side === "source";
  const [query, setQuery] = useState(
    isSource
      ? "SELECT * FROM customers LIMIT 10;"
      : "SELECT * FROM customers LIMIT 10;"
  );
  const [result, setResult] = useState<typeof mockQueryResult | null>(null);
  const [isExecuting, setIsExecuting] = useState(false);
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(10);

  const totalPages = result?.rows ? Math.ceil(result.rows.length / pageSize) : 0;
  const paginatedRows = result?.rows ? result.rows.slice((page - 1) * pageSize, page * pageSize) : [];

  const handleExecute = async () => {

    if (!query.trim()) {
      toast.error("Query tidak boleh kosong");
      return;
    }

    if (!connectionConfig) {
      toast.error("Silakan hubungkan database terlebih dahulu");
      return;
    }

    setIsExecuting(true);
    try {
      const response = await fetch(apiUrl("/execute-query"), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          connection_details: {
            type: connectionConfig.type,
            host: connectionConfig.host,
            port: connectionConfig.port,
            database: connectionConfig.database,
            username: connectionConfig.username,
            password: connectionConfig.password,
            schema_name: connectionConfig.schema,
            table_name: connectionConfig.table
          },
          query: query
        }),
      });

      if (!response.ok) {
        const errorData = await response.json();
        throw new Error(errorData.detail || "Execution failed");
      }

      const data = await response.json();
      setResult(data);
      setPage(1); // Reset to first page
      toast.success(`Query berhasil dieksekusi pada ${isSource ? "source" : "sink"} database`);

    } catch (error: any) {
      toast.error(`Eksekusi Query Gagal: ${error.message}`);
    } finally {
      setIsExecuting(false);
    }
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
          {/* Check if it's a non-SELECT query result (has message, no columns/rows) */}
          {(result as any).message ? (
            <div className="rounded-md bg-green-500/10 border border-green-500/20 p-4">
              <div className="flex items-center gap-2 text-green-600 dark:text-green-400">
                <Terminal className="h-4 w-4" />
                <span className="text-sm font-medium">Query executed successfully</span>
              </div>
              <p className="mt-1 text-xs text-green-600/80 dark:text-green-400/80 font-mono">
                {(result as any).message}
              </p>
            </div>
          ) : (
            <>
              <div className="mb-3 flex items-center justify-between">
                <p className="text-xs font-medium text-muted-foreground">
                  Result: {result.rows.length} rows
                </p>

                <div className="flex items-center gap-2">
                  <p className="text-xs text-muted-foreground">Rows per page:</p>
                  <Select
                    value={String(pageSize)}
                    onValueChange={(v) => {
                      setPageSize(Number(v));
                      setPage(1);
                    }}
                  >
                    <SelectTrigger className="h-8 w-[70px] bg-background text-xs">
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="5">5</SelectItem>
                      <SelectItem value="10">10</SelectItem>
                      <SelectItem value="25">25</SelectItem>
                      <SelectItem value="50">50</SelectItem>
                    </SelectContent>
                  </Select>
                </div>
              </div>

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
                      {paginatedRows.length === 0 ? (
                        <TableRow>
                          <TableCell colSpan={result.columns.length} className="text-center text-muted-foreground py-8">
                            No data to display
                          </TableCell>
                        </TableRow>
                      ) : (
                        paginatedRows.map((row, i) => (
                          <TableRow key={i} className="hover:bg-muted/30">
                            {row.map((cell, j) => (
                              <TableCell key={j} className="font-mono text-xs whitespace-nowrap">
                                {String(cell)}
                              </TableCell>
                            ))}
                          </TableRow>
                        ))
                      )}
                    </TableBody>
                  </Table>
                </div>
              </div>

              {totalPages > 1 && (
                <div className="mt-3 flex items-center justify-between text-xs text-muted-foreground">
                  <span>
                    Showing {(page - 1) * pageSize + 1}–{Math.min(page * pageSize, result.rows.length)} of{" "}
                    {result.rows.length}
                  </span>
                  <div className="flex items-center gap-1">
                    <Button
                      variant="outline"
                      size="icon"
                      className="h-7 w-7"
                      onClick={() => setPage((p) => Math.max(1, p - 1))}
                      disabled={page <= 1}
                    >
                      <ChevronLeft className="h-3.5 w-3.5" />
                    </Button>
                    <span className="px-2 font-medium">
                      {page} / {totalPages}
                    </span>
                    <Button
                      variant="outline"
                      size="icon"
                      className="h-7 w-7"
                      onClick={() => setPage((p) => Math.min(totalPages, p + 1))}
                      disabled={page >= totalPages}
                    >
                      <ChevronRight className="h-3.5 w-3.5" />
                    </Button>
                  </div>
                </div>
              )}
            </>
          )}
        </div>
      )}
    </div>
  );
}
