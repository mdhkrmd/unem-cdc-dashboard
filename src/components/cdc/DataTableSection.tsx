import { useState, useMemo } from "react";
import {
  TableIcon,
  Search,
  ChevronUp,
  ChevronDown,
  ChevronsUpDown,
  ChevronLeft,
  ChevronRight,
  RefreshCw,
} from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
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
import { type TableRow as TRow, mockSourceTableData, mockSinkTableData, type DatabaseConfig } from "@/lib/mock-data";
import { apiUrl } from "@/lib/api";

interface DataTableSectionProps {
  side: "source" | "sink";
}

type SortDir = "asc" | "desc" | null;

export function DataTableSection({ side, connectionConfig }: DataTableSectionProps & { connectionConfig?: DatabaseConfig }) {
  const isSource = side === "source";
  const rawData = isSource ? mockSourceTableData : mockSinkTableData;

  const [tableData, setTableData] = useState<any[]>([]);
  const [showTable, setShowTable] = useState(false);
  const [search, setSearch] = useState("");
  const [sortCol, setSortCol] = useState<string | null>(null);
  const [sortDir, setSortDir] = useState<SortDir>(null);
  const [page, setPage] = useState(1);
  const [pageSize, setPageSize] = useState(10);
  const [isLoading, setIsLoading] = useState(false);

  // Use backend data if available, fall back to mock data
  const dataToDisplay = tableData.length > 0 ? tableData : (showTable ? [] : rawData);
  // Note: Simplified for logic. If connected, we show empty initially until fetch.

  const columns = dataToDisplay.length > 0 ? Object.keys(dataToDisplay[0]) : [];

  const filtered = useMemo(() => {
    if (!search) return dataToDisplay;
    const q = search.toLowerCase();
    return dataToDisplay.filter((row) =>
      Object.values(row).some((v) => String(v).toLowerCase().includes(q))
    );
  }, [dataToDisplay, search]);

  const sorted = useMemo(() => {
    if (!sortCol || !sortDir) return filtered;
    return [...filtered].sort((a, b) => {
      const aVal = a[sortCol];
      const bVal = b[sortCol];
      if (aVal == null) return 1;
      if (bVal == null) return -1;
      const cmp = String(aVal).localeCompare(String(bVal), undefined, { numeric: true });
      return sortDir === "asc" ? cmp : -cmp;
    });
  }, [filtered, sortCol, sortDir]);

  const totalPages = Math.ceil(sorted.length / pageSize);
  const paginated = sorted.slice((page - 1) * pageSize, page * pageSize);

  const handleSort = (col: string) => {
    if (sortCol === col) {
      if (sortDir === "asc") setSortDir("desc");
      else if (sortDir === "desc") {
        setSortCol(null);
        setSortDir(null);
      }
    } else {
      setSortCol(col);
      setSortDir("asc");
    }
    setPage(1);
  };

  const handleShowTable = async () => {
    if (!connectionConfig) {
      toast.error("Silakan hubungkan database terlebih dahulu");
      return;
    }

    setIsLoading(true);
    try {
      const response = await fetch(apiUrl("/table-data"), {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          type: connectionConfig.type,
          host: connectionConfig.host,
          port: connectionConfig.port,
          database: connectionConfig.database,
          username: connectionConfig.username,
          password: connectionConfig.password,
          schema_name: connectionConfig.schema,
          table_name: connectionConfig.table
        }),
      });

      if (!response.ok) {
        const errorData = await response.json();
        throw new Error(errorData.detail || "Failed to fetch data");
      }

      const data = await response.json();
      setTableData(data);
      setShowTable(true);
      toast.success(`${isSource ? "Source" : "Sink"} table data loaded!`);
    } catch (error: any) {
      toast.error(`Gagal memuat data: ${error.message}`);
    } finally {
      setIsLoading(false);
    }
  };

  const SortIcon = ({ col }: { col: string }) => {
    if (sortCol !== col) return <ChevronsUpDown className="ml-1 h-3 w-3 opacity-40" />;
    if (sortDir === "asc") return <ChevronUp className="ml-1 h-3 w-3" />;
    return <ChevronDown className="ml-1 h-3 w-3" />;
  };

  return (
    <div className="rounded-lg border border-border bg-card p-5">
      <div className="mb-4 flex items-center justify-between">
        <div className="flex items-center gap-2">
          <div className={`flex h-8 w-8 items-center justify-center rounded-md ${isSource ? "bg-primary/10 text-primary" : "bg-accent/10 text-accent"}`}>
            <TableIcon className="h-4 w-4" />
          </div>
          <div>
            <h3 className="font-semibold text-foreground">
              {isSource ? "Source" : "Sink"} Table Data
            </h3>
            <p className="text-xs text-muted-foreground">
              {showTable ? `${sorted.length} rows` : "Klik untuk menampilkan data"}
            </p>
          </div>
        </div>
        <Button
          variant={showTable ? "outline" : "default"}
          size="sm"
          onClick={handleShowTable}
          disabled={isLoading}
        >
          <RefreshCw className={`mr-2 h-3.5 w-3.5 ${isLoading ? "animate-spin" : ""}`} />
          {showTable ? "Refresh" : "Show Table"}
        </Button>
      </div>

      {showTable && (
        <>
          <div className="mb-3 flex items-center gap-3">
            <div className="relative flex-1">
              <Search className="absolute left-2.5 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
              <Input
                className="bg-background pl-8 text-sm"
                placeholder="Cari data..."
                value={search}
                onChange={(e) => {
                  setSearch(e.target.value);
                  setPage(1);
                }}
              />
            </div>
            <Select
              value={String(pageSize)}
              onValueChange={(v) => {
                setPageSize(Number(v));
                setPage(1);
              }}
            >
              <SelectTrigger className="w-20 bg-background">
                <SelectValue />
              </SelectTrigger>
              <SelectContent className="bg-popover">
                <SelectItem value="5">5</SelectItem>
                <SelectItem value="10">10</SelectItem>
                <SelectItem value="25">25</SelectItem>
                <SelectItem value="50">50</SelectItem>
              </SelectContent>
            </Select>
          </div>

          <div className="overflow-hidden rounded-md border border-border">
            <div className="overflow-x-auto">
              <Table>
                <TableHeader>
                  <TableRow className="bg-muted/50">
                    {columns.map((col) => (
                      <TableHead
                        key={col}
                        className="cursor-pointer select-none whitespace-nowrap font-mono text-xs font-medium"
                        onClick={() => handleSort(col)}
                      >
                        <span className="flex items-center">
                          {col}
                          <SortIcon col={col} />
                        </span>
                      </TableHead>
                    ))}
                  </TableRow>
                </TableHeader>
                <TableBody>
                  {paginated.length === 0 ? (
                    <TableRow>
                      <TableCell colSpan={columns.length} className="text-center text-muted-foreground py-8">
                        Tidak ada data ditemukan
                      </TableCell>
                    </TableRow>
                  ) : (
                    paginated.map((row, i) => (
                      <TableRow key={i} className="hover:bg-muted/30">
                        {columns.map((col) => (
                          <TableCell key={col} className="font-mono text-xs whitespace-nowrap">
                            {typeof row[col] === "boolean"
                              ? row[col]
                                ? "true"
                                : "false"
                              : String(row[col] ?? "")}
                          </TableCell>
                        ))}
                      </TableRow>
                    ))
                  )}
                </TableBody>
              </Table>
            </div>
          </div>

          <div className="mt-3 flex items-center justify-between text-xs text-muted-foreground">
            <span>
              Showing {(page - 1) * pageSize + 1}–{Math.min(page * pageSize, sorted.length)} of{" "}
              {sorted.length}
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
        </>
      )}
    </div>
  );
}
