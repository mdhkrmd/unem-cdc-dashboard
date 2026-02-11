import { useState, useEffect, useRef } from "react";
import { Plus, Pencil, Trash2, Play, Pause, AlertCircle, Copy } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Badge } from "@/components/ui/badge";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog";
import { toast } from "sonner";
import {
  Dialog,
  DialogContent,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "@/components/ui/dialog";
import {
  Tabs,
  TabsContent,
  TabsList,
  TabsTrigger,
} from "@/components/ui/tabs";
import { ConfigurationForm } from "./ConfigurationForm";
import { DatabaseTypeLabel } from "./DatabaseTypeIcon";
import { type Connector } from "@/lib/mock-data";
import { apiUrl } from "@/lib/api";

export function ConnectorList() {
  const [connectors, setConnectors] = useState<Connector[]>([]);
  const [deleteTarget, setDeleteTarget] = useState<string | null>(null);
  const [editTarget, setEditTarget] = useState<Connector | null>(null);
  const [editConfig, setEditConfig] = useState<Record<string, string> | null>(null);
  const [isEditLoading, setIsEditLoading] = useState(false);
  const [statusTarget, setStatusTarget] = useState<string | null>(null);
  const [statusLog, setStatusLog] = useState<string>("");
  const [isStatusLoading, setIsStatusLoading] = useState(false);
  const [statusError, setStatusError] = useState<string | null>(null);
  const [statusFetchedAt, setStatusFetchedAt] = useState<string | null>(null);
  const [manualCopyMode, setManualCopyMode] = useState(false);
  const [isSecureContext, setIsSecureContext] = useState(true);
  const manualCopyRef = useRef<HTMLTextAreaElement | null>(null);

  const fetchConnectors = async () => {
    try {
      const response = await fetch(apiUrl("/connectors"));
      if (!response.ok) throw new Error("Failed to fetch connectors");
      const data = await response.json();
      setConnectors(data);
    } catch (error) {
      console.error("Error fetching connectors:", error);
      toast.error("Gagal mengambil data connector dari backend");
    }
  };

  useEffect(() => {
    fetchConnectors();
    const interval = setInterval(fetchConnectors, 5000); // Poll every 5 seconds
    return () => clearInterval(interval);
  }, []);

  useEffect(() => {
    setIsSecureContext(window.isSecureContext);
  }, []);

  const statusIcon = (status: string) => {
    switch (status) {
      case "running":
        return <Play className="h-3 w-3" />;
      case "paused":
        return <Pause className="h-3 w-3" />;
      case "failed":
        return <AlertCircle className="h-3 w-3" />;
      default:
        return null;
    }
  };

  const statusVariant = (status: string) => {
    switch (status) {
      case "running":
        return "default" as const;
      case "paused":
        return "secondary" as const;
      case "failed":
        return "destructive" as const;
      default:
        return "outline" as const;
    }
  };

  const handleDelete = async (name: string) => {
    try {
      const response = await fetch(
        apiUrl(`/connectors/${encodeURIComponent(name)}`),
        { method: "DELETE" }
      );

      if (!response.ok) {
        const errorData = await response.json().catch(() => null);
        const errorMessage =
          errorData?.detail?.message ||
          errorData?.detail ||
          "Gagal menghapus connector";
        throw new Error(
          typeof errorMessage === "string"
            ? errorMessage
            : JSON.stringify(errorMessage)
        );
      }

      setDeleteTarget(null);
      toast.success(`Connector "${name}" berhasil dihapus`);
      await fetchConnectors();
    } catch (error) {
      const message = error instanceof Error ? error.message : "Unknown error";
      toast.error(`Gagal menghapus connector: ${message}`);
    }
  };

  const handleOpenEdit = async (connector: Connector) => {
    setEditTarget(connector);
    setEditConfig(null);
    setIsEditLoading(true);

    try {
      const response = await fetch(
        apiUrl(`/connectors/${encodeURIComponent(connector.name)}/config`)
      );

      if (!response.ok) {
        const errorData = await response.json().catch(() => null);
        const errorMessage =
          errorData?.detail?.message ||
          errorData?.detail ||
          "Gagal mengambil konfigurasi connector";
        throw new Error(
          typeof errorMessage === "string"
            ? errorMessage
            : JSON.stringify(errorMessage)
        );
      }

      const data = await response.json();
      setEditConfig(data?.config ?? {});
    } catch (error) {
      const message = error instanceof Error ? error.message : "Unknown error";
      toast.error(`Gagal membuka form edit: ${message}`);
      setEditTarget(null);
    } finally {
      setIsEditLoading(false);
    }
  };

  const handleEditSuccess = async () => {
    setEditTarget(null);
    setEditConfig(null);
    await fetchConnectors();
  };

  const handleOpenStatus = async (connectorName: string) => {
    setStatusTarget(connectorName);
    setStatusLog("");
    setStatusError(null);
    setStatusFetchedAt(null);
    setManualCopyMode(false);
    setIsStatusLoading(true);

    try {
      const response = await fetch(
        apiUrl(`/connectors/${encodeURIComponent(connectorName)}/status`)
      );

      if (!response.ok) {
        const errorData = await response.json().catch(() => null);
        const errorMessage =
          errorData?.detail?.message ||
          errorData?.detail ||
          "Gagal mengambil status connector";
        throw new Error(
          typeof errorMessage === "string"
            ? errorMessage
            : JSON.stringify(errorMessage)
        );
      }

      const data = await response.json();
      setStatusLog(JSON.stringify(data, null, 2));
      setStatusFetchedAt(new Date().toLocaleString());
    } catch (error) {
      const message = error instanceof Error ? error.message : "Unknown error";
      setStatusError(message);
      toast.error(`Gagal mengambil log status: ${message}`);
    } finally {
      setIsStatusLoading(false);
    }
  };

  const highlightStatusLine = (line: string, lineIndex: number) => {
    const parts = line.split(/\b(RUNNING|FAILED|PAUSED)\b/g);

    return (
      <div key={`line-${lineIndex}`}>
        {parts.map((part, partIndex) => {
          if (part === "RUNNING") {
            return (
              <span key={`part-${lineIndex}-${partIndex}`} className="font-semibold text-emerald-600">
                {part}
              </span>
            );
          }

          if (part === "FAILED") {
            return (
              <span key={`part-${lineIndex}-${partIndex}`} className="font-semibold text-red-600">
                {part}
              </span>
            );
          }

          if (part === "PAUSED") {
            return (
              <span key={`part-${lineIndex}-${partIndex}`} className="font-semibold text-amber-600">
                {part}
              </span>
            );
          }

          return <span key={`part-${lineIndex}-${partIndex}`}>{part}</span>;
        })}
      </div>
    );
  };

  const handleCopyStatusLog = async () => {
    if (!statusLog) return;

    try {
      if (navigator.clipboard && isSecureContext) {
        await navigator.clipboard.writeText(statusLog);
        toast.success("JSON status berhasil disalin");
      } else {
        setManualCopyMode(true);
        toast.info("Clipboard dibatasi (non-HTTPS). Tekan Ctrl+C pada teks yang terseleksi.");
      }
    } catch {
      toast.error("Gagal menyalin JSON status");
    }
  };

  useEffect(() => {
    if (manualCopyMode && manualCopyRef.current) {
      manualCopyRef.current.focus();
      manualCopyRef.current.select();
    }
  }, [manualCopyMode, statusLog]);

  return (
    <section>
      <div className="mb-4 flex items-center justify-between">
        <div>
          <h2 className="text-xl font-semibold text-foreground">List All Connectors</h2>
          <p className="text-sm text-muted-foreground">
            Daftar connector CDC yang terdaftar
          </p>
        </div>
        <Dialog>
          <DialogTrigger asChild>
            <Button size="sm">
              <Plus className="mr-2 h-4 w-4" />
              Add Connector
            </Button>
          </DialogTrigger>
          <DialogContent className="max-w-2xl">
            <DialogHeader>
              <DialogTitle>Add New Connector</DialogTitle>
            </DialogHeader>
            <Tabs defaultValue="source" className="w-full">
              <TabsList className="grid w-full grid-cols-2">
                <TabsTrigger value="source">Source Configuration</TabsTrigger>
                <TabsTrigger value="sink">Sink Configuration</TabsTrigger>
              </TabsList>
              <TabsContent value="source">
                <ConfigurationForm side="source" onSuccess={fetchConnectors} />
              </TabsContent>
              <TabsContent value="sink">
                <ConfigurationForm side="sink" onSuccess={fetchConnectors} />
              </TabsContent>
            </Tabs>
          </DialogContent>
        </Dialog>

        <Dialog open={!!editTarget} onOpenChange={(open) => !open && setEditTarget(null)}>
          <DialogContent className="max-w-2xl">
            <DialogHeader>
              <DialogTitle>Edit Connector</DialogTitle>
            </DialogHeader>

            {isEditLoading || !editConfig || !editTarget ? (
              <div className="py-8 text-sm text-muted-foreground">Memuat konfigurasi connector...</div>
            ) : (
              <ConfigurationForm
                mode="edit"
                side={editTarget.type === "sink" ? "sink" : "source"}
                connectorName={editTarget.name}
                initialValues={{ name: editTarget.name, ...editConfig }}
                onSuccess={handleEditSuccess}
              />
            )}
          </DialogContent>
        </Dialog>

        <Dialog
          open={!!statusTarget}
          onOpenChange={(open) => {
            if (!open) {
              setStatusTarget(null);
              setStatusLog("");
              setStatusError(null);
              setStatusFetchedAt(null);
              setManualCopyMode(false);
            }
          }}
        >
          <DialogContent className="max-w-3xl">
            <DialogHeader className="space-y-2">
              <DialogTitle>
                Connector Status Log
                {statusTarget ? `: ${statusTarget}` : ""}
              </DialogTitle>

              <div className="flex flex-wrap items-center justify-between gap-2">
                <span className="text-xs text-muted-foreground">
                  {statusFetchedAt ? `Last fetched: ${statusFetchedAt}` : "Last fetched: -"}
                </span>
                <Button
                  type="button"
                  size="sm"
                  variant="outline"
                  className="h-8"
                  onClick={handleCopyStatusLog}
                  disabled={!statusLog || isStatusLoading || !!statusError}
                >
                  <Copy className="mr-2 h-3.5 w-3.5" />
                  Copy JSON
                </Button>
              </div>
            </DialogHeader>

            {isStatusLoading ? (
              <div className="py-8 text-sm text-muted-foreground">Memuat log status connector...</div>
            ) : statusError ? (
              <div className="rounded-md border border-destructive/40 bg-destructive/10 p-3 text-sm text-destructive">
                {statusError}
              </div>
            ) : (
              <pre className="max-h-[60vh] overflow-auto rounded-md border bg-muted/30 p-3 text-xs leading-5">
                {statusLog.split("\n").map((line, lineIndex) => highlightStatusLine(line, lineIndex))}
              </pre>
            )}

            {!isStatusLoading && !statusError && manualCopyMode ? (
              <div className="space-y-2">
                <p className="text-xs text-muted-foreground">
                  Mode manual aktif (non-HTTPS). Teks sudah terseleksi, tekan Ctrl+C lalu paste.
                </p>
                <textarea
                  ref={manualCopyRef}
                  readOnly
                  value={statusLog}
                  className="h-28 w-full rounded-md border bg-background p-2 font-mono text-xs"
                />
              </div>
            ) : null}
          </DialogContent>
        </Dialog>
      </div>

      <div className="rounded-lg border border-border bg-card overflow-hidden">
        <Table>
          <TableHeader>
            <TableRow className="bg-muted/50">
              <TableHead className="font-medium">Nama Connector</TableHead>
              <TableHead className="font-medium">Tipe</TableHead>
              <TableHead className="font-medium">Database</TableHead>
              <TableHead className="font-medium">Status</TableHead>
              <TableHead className="text-right font-medium">Actions</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {connectors.map((connector) => (
              <TableRow key={connector.name} className="hover:bg-muted/30">
                <TableCell className="font-mono text-sm">{connector.name}</TableCell>
                <TableCell>
                  <Badge variant="outline" className="capitalize">
                    {connector.type}
                  </Badge>
                </TableCell>
                <TableCell className="text-sm text-muted-foreground">
                  <DatabaseTypeLabel type={connector.dbType} />
                </TableCell>
                <TableCell>
                  <Badge
                    variant={statusVariant(connector.status)}
                    className="gap-1 capitalize"
                    role="button"
                    tabIndex={0}
                    onClick={() => handleOpenStatus(connector.name)}
                    onKeyDown={(event) => {
                      if (event.key === "Enter" || event.key === " ") {
                        event.preventDefault();
                        handleOpenStatus(connector.name);
                      }
                    }}
                  >
                    {statusIcon(connector.status)}
                    {connector.status}
                  </Badge>
                </TableCell>
                <TableCell className="text-right">
                  <div className="flex justify-end gap-1">
                    <Button
                      variant="ghost"
                      size="icon"
                      className="h-8 w-8"
                      onClick={() => handleOpenEdit(connector)}
                    >
                      <Pencil className="h-3.5 w-3.5" />
                    </Button>
                    <Button
                      variant="ghost"
                      size="icon"
                      className="h-8 w-8 text-destructive hover:text-destructive"
                      onClick={() => setDeleteTarget(connector.name)}
                    >
                      <Trash2 className="h-3.5 w-3.5" />
                    </Button>
                  </div>
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </div>

      <AlertDialog open={!!deleteTarget} onOpenChange={() => setDeleteTarget(null)}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>Hapus Connector?</AlertDialogTitle>
            <AlertDialogDescription>
              Connector <span className="font-mono font-semibold">{deleteTarget}</span> akan
              dihapus secara permanen. Aksi ini tidak dapat dibatalkan.
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>Batal</AlertDialogCancel>
            <AlertDialogAction
              className="bg-destructive text-destructive-foreground hover:bg-destructive/90"
              onClick={() => deleteTarget && handleDelete(deleteTarget)}
            >
              Hapus
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </section>
  );
}
