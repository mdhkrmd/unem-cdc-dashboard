import { useState } from "react";
import { Database, Plug, Server } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import { toast } from "sonner";
import { type DatabaseConfig } from "@/lib/mock-data";

interface DatabaseConnectionProps {
  side: "source" | "sink";
  onConnect?: (config: DatabaseConfig) => void;
}

const defaultPorts: Record<string, string> = {
  PostgreSQL: "5432",
  MySQL: "3306",
  "SQL Server": "1433",
};

export function DatabaseConnection({ side, onConnect }: DatabaseConnectionProps) {
  const [config, setConfig] = useState<DatabaseConfig>({
    type: "",
    host: "",
    port: "",
    database: "",
    username: "",
    password: "",
  });
  const [isConnecting, setIsConnecting] = useState(false);

  const handleTypeChange = (value: string) => {
    setConfig((prev) => ({
      ...prev,
      type: value,
      port: defaultPorts[value] || prev.port,
    }));
  };

  const handleChange = (field: keyof DatabaseConfig, value: string) => {
    setConfig((prev) => ({ ...prev, [field]: value }));
  };

  const handleConnect = async () => {
    if (!config.type || !config.host || !config.port || !config.database || !config.username) {
      toast.error("Mohon isi semua field yang wajib diisi");
      return;
    }
    setIsConnecting(true);
    // Simulate connection delay
    await new Promise((r) => setTimeout(r, 1500));
    setIsConnecting(false);
    toast.success(`${side === "source" ? "Source" : "Sink"} database berhasil terkoneksi!`);
    onConnect?.(config);
  };

  const isSource = side === "source";
  const Icon = isSource ? Database : Server;

  return (
    <div className="rounded-lg border border-border bg-card p-5">
      <div className="mb-4 flex items-center gap-2">
        <div className={`flex h-8 w-8 items-center justify-center rounded-md ${isSource ? "bg-primary/10 text-primary" : "bg-accent/10 text-accent"}`}>
          <Icon className="h-4 w-4" />
        </div>
        <div>
          <h3 className="font-semibold text-foreground">
            {isSource ? "Source" : "Sink"} Database
          </h3>
          <p className="text-xs text-muted-foreground">
            {isSource ? "Database sumber data" : "Database tujuan data"}
          </p>
        </div>
      </div>

      <div className="space-y-3">
        <div>
          <Label className="text-xs font-medium text-muted-foreground">Type</Label>
          <Select value={config.type} onValueChange={handleTypeChange}>
            <SelectTrigger className="mt-1 bg-background">
              <SelectValue placeholder="Pilih tipe database" />
            </SelectTrigger>
            <SelectContent className="bg-popover">
              <SelectItem value="PostgreSQL">PostgreSQL</SelectItem>
              <SelectItem value="MySQL">MySQL</SelectItem>
              <SelectItem value="SQL Server">SQL Server</SelectItem>
            </SelectContent>
          </Select>
        </div>

        <div className="grid grid-cols-3 gap-3">
          <div className="col-span-2">
            <Label className="text-xs font-medium text-muted-foreground">Host</Label>
            <Input
              className="mt-1 bg-background font-mono text-sm"
              placeholder="localhost"
              value={config.host}
              onChange={(e) => handleChange("host", e.target.value)}
            />
          </div>
          <div>
            <Label className="text-xs font-medium text-muted-foreground">Port</Label>
            <Input
              className="mt-1 bg-background font-mono text-sm"
              placeholder="5432"
              value={config.port}
              onChange={(e) => handleChange("port", e.target.value)}
            />
          </div>
        </div>

        <div>
          <Label className="text-xs font-medium text-muted-foreground">Database</Label>
          <Input
            className="mt-1 bg-background font-mono text-sm"
            placeholder="nama_database"
            value={config.database}
            onChange={(e) => handleChange("database", e.target.value)}
          />
        </div>

        <div className="grid grid-cols-2 gap-3">
          <div>
            <Label className="text-xs font-medium text-muted-foreground">Username</Label>
            <Input
              className="mt-1 bg-background font-mono text-sm"
              placeholder="user"
              value={config.username}
              onChange={(e) => handleChange("username", e.target.value)}
            />
          </div>
          <div>
            <Label className="text-xs font-medium text-muted-foreground">Password</Label>
            <Input
              className="mt-1 bg-background font-mono text-sm"
              type="password"
              placeholder="••••••••"
              value={config.password}
              onChange={(e) => handleChange("password", e.target.value)}
            />
          </div>
        </div>

        <Button
          className="mt-2 w-full"
          onClick={handleConnect}
          disabled={isConnecting}
        >
          <Plug className="mr-2 h-4 w-4" />
          {isConnecting ? "Connecting..." : "Connect"}
        </Button>
      </div>
    </div>
  );
}
