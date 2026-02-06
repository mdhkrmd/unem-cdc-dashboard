import { useState } from "react";
import { Settings, Send } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { ScrollArea } from "@/components/ui/scroll-area";
import { toast } from "sonner";
import { defaultSourceConfig, defaultSinkConfig } from "@/lib/mock-data";

interface ConfigurationFormProps {
  side: "source" | "sink";
}

export function ConfigurationForm({ side }: ConfigurationFormProps) {
  const isSource = side === "source";
  const defaults = isSource ? defaultSourceConfig : defaultSinkConfig;
  const [config, setConfig] = useState<Record<string, string>>(defaults);

  const handleChange = (key: string, value: string) => {
    setConfig((prev) => ({ ...prev, [key]: value }));
  };

  const handleSubmit = () => {
    toast.success(
      `Konfigurasi ${isSource ? "Source" : "Sink"} berhasil disimpan!`
    );
    console.log(`${side} config:`, config);
  };

  return (
    <div className="rounded-lg border border-border bg-card p-5">
      <div className="mb-4 flex items-center gap-2">
        <div className={`flex h-8 w-8 items-center justify-center rounded-md ${isSource ? "bg-primary/10 text-primary" : "bg-accent/10 text-accent"}`}>
          <Settings className="h-4 w-4" />
        </div>
        <div>
          <h3 className="font-semibold text-foreground">
            {isSource ? "Source" : "Sink"} Configuration
          </h3>
          <p className="text-xs text-muted-foreground">
            {isSource ? "Konfigurasi Debezium connector" : "Konfigurasi JDBC sink connector"}
          </p>
        </div>
      </div>

      <ScrollArea className="h-[420px] pr-3">
        <div className="space-y-3">
          {Object.entries(config).map(([key, value]) => (
            <div key={key}>
              <Label className="text-xs font-medium text-muted-foreground font-mono">
                {key}
              </Label>
              <Input
                className="mt-1 bg-background font-mono text-sm"
                value={value}
                onChange={(e) => handleChange(key, e.target.value)}
                placeholder={`Enter ${key}`}
              />
            </div>
          ))}
        </div>
      </ScrollArea>

      <Button className="mt-4 w-full" onClick={handleSubmit}>
        <Send className="mr-2 h-4 w-4" />
        Apply Configuration
      </Button>
    </div>
  );
}
