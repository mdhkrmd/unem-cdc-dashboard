import { useEffect, useMemo, useRef, useState } from "react";
import { Bot, ChevronDown, Loader2, MessageCircle, Send, Sparkles, Square, Trash2, Wrench } from "lucide-react";

import { sendAssistantChat, type AssistantChatMessage, type AssistantToolInvocation } from "@/lib/ai";
import { Button } from "@/components/ui/button";
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from "@/components/ui/collapsible";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "@/components/ui/dialog";
import { ScrollArea } from "@/components/ui/scroll-area";
import { Textarea } from "@/components/ui/textarea";
import { Badge } from "@/components/ui/badge";
import { cn } from "@/lib/utils";

const CHAT_STORAGE_KEY = "cdc-assistant-chat-state";
const CHAT_STORAGE_TTL_MS = 60 * 60 * 1000;

const quickPrompts = [
  "Cek daftar connector yang aktif",
  "Bantu buat draft source connector PostgreSQL",
  "Apa privilege minimum untuk MySQL CDC?",
  "Tolong jelaskan status sink target yang ada",
];

const initialMessages: AssistantChatMessage[] = [
  {
    role: "assistant",
    content:
      "Saya bisa bantu analisis connector, cek status CDC, cari dokumentasi privilege, dan membuat draft konfigurasi source/sink. Fase ini belum menjalankan aksi destruktif.",
  },
];

type StoredChatState = {
  savedAt: number;
  messages: AssistantChatMessage[];
  lastTools: AssistantToolInvocation[];
};

const stringifyToolArguments = (value: Record<string, unknown>) => {
  const entries = Object.entries(value);
  if (entries.length === 0) return "tanpa parameter";
  return entries
    .map(([key, entryValue]) => `${key}=${String(entryValue)}`)
    .join(", ");
};

const readStoredChatState = (): StoredChatState | null => {
  if (typeof window === "undefined") return null;

  const raw = window.localStorage.getItem(CHAT_STORAGE_KEY);
  if (!raw) return null;

  try {
    const parsed = JSON.parse(raw) as StoredChatState;
    if (
      !parsed ||
      typeof parsed.savedAt !== "number" ||
      !Array.isArray(parsed.messages) ||
      !Array.isArray(parsed.lastTools)
    ) {
      window.localStorage.removeItem(CHAT_STORAGE_KEY);
      return null;
    }

    if (Date.now() - parsed.savedAt > CHAT_STORAGE_TTL_MS) {
      window.localStorage.removeItem(CHAT_STORAGE_KEY);
      return null;
    }

    return parsed;
  } catch {
    window.localStorage.removeItem(CHAT_STORAGE_KEY);
    return null;
  }
};

const renderFormattedText = (content: string) => {
  const lines = content.split("\n");

  return lines.map((line, lineIndex) => {
    const parts = line.split(/(\*\*.*?\*\*)/g);

    return (
      <span key={`line-${lineIndex}`} className="block">
        {parts.map((part, partIndex) => {
          const isBold = part.startsWith("**") && part.endsWith("**") && part.length >= 4;
          if (isBold) {
            return (
              <strong key={`part-${lineIndex}-${partIndex}`} className="font-semibold">
                {part.slice(2, -2)}
              </strong>
            );
          }

          return <span key={`part-${lineIndex}-${partIndex}`}>{part}</span>;
        })}
      </span>
    );
  });
};

export function ChatAssistantPopup() {
  const [open, setOpen] = useState(false);
  const [messages, setMessages] = useState<AssistantChatMessage[]>(() => {
    const stored = readStoredChatState();
    return stored?.messages?.length ? stored.messages : initialMessages;
  });
  const [draft, setDraft] = useState("");
  const [isSubmitting, setIsSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [isQuickPromptsOpen, setIsQuickPromptsOpen] = useState(false);
  const [lastTools, setLastTools] = useState<AssistantToolInvocation[]>(() => {
    const stored = readStoredChatState();
    return stored?.lastTools ?? [];
  });
  const scrollViewportRef = useRef<HTMLDivElement | null>(null);
  const activeRequestRef = useRef<AbortController | null>(null);
  const pendingUserMessageRef = useRef<string>("");

  const canSubmit = draft.trim().length > 0 && !isSubmitting;

  const toolSummary = useMemo(() => {
    if (lastTools.length === 0) return [];
    return lastTools.map((item, index) => ({
      id: `${item.toolName}-${index}`,
      label: item.toolName,
      args: stringifyToolArguments(item.arguments),
      isError: typeof item.result?.error === "string",
    }));
  }, [lastTools]);

  useEffect(() => {
    if (!open) return;
    const viewport = scrollViewportRef.current;
    if (!viewport) return;
    viewport.scrollTop = viewport.scrollHeight;
  }, [messages, open, toolSummary]);

  useEffect(() => {
    if (typeof window === "undefined") return;

    window.localStorage.setItem(
      CHAT_STORAGE_KEY,
      JSON.stringify({
        savedAt: Date.now(),
        messages,
        lastTools,
      } satisfies StoredChatState),
    );
  }, [lastTools, messages]);

  const handleClearChat = () => {
    setMessages(initialMessages);
    setLastTools([]);
    setDraft("");
    setError(null);

    if (typeof window !== "undefined") {
      window.localStorage.removeItem(CHAT_STORAGE_KEY);
    }
  };

  const handleSubmit = async (content: string) => {
    const trimmed = content.trim();
    if (!trimmed || isSubmitting) return;

    const controller = new AbortController();
    const nextMessages: AssistantChatMessage[] = [
      ...messages,
      { role: "user", content: trimmed },
    ];

    activeRequestRef.current = controller;
    pendingUserMessageRef.current = trimmed;
    setMessages(nextMessages);
    setDraft("");
    setError(null);
    setIsSubmitting(true);

    try {
      const response = await sendAssistantChat(nextMessages, controller.signal);
      setMessages((current) => [...current, response.message]);
      setLastTools(response.toolInvocations || []);
    } catch (submitError) {
      if (submitError instanceof DOMException && submitError.name === "AbortError") {
        return;
      }
      setError(submitError instanceof Error ? submitError.message : "Terjadi kesalahan");
    } finally {
      activeRequestRef.current = null;
      pendingUserMessageRef.current = "";
      setIsSubmitting(false);
    }
  };

  const handleCancelAndEdit = () => {
    const pendingMessage = pendingUserMessageRef.current.trim();

    activeRequestRef.current?.abort();
    activeRequestRef.current = null;
    pendingUserMessageRef.current = "";
    setIsSubmitting(false);
    setError(null);
    setLastTools([]);

    if (pendingMessage) {
      setMessages((current) => {
        const next = [...current];
        const lastIndex = next.length - 1;
        if (
          lastIndex >= 0 &&
          next[lastIndex]?.role === "user" &&
          next[lastIndex]?.content.trim() === pendingMessage
        ) {
          next.pop();
        }
        return next.length > 0 ? next : initialMessages;
      });
      setDraft(pendingMessage);
    }
  };

  return (
    <Dialog open={open} onOpenChange={setOpen}>
      <DialogTrigger asChild>
        <Button
          size="icon"
          className="fixed bottom-5 right-5 z-50 h-14 w-14 rounded-full shadow-lg"
          aria-label="Buka CDC Assistant"
        >
          <MessageCircle className="h-6 w-6" />
        </Button>
      </DialogTrigger>

      <DialogContent className="left-auto right-4 top-auto bottom-4 z-50 grid h-[min(720px,calc(100vh-2rem))] w-[calc(100vw-2rem)] max-w-[420px] translate-x-0 translate-y-0 gap-0 overflow-hidden rounded-2xl border bg-background p-0 shadow-2xl data-[state=closed]:slide-out-to-right-full data-[state=closed]:slide-out-to-bottom-full data-[state=open]:slide-in-from-right-full data-[state=open]:slide-in-from-bottom-full sm:w-[420px]">
        <DialogHeader className="border-b border-border px-5 py-4 text-left">
          <div className="flex items-center gap-3">
            <div className="flex h-10 w-10 items-center justify-center rounded-full bg-primary/15 text-primary">
              <Bot className="h-5 w-5" />
            </div>
            <div>
              <DialogTitle className="text-base">CDC Assistant</DialogTitle>
              <DialogDescription className="mt-1 text-xs">
                Chat bantuan CDC berbasis OpenRouter dengan tool advisory internal.
              </DialogDescription>
            </div>
          </div>
          <div className="mt-3 flex flex-wrap gap-2">
            <Badge variant="secondary" className="gap-1 rounded-full px-3 py-1">
              <Sparkles className="h-3.5 w-3.5" />
              Phase 1-3
            </Badge>
            <Badge variant="outline" className="rounded-full px-3 py-1">
              Read-only + Draft
            </Badge>
            <Button
              type="button"
              variant="ghost"
              size="sm"
              className="ml-auto h-8 rounded-full px-3 text-xs"
              onClick={handleClearChat}
              disabled={isSubmitting}
            >
              <Trash2 className="mr-1 h-3.5 w-3.5" />
              Clear Chat
            </Button>
          </div>
        </DialogHeader>

        <Collapsible
          open={isQuickPromptsOpen}
          onOpenChange={setIsQuickPromptsOpen}
          className="border-b border-border px-5 py-3"
        >
          <CollapsibleTrigger asChild>
            <Button
              type="button"
              variant="ghost"
              className="flex w-full items-center justify-between rounded-lg px-2 py-2 text-xs font-medium text-muted-foreground hover:bg-accent/50 hover:text-foreground"
            >
              <span>Quick prompts</span>
              <ChevronDown
                className={cn(
                  "h-4 w-4 transition-transform",
                  isQuickPromptsOpen && "rotate-180",
                )}
              />
            </Button>
          </CollapsibleTrigger>
          <CollapsibleContent className="pt-3">
            <div className="flex flex-wrap gap-2">
              {quickPrompts.map((prompt) => (
                <Button
                  key={prompt}
                  type="button"
                  variant="outline"
                  size="sm"
                  className="h-auto whitespace-normal rounded-full px-3 py-1 text-left text-xs"
                  onClick={() => void handleSubmit(prompt)}
                  disabled={isSubmitting}
                >
                  {prompt}
                </Button>
              ))}
            </div>
          </CollapsibleContent>
        </Collapsible>

        <ScrollArea
          className="min-h-0 flex-1 bg-muted/20"
          viewportRef={scrollViewportRef}
        >
          <div className="space-y-4 px-5 py-4">
            {messages.map((message, index) => (
              <div
                key={`${message.role}-${index}`}
                className={cn(
                  "max-w-[90%] rounded-2xl px-4 py-3 text-sm shadow-sm",
                  message.role === "assistant"
                    ? "bg-card text-card-foreground"
                    : "ml-auto bg-primary text-primary-foreground",
                )}
              >
                <div className="mb-1 text-[11px] font-medium uppercase tracking-wide opacity-70">
                  {message.role === "assistant" ? "Assistant" : "Anda"}
                </div>
                <div className="whitespace-pre-wrap leading-6">
                  {renderFormattedText(message.content)}
                </div>
              </div>
            ))}

            {toolSummary.length > 0 && (
              <div className="rounded-2xl border border-border bg-background px-4 py-3">
                <div className="mb-2 flex items-center gap-2 text-xs font-medium text-muted-foreground">
                  <Wrench className="h-3.5 w-3.5" />
                  Tool yang dipakai
                </div>
                <div className="space-y-2">
                  {toolSummary.map((item) => (
                    <div
                      key={item.id}
                      className={cn(
                        "rounded-xl border px-3 py-2 text-xs",
                        item.isError
                          ? "border-destructive/40 bg-destructive/5 text-destructive"
                          : "border-border bg-muted/40 text-muted-foreground",
                      )}
                    >
                      <div className="font-medium text-foreground">{item.label}</div>
                      <div className="mt-1">{item.args}</div>
                    </div>
                  ))}
                </div>
              </div>
            )}

            {isSubmitting && (
              <div className="flex max-w-[90%] items-center gap-2 rounded-2xl bg-card px-4 py-3 text-sm text-muted-foreground shadow-sm">
                <Loader2 className="h-4 w-4 animate-spin" />
                CDC Assistant sedang berpikir
              </div>
            )}

            {error && (
              <div className="rounded-2xl border border-destructive/40 bg-destructive/5 px-4 py-3 text-sm text-destructive">
                {error}
              </div>
            )}
          </div>
        </ScrollArea>

        <div className="border-t border-border bg-background px-5 py-4">
          <form
            className="space-y-3"
            onSubmit={(event) => {
              event.preventDefault();
              void handleSubmit(draft);
            }}
          >
            <Textarea
              value={draft}
              onChange={(event) => setDraft(event.target.value)}
              placeholder="Tanya status connector, minta draft config, atau cari dokumentasi CDC..."
              className="min-h-24 resize-none rounded-2xl bg-muted/30"
              disabled={isSubmitting}
            />
            <div className="flex items-center justify-between gap-3">
              <p className="text-[11px] text-muted-foreground">
                Assistant hanya memberi analisis, status aktual, dan draft konfigurasi.
              </p>
              <div className="flex items-center gap-2">
                {isSubmitting && (
                  <Button
                    type="button"
                    variant="outline"
                    onClick={handleCancelAndEdit}
                    className="rounded-full px-4"
                  >
                    <Square className="mr-2 h-3.5 w-3.5 fill-current" />
                    Cancel & Edit
                  </Button>
                )}
                <Button type="submit" disabled={!canSubmit} className="rounded-full px-4">
                  <Send className="h-4 w-4" />
                </Button>
              </div>
            </div>
          </form>
        </div>
      </DialogContent>
    </Dialog>
  );
}
