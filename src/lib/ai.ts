import { apiUrl } from "@/lib/api";

export type AssistantChatMessage = {
  role: "user" | "assistant";
  content: string;
};

export interface AssistantToolInvocation {
  toolName: string;
  arguments: Record<string, unknown>;
  result: Record<string, unknown>;
}

export interface AssistantChatResponse {
  message: AssistantChatMessage;
  toolInvocations: AssistantToolInvocation[];
  usage?: {
    prompt_tokens?: number;
    completion_tokens?: number;
    total_tokens?: number;
  };
  model?: string;
  mode?: string;
}

export const sendAssistantChat = async (
  messages: AssistantChatMessage[],
  signal?: AbortSignal,
): Promise<AssistantChatResponse> => {
  const response = await fetch(apiUrl("/ai/chat"), {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
    },
    signal,
    body: JSON.stringify({ messages }),
  });

  if (!response.ok) {
    let detail = "Gagal menghubungi CDC Assistant";

    try {
      const payload = await response.json();
      if (typeof payload.detail === "string") {
        detail = payload.detail;
      } else if (payload.detail?.message) {
        detail = payload.detail.message;
      } else if (payload.message) {
        detail = payload.message;
      }
    } catch {
      // ignore JSON parsing errors and keep generic detail
    }

    throw new Error(detail);
  }

  return response.json();
};
