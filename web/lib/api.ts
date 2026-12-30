import { useCallback, useEffect, useState } from "react";
import type { HealStep } from "./types";

const TOKEN = "doco-token";

export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
    readonly retryAfter: number | null = null, // seconds
  ) {
    super(message);
  }
}

async function send(path: string, init: RequestInit): Promise<Response> {
  let response: Response;
  try {
    response = await fetch(path, { cache: "no-store", ...init });
  } catch (error) {
    if (init.signal?.aborted && init.signal.reason?.name !== "TimeoutError") throw error;
    throw new ApiError("The server does not answer.", 0);
  }
  if (response.ok) return response;
  const body: unknown = await response.json().catch(() => null);
  const detail = body && typeof body === "object" && "detail" in body ? body.detail : null;
  throw new ApiError(
    typeof detail === "string" ? detail : `The server cannot answer now (${response.status}).`,
    response.status,
    Number(response.headers.get("Retry-After")) || null,
  );
}

async function login(): Promise<string> {
  const saved = sessionStorage.getItem(TOKEN);
  if (saved) return saved;
  try {
    // One fixed name: the local issuer only works on the owner's own machine.
    const response = await send("/api/dev/token?user=visitor", {
      method: "POST",
      signal: AbortSignal.timeout(15_000),
    });
    const { token } = (await response.json()) as { token: string };
    sessionStorage.setItem(TOKEN, token);
    return token;
  } catch (error) {
    if (error instanceof ApiError && error.status === 404) {
      throw new ApiError("Signing in is not available at this address yet.", 401);
    }
    throw error;
  }
}

async function authorized(path: string, init: RequestInit): Promise<Response> {
  for (let again = true; ; again = false) {
    const headers = { ...init.headers, Authorization: `Bearer ${await login()}` };
    try {
      return await send(path, { ...init, headers });
    } catch (error) {
      if (!(error instanceof ApiError && error.status === 401)) throw error;
      sessionStorage.removeItem(TOKEN); // it has expired
      if (!again) throw error;
    }
  }
}

export async function api<T>(path: string, method = "GET"): Promise<T> {
  const response = await authorized(path, { method, signal: AbortSignal.timeout(15_000) });
  return (await response.json()) as T;
}

type LiveEvent =
  | { event: "step"; data: HealStep }
  | { event: "end"; data: { state: "done" | "failed"; replay: boolean } };

/** The live steps after `seen`. By hand, because EventSource cannot send a token. */
export async function* liveEvents(id: string, seen: number, signal: AbortSignal) {
  const headers: Record<string, string> = seen >= 0 ? { "Last-Event-ID": String(seen) } : {};
  const path = `/api/incidents/${encodeURIComponent(id)}/events`;
  const { body } = await authorized(path, { headers, signal });
  const reader = body!.pipeThrough(new TextDecoderStream()).getReader();
  let buffer = "";
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return;
    const parts = (buffer + value).split("\n\n");
    buffer = parts.pop()!;
    for (const part of parts) {
      const event = /^event: (step|end)$/m.exec(part)?.[1];
      const data = /^data: (.*)$/m.exec(part)?.[1];
      if (event && data) yield { event, data: JSON.parse(data) } as LiveEvent;
    }
  }
}

export function asApiError(error: unknown): ApiError {
  return error instanceof ApiError ? error : new ApiError("Something went wrong here.", 0);
}

/** The answer of a route. An older answer stays when a later load fails. */
export function useApi<T>(path: string) {
  const [data, setData] = useState<T | null>(null);
  const [error, setError] = useState<ApiError | null>(null);
  const load = useCallback(async () => {
    try {
      setData(await api<T>(path));
      setError(null);
    } catch (problem) {
      setError(asApiError(problem));
    }
  }, [path]);
  useEffect(() => void load(), [load]);
  return { data, error, load };
}
