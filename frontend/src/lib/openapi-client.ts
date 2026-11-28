import createClient, { createQuerySerializer } from "openapi-fetch";

import type { paths } from "@/generated/api-schema";
import { clearAuthSession, getCsrfToken, setAuthSession } from "@/lib/auth-session";
import { isRecord } from "@/lib/utils";

function resolveApiBaseUrl(): string {
  const env = import.meta.env as { VITE_API_BASE_URL?: unknown };
  const raw = env.VITE_API_BASE_URL;
  if (typeof raw !== "string" || raw.length === 0) {
    return "";
  }
  return raw.replace(/\/$/, "");
}

const API_BASE_URL = resolveApiBaseUrl();
const SAFE_METHODS = new Set(["GET", "HEAD", "OPTIONS"]);

function clientBaseUrl() {
  if (/^https?:\/\//.test(API_BASE_URL)) {
    return API_BASE_URL;
  }

  const origin = typeof window === "undefined" ? "http://localhost" : window.location.origin;
  return `${origin}${API_BASE_URL}`;
}

class ApiError extends Error {
  status: number;

  constructor(message: string, status: number) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

export class ApiConflictError extends ApiError {
  expectedRevision: number;
  actualRevision: number;

  constructor(message: string, expectedRevision: number, actualRevision: number) {
    super(message, 409);
    this.name = "ApiConflictError";
    this.expectedRevision = expectedRevision;
    this.actualRevision = actualRevision;
  }
}

function getConflictDetails(payload: unknown) {
  if (!isRecord(payload) || !isRecord(payload.error)) {
    return null;
  }
  const { error } = payload;
  if (
    error.code !== "ConfigurationConflictError" ||
    !isRecord(error.details) ||
    typeof error.details.expected_revision !== "number" ||
    typeof error.details.actual_revision !== "number"
  ) {
    return null;
  }
  return {
    expectedRevision: error.details.expected_revision,
    actualRevision: error.details.actual_revision,
  };
}

export function isApiConflictError(error: unknown): error is ApiConflictError {
  return error instanceof ApiConflictError;
}

export function buildApiUrl(path: string) {
  const normalizedPath = path.startsWith("/") ? path : `/${path}`;
  return API_BASE_URL ? `${API_BASE_URL}${normalizedPath}` : normalizedPath;
}

function formatDetail(raw: unknown): string {
  if (Array.isArray(raw)) {
    return raw
      .map((item: unknown) => {
        if (item && typeof item === "object" && "msg" in item) {
          return String(item.msg);
        }
        return String(item);
      })
      .join("; ");
  }
  return String(raw);
}

function extractErrorMessage(payload: unknown, response: Response) {
  if (typeof payload === "object" && payload) {
    if (
      "error" in payload &&
      payload.error &&
      typeof payload.error === "object" &&
      "message" in payload.error
    ) {
      return String(payload.error.message);
    }
    if ("detail" in payload) {
      return formatDetail(payload.detail);
    }
  }
  if (typeof payload === "string" && payload.trim()) {
    return payload;
  }
  return `${response.status} ${response.statusText}`;
}

function clearUnauthorizedSession() {
  clearAuthSession();
  setAuthSession({ identityInitialized: true });
  if (typeof window !== "undefined" && !window.location.pathname.startsWith("/login")) {
    const next = `${window.location.pathname}${window.location.search}`;
    window.location.assign(`/login?next=${encodeURIComponent(next)}`);
  }
}

type ApiResult<T> =
  | { data: T; error?: never; response: Response }
  | { data?: never; error: unknown; response: Response };

export function getResponseData<T>(result: ApiResult<T>): T {
  if (!result.response.ok || !("data" in result)) {
    const message = extractErrorMessage(result.error, result.response);
    const conflict = result.response.status === 409 ? getConflictDetails(result.error) : null;
    if (conflict) {
      throw new ApiConflictError(message, conflict.expectedRevision, conflict.actualRevision);
    }
    throw new ApiError(message, result.response.status);
  }
  return result.data;
}

const serializeQuery = createQuerySerializer();

export const openapiClient = createClient<paths>({
  baseUrl: clientBaseUrl(),
  credentials: "include",
  cache: "no-store",
  headers: { Accept: "application/json" },
  querySerializer(query) {
    const sanitized = Object.fromEntries(
      Object.entries(query).filter(
        ([, value]) => value !== undefined && value !== null && value !== "",
      ),
    );
    return serializeQuery(sanitized);
  },
  // Resolve fetch at request time so tests and observability wrappers can replace it.
  fetch: (request) => globalThis.fetch(request),
});

openapiClient.use({
  onRequest({ request }) {
    const csrfToken = getCsrfToken();
    if (!csrfToken || SAFE_METHODS.has(request.method)) {
      return;
    }

    const headers = new Headers(request.headers);
    headers.set("X-CSRF-Token", csrfToken);
    return new Request(request, { headers });
  },
  onResponse({ response }) {
    if (response.status === 401) {
      clearUnauthorizedSession();
    }
  },
});
