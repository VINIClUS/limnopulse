import { accessToken, currentUser, devAuthEnabled } from "./auth";
export class ApiError extends Error {
  constructor(
    public status: number,
    message: string,
  ) {
    super(message);
  }
}
export const isAccessDenied = (error: unknown) =>
  error instanceof ApiError && [401, 403].includes(error.status);
async function request<T>(
  url: string,
  options: RequestInit,
  isPublic: boolean,
): Promise<T> {
  const headers = new Headers(options.headers);
  headers.set("Content-Type", "application/json");
  const authenticate = async (refresh = false) => {
    if (isPublic) return;
    if (devAuthEnabled()) {
      const user = await currentUser();
      if (!user) throw new ApiError(401, "Entre para continuar.");
      headers.set("X-Dev-User-Sub", user.id);
    } else {
      try {
        headers.set("Authorization", `Bearer ${await accessToken(refresh)}`);
      } catch (error) {
        if (
          error instanceof Error &&
          ["UserUnAuthenticatedException", "NotAuthorizedException"].includes(
            error.name,
          )
        ) {
          window.dispatchEvent(new Event("session-expired"));
          throw new ApiError(401, "Sua sessão expirou. Entre novamente.");
        }
        throw new ApiError(
          503,
          "Não foi possível renovar sua sessão agora. Tente novamente.",
        );
      }
    }
  };
  await authenticate();
  let response = await fetch(url, { ...options, headers });
  if (response.status === 401 && !isPublic && !devAuthEnabled()) {
    await authenticate(true);
    response = await fetch(url, { ...options, headers });
  }
  if (!response.ok) {
    if (response.status === 401 && !isPublic)
      window.dispatchEvent(new Event("session-expired"));
    const messages: Record<number, string> = {
      401: "Sua sessão expirou. Entre novamente.",
      403: "Você não tem permissão para acessar estes dados.",
      409: "Os dados foram alterados. Atualize a página e tente novamente.",
      422: "Confira os dados informados.",
      429: "Muitas solicitações. Aguarde um minuto e tente novamente.",
      503: "Serviço temporariamente indisponível. Tente novamente.",
    };
    throw new ApiError(
      response.status,
      messages[response.status] ||
        "Não foi possível concluir. Tente novamente.",
    );
  }
  return response.json() as Promise<T>;
}
export const api = <T>(
  path: string,
  options: RequestInit = {},
  isPublic = false,
) => request<T>(`/v1${path}`, options, isPublic);
export const v2 = <T>(path: string, options: RequestInit = {}) =>
  request<T>(`/v2${path}`, options, false);
export type NotificationSession = {
  application_identifier: string;
  token: string;
  expires_at: string;
};
export const createNotificationSession = (
  tenantId: string,
  signal?: AbortSignal,
) =>
  v2<NotificationSession>(`/tenants/${tenantId}/me/notification-session`, {
    method: "POST",
    signal,
  });
type HealthReason = {
  code: string;
  metric_key: string | null;
  last_at: string | null;
};
export type DeviceHealth = {
  state: string;
  dimensions: { dimension: string; status: string }[];
  reasons: HealthReason[];
  components: { reasons: HealthReason[] }[];
};
export const getDeviceHealth = (
  tenantId: string,
  deviceId: string,
  signal?: AbortSignal,
) =>
  v2<DeviceHealth>(`/tenants/${tenantId}/devices/${deviceId}/health`, {
    signal,
  });
export type Tenant = {
  tenant_id: string;
  name: string;
  city: string | null;
  version: number;
  status: string;
};
export type Pond = {
  pond_id: string;
  asset_id: string;
  tenant_id: string;
  name: string;
  status: string;
  version: number;
};
export type Device = {
  device_id: string;
  default_component_id: string;
  pond_id: string;
  name: string;
  status: string;
};
type MetricKey =
  | "water.temperature"
  | "water.ph"
  | "water.dissolved_oxygen"
  | "water.turbidity"
  | "water.salinity"
  | "device.battery_voltage"
  | "device.rssi";
export type Metric = Extract<
  MetricKey,
  "water.dissolved_oxygen" | "water.ph" | "water.temperature"
>;
export type Observation = {
  event_id: string;
  observed_at: string;
  metric_key: MetricKey;
  value: number;
  unit: string;
  asset_id: string;
  component_id: string;
  quality: { state: string; flags: string[]; provenance: string[] };
};
type Stats = {
  unit: string;
  count: number;
  min: number | null;
  max: number | null;
  mean: number | null;
};
type SummaryPoint = {
  observed_at: string;
  metric_key: MetricKey;
  mean: number;
};
export type Summary = {
  asset_id: string;
  period: string;
  interval: string;
  statistics: Partial<Record<MetricKey, Stats>>;
  series: SummaryPoint[];
};
export type AlertEvent = {
  event_id: string;
  tenant_id?: string;
  rule_id?: string;
  rule_name?: string;
  asset_id: string;
  component_id?: string | null;
  metric_key?: string;
  status: string;
  state?: string;
  severity?: string;
  opened_at?: string;
  [key: string]: unknown;
};
export const post = <T>(path: string, body: unknown, isPublic = false) =>
  api<T>(path, { method: "POST", body: JSON.stringify(body) }, isPublic);
