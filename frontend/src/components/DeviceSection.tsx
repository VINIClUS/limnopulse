import { useState } from "react";
import { useQueries } from "@tanstack/react-query";
import { getDeviceHealth, type Device, type DeviceHealth } from "../lib/api";
import { describeDeviceHealth } from "../lib/deviceHealth";
import { createLimiter } from "../lib/limit";
const MAX_DEVICES = 20;
const REFRESH_INTERVAL = 5 * 60000;
const REGISTRATION = new Map([
  ["active", "Cadastro ativo"],
  ["provisioning", "Cadastro em ativação"],
  ["suspended", "Cadastro suspenso"],
  ["decommissioned", "Cadastro desativado"],
]);
const limitHealth = createLimiter(4);
function situationText(
  query:
    | {
        isError: boolean;
        fetchStatus: "fetching" | "paused" | "idle";
        data: DeviceHealth | undefined;
      }
    | undefined,
) {
  if (!query) return "Situação não consultada";
  if (query.fetchStatus === "paused")
    return "Situação não disponível sem conexão com a internet";
  if (query.isError) return "Situação não disponível";
  return query.data
    ? describeDeviceHealth(query.data)
    : "Consultando a situação…";
}
function DeviceRows({
  tenantId,
  devices,
}: {
  tenantId: string;
  devices: Device[];
}) {
  const health = useQueries({
    queries: devices.slice(0, MAX_DEVICES).map((device) => ({
      queryKey: ["device-health", tenantId, device.device_id],
      queryFn: ({ signal }: { signal: AbortSignal }) =>
        limitHealth(signal, () =>
          getDeviceHealth(tenantId, device.device_id, signal),
        ),
      staleTime: REFRESH_INTERVAL,
      refetchInterval: REFRESH_INTERVAL,
      retry: false,
    })),
  });
  const leftOut = devices.length - health.length;
  return (
    <>
      <p>A situação é calculada a partir das leituras recebidas.</p>
      {leftOut > 0 && (
        <p role="status">
          A situação é consultada só para os primeiros {MAX_DEVICES}{" "}
          dispositivos. Não consultados: {leftOut}.
        </p>
      )}
      {devices.map((device, index) => (
        <p key={device.device_id}>
          <strong>{device.name}</strong> ·{" "}
          {REGISTRATION.get(device.status) ?? "Cadastro em outra situação"} ·{" "}
          {situationText(health[index])}
        </p>
      ))}
    </>
  );
}
export function DeviceSection({
  tenantId,
  devices,
}: {
  tenantId: string;
  devices: Device[] | undefined;
}) {
  const [open, setOpen] = useState(false);
  return (
    <details
      className="card"
      id="devices"
      onToggle={(event) => setOpen(event.currentTarget.open)}
    >
      <summary>Dispositivos ({devices?.length ?? "—"})</summary>
      {open && devices && <DeviceRows tenantId={tenantId} devices={devices} />}
    </details>
  );
}
