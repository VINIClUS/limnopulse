import type { DeviceHealth } from "./api";

const NOT_ENOUGH = "Sem informações suficientes para avaliar";
const RECEIVING_NOT_ENOUGH =
  "Dados recebidos, mas ainda sem informações suficientes para avaliar";
const PROBLEM = "Com problema nas leituras";
const FINDING_STATES = new Map([
  ["warning", "Requer atenção"],
  ["degraded", PROBLEM],
  ["unreliable", PROBLEM],
  ["failed", PROBLEM],
]);
const FINDINGS = new Map([
  ["telemetry_lost", "sem leituras recentes"],
  ["telemetry_stale", "leituras atrasadas"],
  ["values_out_of_range", "valores fora da faixa esperada"],
  ["repeated_jumps", "variações bruscas repetidas"],
]);
const MISSING = new Map([
  ["device_provisioning", "dispositivo em ativação"],
  ["device_suspended", "dispositivo suspenso"],
  ["device_decommissioned", "dispositivo desativado"],
  ["device_never_reported", "nenhuma leitura recebida até agora"],
  ["evidence_unavailable", "histórico de leituras indisponível"],
  ["evidence_truncated", "histórico de leituras incompleto"],
  ["no_readings", "sensor sem leituras"],
  ["metric_not_reported", "medida esperada não recebida"],
]);
const CALIBRATION = new Map([
  ["calibration_overdue", "Calibração vencida"],
  ["calibration_unknown", "Calibração sem registro"],
]);

function offlineText(since: string | null) {
  const at = since === null ? NaN : Date.parse(since);
  if (Number.isNaN(at)) return "Offline";
  const text = new Date(at).toLocaleString("pt-BR", {
    dateStyle: "short",
    timeStyle: "short",
  });
  return `Offline desde ${text}`;
}

export function describeDeviceHealth(health: DeviceHealth): string {
  const codes = new Set(
    [health, ...health.components].flatMap((item) =>
      item.reasons.map((reason) => reason.code),
    ),
  );
  const present = (labels: Map<string, string>) =>
    [...labels].filter(([code]) => codes.has(code)).map(([, label]) => label);
  const explained = (text: string, labels: Map<string, string>) => {
    const details = present(labels);
    return details.length ? `${text}: ${details.join(", ")}` : text;
  };
  const receiving = health.dimensions.some(
    (item) => item.dimension === "connectivity" && item.status === "ok",
  );
  const offline = health.reasons.find((item) => item.code === "device_offline");
  const finding = FINDING_STATES.get(health.state);
  const situation = () => {
    if (offline) return [offlineText(offline.last_at)];
    if (finding)
      return [...(receiving ? ["Online"] : []), explained(finding, FINDINGS)];
    if (health.state === "healthy" && receiving)
      return ["Online", "Sem problemas detectados"];
    return [
      explained(
        health.state === "unknown" && receiving
          ? RECEIVING_NOT_ENOUGH
          : NOT_ENOUGH,
        MISSING,
      ),
    ];
  };
  return [...situation(), ...present(CALIBRATION)].join(" · ");
}
