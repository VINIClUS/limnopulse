import type { DeviceHealth } from "./api";

const NOT_ENOUGH = "Sem informações suficientes para avaliar";
const RECEIVING_NOT_ENOUGH =
  "Dados recebidos, mas ainda sem informações suficientes para avaliar";
const ATTENTION = "Requer atenção";
const PROBLEM = "Com problema";
const FINDING_STATES = new Map([
  ["warning", ATTENTION],
  ["degraded", PROBLEM],
  ["unreliable", PROBLEM],
  ["failed", PROBLEM],
]);
const FINDINGS = new Map([
  ["values_out_of_range", "valores fora da faixa esperada"],
  ["repeated_jumps", "variações bruscas repetidas"],
]);
const OUT_OF_SERVICE = new Map([
  ["device_provisioning", "dispositivo em ativação"],
  ["device_suspended", "dispositivo suspenso"],
  ["device_decommissioned", "dispositivo desativado"],
]);
const MISSING = new Map([
  ...OUT_OF_SERVICE,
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

const counted = (count: number, one: string, many: string) =>
  count ? [`${count} ${count === 1 ? one : many}`] : [];

function presentLabels(
  labels: Map<string, string>,
  sources: DeviceHealth["components"],
) {
  const codes = new Set(
    sources.flatMap((item) => item.reasons.map((reason) => reason.code)),
  );
  return [...labels]
    .filter(([code]) => codes.has(code))
    .map(([, label]) => label);
}

function silenceTexts(components: DeviceHealth["components"]) {
  let stopped = 0;
  let late = 0;
  let lateMetrics = 0;
  for (const { reasons } of components) {
    const stale = reasons.filter((item) => item.code === "telemetry_stale");
    if (reasons.some((item) => item.code === "telemetry_lost")) stopped += 1;
    else if (stale.some((item) => item.metric_key === null)) late += 1;
    else lateMetrics += new Set(stale.map((item) => item.metric_key)).size;
  }
  return [
    ...counted(
      stopped,
      "sensor parou de enviar leituras",
      "sensores pararam de enviar leituras",
    ),
    ...counted(
      late,
      "sensor com leituras atrasadas",
      "sensores com leituras atrasadas",
    ),
    ...counted(
      lateMetrics,
      "medida com leituras atrasadas",
      "medidas com leituras atrasadas",
    ),
  ];
}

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
  const inService = !health.reasons.some((item) =>
    OUT_OF_SERVICE.has(item.code),
  );
  const components = inService ? health.components : [];
  const evidence = [health, ...components];
  const explained = (text: string, details: string[]) =>
    details.length ? `${text}: ${details.join(", ")}` : text;
  const findings = [
    ...silenceTexts(components),
    ...presentLabels(FINDINGS, evidence),
  ];
  const receiving = health.dimensions.some(
    (item) => item.dimension === "connectivity" && item.status === "ok",
  );
  const offline = health.reasons.find((item) => item.code === "device_offline");
  const finding = FINDING_STATES.get(health.state);
  const situation = () => {
    if (offline) return [offlineText(offline.last_at)];
    if (finding)
      return [...(receiving ? ["Online"] : []), explained(finding, findings)];
    if (health.state === "healthy" && receiving)
      return ["Online", "Sem problemas detectados"];
    return [
      explained(
        health.state === "unknown" && receiving
          ? RECEIVING_NOT_ENOUGH
          : NOT_ENOUGH,
        presentLabels(MISSING, evidence),
      ),
      ...(findings.length ? [explained(ATTENTION, findings)] : []),
    ];
  };
  const calibration = presentLabels(CALIBRATION, [
    health,
    ...health.components,
  ]);
  return [...situation(), ...calibration].join(" · ");
}
