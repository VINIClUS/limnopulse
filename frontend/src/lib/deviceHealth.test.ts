import fc from "fast-check";
import { describe, expect, it } from "vitest";
import type { DeviceHealth } from "./api";
import { describeDeviceHealth } from "./deviceHealth";

const STATES = [
  "unknown",
  "healthy",
  "warning",
  "degraded",
  "unreliable",
  "failed",
];
const LIFECYCLE = [
  "device_provisioning",
  "device_suspended",
  "device_decommissioned",
];
const CODES = [
  ...LIFECYCLE,
  "device_offline",
  "device_never_reported",
  "telemetry_stale",
  "telemetry_lost",
  "repeated_jumps",
  "values_out_of_range",
  "calibration_unknown",
  "calibration_overdue",
  "evidence_unavailable",
  "component_unknown",
];
const FROM_A_NEWER_API = "zz_";
const newer = fc.string().map((text) => `${FROM_A_NEWER_API}${text}`);
const inherited = fc.constantFrom("constructor", "__proto__", "toString");
const oneOf = (known: string[]) =>
  fc.oneof(fc.constantFrom(...known), newer, inherited);
const reasons = fc.array(
  fc.record({
    code: oneOf(CODES),
    metric_key: fc.oneof(
      fc.constant(null),
      fc.constantFrom("water.ph", "water.temperature"),
    ),
    last_at: fc.oneof(
      fc.constant(null),
      fc.string(),
      fc
        .date({
          min: new Date("2020-01-01T00:00:00Z"),
          max: new Date("2100-01-01T00:00:00Z"),
          noInvalidDate: true,
        })
        .map((date) => date.toISOString()),
    ),
  }),
  { maxLength: 6 },
);
const assessments: fc.Arbitrary<DeviceHealth> = fc.record({
  state: oneOf(STATES),
  dimensions: fc.array(
    fc.record({
      dimension: oneOf(["connectivity", "components", "battery"]),
      status: oneOf(["ok", "inconclusive", "attention", "not_evaluated"]),
    }),
    { maxLength: 4 },
  ),
  reasons,
  components: fc.array(fc.record({ reasons }), { maxLength: 3 }),
});
const isOffline = (health: DeviceHealth) =>
  health.reasons.some((reason) => reason.code === "device_offline");
const isInService = (health: DeviceHealth) =>
  !health.reasons.some((reason) => LIFECYCLE.includes(reason.code));
const isReceiving = (health: DeviceHealth) =>
  health.dimensions.some(
    (item) => item.dimension === "connectivity" && item.status === "ok",
  );
const check = (rule: (text: string, health: DeviceHealth) => void) =>
  fc.assert(
    fc.property(assessments, (health) =>
      rule(describeDeviceHealth(health), health),
    ),
    { numRuns: 1000 },
  );
const assessment = (changes: Partial<DeviceHealth> = {}): DeviceHealth => ({
  state: "healthy",
  dimensions: [{ dimension: "connectivity", status: "ok" }],
  reasons: [],
  components: [],
  ...changes,
});
const reason = (
  code: string,
  last_at: string | null = null,
  metric_key: string | null = null,
) => ({
  code,
  metric_key,
  last_at,
});

describe("describeDeviceHealth", () => {
  it("always writes a text without raw codes or broken values", () => {
    check((text) => {
      expect(text).not.toBe("");
      expect(text).not.toMatch(/zz_|undefined|null|Invalid|NaN|function|_/);
    });
  });

  it("says that nothing is wrong only for a healthy device that reports", () => {
    check((text, health) => {
      expect(text.includes("Sem problemas detectados")).toBe(
        health.state === "healthy" && isReceiving(health) && !isOffline(health),
      );
    });
  });

  it("says offline exactly when the device has the offline reason", () => {
    check((text, health) => {
      expect(text.startsWith("Offline")).toBe(isOffline(health));
    });
  });

  it("says that an unknown or unrecognised state lacks evidence", () => {
    check((text, health) => {
      if (isOffline(health)) return;
      if (health.state !== "unknown" && STATES.includes(health.state)) return;
      expect(text).toMatch(/sem informações suficientes para avaliar/i);
      expect(text).not.toMatch(/online|offline|sem problemas/i);
    });
  });

  it("keeps every finding but those of the components of a device out of service", () => {
    check((text, health) => {
      if (isOffline(health) || health.state === "healthy") return;
      const components = isInService(health) ? health.components : [];
      const has = (code: string) =>
        [health, ...components].some((item) =>
          item.reasons.some((found) => found.code === code),
        );
      expect(text.includes("variações bruscas repetidas")).toBe(
        has("repeated_jumps"),
      );
      expect(text.includes("valores fora da faixa esperada")).toBe(
        has("values_out_of_range"),
      );
      expect(/par(ou|aram) de enviar/.test(text)).toBe(
        components.some((item) =>
          item.reasons.some((found) => found.code === "telemetry_lost"),
        ),
      );
    });
  });

  it("never speaks of certified accuracy", () => {
    check((text) => {
      expect(text).not.toMatch(
        /certific|precis|exat|acur|garant|confiáve|aferid|correto/i,
      );
    });
  });

  it("does not depend on the order of the evidence", () => {
    check((text, health) => {
      const single = (items: DeviceHealth["reasons"]) =>
        items.filter((item) => item.code !== "device_offline");
      const reversed = {
        ...health,
        dimensions: [...health.dimensions].reverse(),
        reasons: [...single(health.reasons)].reverse(),
        components: [...health.components].reverse(),
      };
      expect(describeDeviceHealth(reversed)).toBe(
        describeDeviceHealth({ ...health, reasons: single(health.reasons) }),
      );
      expect(text).toBe(describeDeviceHealth(health));
    });
  });

  it.each([
    [assessment(), "Online · Sem problemas detectados"],
    [
      assessment({
        components: [{ reasons: [reason("calibration_unknown")] }],
      }),
      "Online · Sem problemas detectados · Calibração sem registro",
    ],
    [
      assessment({
        state: "warning",
        reasons: [reason("component_warning")],
        components: [{ reasons: [reason("calibration_overdue")] }],
      }),
      "Online · Requer atenção · Calibração vencida",
    ],
    [
      assessment({
        state: "degraded",
        reasons: [reason("component_degraded")],
        components: [
          { reasons: [reason("telemetry_stale")] },
          { reasons: [reason("telemetry_stale")] },
        ],
      }),
      "Online · Com problema: 2 sensores com leituras atrasadas",
    ],
    [
      assessment({
        state: "unknown",
        dimensions: [{ dimension: "connectivity", status: "inconclusive" }],
        reasons: [reason("device_never_reported")],
      }),
      "Sem informações suficientes para avaliar: nenhuma leitura recebida até agora",
    ],
    [
      assessment({
        state: "unknown",
        reasons: [reason("component_unknown")],
        components: [{ reasons: [reason("evidence_unavailable")] }],
      }),
      "Dados recebidos, mas ainda sem informações suficientes para avaliar: histórico de leituras indisponível",
    ],
    [
      assessment({
        state: "unknown",
        reasons: [reason("component_unknown")],
        components: [
          { reasons: [reason("repeated_jumps", null, "water.ph")] },
          { reasons: [reason("no_readings")] },
        ],
      }),
      "Dados recebidos, mas ainda sem informações suficientes para avaliar: sensor sem leituras · Requer atenção: variações bruscas repetidas",
    ],
    [
      assessment({
        state: "degraded",
        reasons: [reason("component_degraded")],
        components: [
          { reasons: [] },
          { reasons: [reason("telemetry_lost"), reason("telemetry_stale")] },
        ],
      }),
      "Online · Com problema: 1 sensor parou de enviar leituras",
    ],
    [
      assessment({
        state: "degraded",
        reasons: [reason("component_degraded")],
        components: [
          { reasons: [reason("telemetry_stale", null, "water.ph")] },
        ],
      }),
      "Online · Com problema: 1 medida com leituras atrasadas",
    ],
    [
      assessment({
        state: "degraded",
        reasons: [reason("component_degraded")],
        components: [
          { reasons: [reason("telemetry_lost"), reason("telemetry_stale")] },
          { reasons: [reason("telemetry_stale")] },
        ],
      }),
      "Online · Com problema: 1 sensor parou de enviar leituras, 1 sensor com leituras atrasadas",
    ],
    [
      assessment({
        state: "degraded",
        reasons: [reason("component_degraded")],
        components: [
          {
            reasons: [
              reason("telemetry_stale", null, "water.ph"),
              reason("telemetry_stale", null, "water.temperature"),
            ],
          },
        ],
      }),
      "Online · Com problema: 2 medidas com leituras atrasadas",
    ],
    [
      assessment({
        state: "degraded",
        reasons: [reason("component_degraded")],
        components: [
          { reasons: [reason("telemetry_lost")] },
          { reasons: [reason("telemetry_lost")] },
        ],
      }),
      "Online · Com problema: 2 sensores pararam de enviar leituras",
    ],
    [
      assessment({ state: "failed", reasons: [reason("device_offline")] }),
      "Offline",
    ],
  ])("writes the text of case %#", (health, expected) => {
    expect(describeDeviceHealth(health)).toBe(expected);
  });

  it.each([
    ["device_provisioning", "dispositivo em ativação"],
    ["device_suspended", "dispositivo suspenso"],
    ["device_decommissioned", "dispositivo desativado"],
  ])("leaves out the lost sensor of a device with %s", (code, expected) => {
    const health = assessment({
      state: "unknown",
      dimensions: [{ dimension: "connectivity", status: "inconclusive" }],
      reasons: [reason(code)],
      components: [
        { reasons: [reason("telemetry_lost"), reason("repeated_jumps")] },
        { reasons: [reason("no_readings"), reason("calibration_overdue")] },
      ],
    });

    expect(describeDeviceHealth(health)).toBe(
      `Sem informações suficientes para avaliar: ${expected} · Calibração vencida`,
    );
  });

  it("says since when a device is offline", () => {
    const since = new Date(2026, 11, 26, 9, 5).toISOString();
    const health = assessment({
      state: "failed",
      dimensions: [{ dimension: "connectivity", status: "attention" }],
      reasons: [reason("device_offline", since)],
      components: [{ reasons: [reason("telemetry_lost", since)] }],
    });

    expect(describeDeviceHealth(health)).toBe(
      "Offline desde 26/12/2026, 09:05",
    );
  });
});
