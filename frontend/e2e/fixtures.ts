import type { Page } from "@playwright/test";
const fixedTime = new Date("2026-09-19T20:30:00-03:00");
const tenants = [
  {
    tenant_id: "tnt_1",
    name: "Fazenda Santana",
    city: "Panorama - SP",
    version: 1,
    status: "active",
  },
  {
    tenant_id: "tnt_2",
    name: "Fazenda Boa Esperança",
    city: "Ilha Solteira - SP",
    version: 1,
    status: "active",
  },
];
const ponds = Array.from({ length: 4 }, (_, i) => ({
  tenant_id: "tnt_1",
  pond_id: `pond_${i + 1}`,
  asset_id: `ast_${i + 1}`,
  name: `Viveiro 0${i + 1}`,
  status: "active",
  version: 1,
}));
export async function visualSession(page: Page) {
  await page.addInitScript(() => {
    sessionStorage.setItem("limnopulse:dev-user", "vinicius@example.com");
    localStorage.setItem("limnopulse:remember", "false");
  });
}
const otherPond = {
  ...ponds[0],
  tenant_id: "tnt_2",
  pond_id: "pond_other",
  asset_id: "ast_other",
  name: "Lago Sul",
};
const latestValues = {
  "water.dissolved_oxygen": [6.8, 5.9, 6.4, 4.8],
  "water.ph": [7.4, 7.1, 7.3, 6.9],
  "water.temperature": [27.8, 28.3, 28.1, 29],
};
const units = {
  "water.dissolved_oxygen": "mg/L",
  "water.ph": "pH",
  "water.temperature": "degC",
};
const summarySeries = (i: number) => ({
  "water.dissolved_oxygen":
    3.5 + i * 0.035 + Math.sin(i * 0.22) * 0.8 + Math.sin(i * 1.4) * 0.17,
  "water.ph": 7.1 + Math.sin(i * 0.2) * 0.3,
  "water.temperature": 27.8 + Math.sin(i * 0.2) * 1.1,
});
export async function visualApi(page: Page) {
  await page.clock.setFixedTime(fixedTime);
  const handler: Parameters<Page["route"]>[1] = async (route) => {
    const url = new URL(route.request().url()),
      path = url.pathname;
    let data: unknown = {};
    if (path === "/v1/tenants") data = { items: tenants };
    else if (path.endsWith("/ponds"))
      data = { items: path.includes("tnt_2") ? [otherPond] : ponds };
    else if (path.endsWith("/devices"))
      data = {
        items: Array.from({ length: 12 }, (_, i) => ({
          device_id: `dev_${i}`,
          default_component_id: `cmp_${i}`,
          pond_id: ponds[i % 4].pond_id,
          name: `Sensor ${i + 1}`,
          status: "active",
        })),
      };
    else if (path.includes("/alert-events/active"))
      data = {
        items: [
          {
            event_id: "alert_1",
            asset_id: "ast_4",
            component_id: "cmp_3",
            status: "open",
            severity: "warning",
            metric_key: "water.dissolved_oxygen",
          },
          {
            event_id: "alert_2",
            asset_id: "ast_4",
            component_id: "cmp_7",
            status: "acknowledged",
            severity: "critical",
            metric_key: "water.ph",
          },
        ],
        has_more: false,
      };
    else if (/^\/v2\/tenants\/[^/]+\/observations\/latest$/.test(path)) {
      const assetId = url.searchParams.get("asset_id");
      const i =
        assetId === otherPond.asset_id
          ? 0
          : ponds.findIndex((pond) => pond.asset_id === assetId);
      data = {
        items:
          i < 0
            ? []
            : Object.entries(latestValues).map(([metricKey, values]) => ({
                event_id: `obs_${assetId}_${metricKey}`,
                observed_at: fixedTime.toISOString(),
                metric_key: metricKey,
                value: values[i],
                unit: units[metricKey as keyof typeof units],
                asset_id: assetId,
                component_id: `cmp_${i}`,
                quality: { state: "valid", flags: [], provenance: [] },
              })),
      };
    } else if (/^\/v2\/tenants\/[^/]+\/observations\/summary$/.test(path)) {
      const period = url.searchParams.get("period") || "24h";
      const interval = period === "24h" ? 300000 : 3600000;
      data = {
        asset_id: url.searchParams.get("asset_id"),
        period,
        interval: period === "24h" ? "5m" : "1h",
        series: Array.from({ length: 80 }, (_, i) =>
          Object.entries(summarySeries(i)).map(([metricKey, mean]) => ({
            observed_at: new Date(
              +fixedTime - (79 - i) * interval,
            ).toISOString(),
            metric_key: metricKey,
            mean,
          })),
        ).flat(),
        statistics: {
          "water.dissolved_oxygen": {
            unit: "mg/L",
            mean: 6.1,
            min: 4.8,
            max: 7.9,
            count: 12960,
          },
          "water.ph": {
            unit: "pH",
            mean: 7.3,
            min: 6.9,
            max: 7.7,
            count: 12960,
          },
          "water.temperature": {
            unit: "degC",
            mean: 28.1,
            min: 26.4,
            max: 29.3,
            count: 12960,
          },
        },
      };
    } else if (path.endsWith("/me/notification-session"))
      return route.fulfill({
        status: 503,
        json: { detail: "notifications disabled" },
      });
    else if (path === "/v1/leads")
      data = { lead_id: "lead_visual", status: "received" };
    else
      return route.fulfill({
        status: 404,
        json: { detail: "fixture not configured" },
      });
    await route.fulfill({ json: data });
  };
  await page.route("**/v1/**", handler);
  await page.route("**/v2/**", handler);
}
