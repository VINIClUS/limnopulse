import {
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter } from "react-router";
import type { ReactNode } from "react";
import { beforeEach, expect, it, vi } from "vitest";
const { api, v2, createNotificationSession, providers } = vi.hoisted(() => ({
  api: vi.fn(),
  v2: vi.fn(),
  createNotificationSession: vi.fn(),
  providers: [] as { initialToken: string; getToken: () => Promise<string> }[],
}));
vi.mock("../lib/api", () => ({
  api,
  v2,
  createNotificationSession,
  isAccessDenied: () => false,
}));
vi.mock("@novu/react", async () => {
  const { useState } = await import("react");
  return {
    NovuProvider: (props: {
      initialToken: string;
      getToken: () => Promise<string>;
      children: ReactNode;
    }) => {
      const [mounted] = useState(() => {
        providers.push(props);
        return props.initialToken;
      });
      return (
        <>
          <button>Notificações de {mounted}</button>
          {props.children}
        </>
      );
    },
    Inbox: () => null,
    TelegramConnectButton: () => null,
  };
});
vi.mock("../lib/session", () => ({
  useSession: () => ({
    user: { id: "user-1", email: "owner@example.com" },
    exit: vi.fn(),
  }),
}));
import { Dashboard } from "./Dashboard";
const metricKeys =
  "metric_key=water.dissolved_oxygen&metric_key=water.ph&metric_key=water.temperature";
const latestPath = (assetId: string) =>
  `/tenants/tnt_1/observations/latest?asset_id=${assetId}&${metricKeys}`;
const summaryPath = (assetId: string, period: string) =>
  `/tenants/tnt_1/observations/summary?asset_id=${assetId}&${metricKeys}&period=${period}`;
const sessionPosts = (tenantId: string) =>
  createNotificationSession.mock.calls.filter(([id]) => id === tenantId).length;
const minutesAgo = (minutes: number) =>
  new Date(Date.now() - minutes * 60000).toISOString();
const observation = (
  assetId: string,
  componentId: string,
  metricKey: string,
  value: number,
  observedAt: string,
) => ({
  event_id: `obs_${assetId}_${componentId}_${metricKey}`,
  observed_at: observedAt,
  metric_key: metricKey,
  value,
  unit: "",
  asset_id: assetId,
  component_id: componentId,
  quality: { state: "valid", flags: [], provenance: [] },
});
beforeEach(() => {
  vi.clearAllMocks();
  providers.length = 0;
  createNotificationSession.mockImplementation((tenantId: string) =>
    Promise.resolve({
      application_identifier: "app_1",
      token: `token_${tenantId}`,
      expires_at: "2026-12-23T12:15:00Z",
    }),
  );
  api.mockImplementation((path: string) => {
    if (path === "/tenants")
      return Promise.resolve({
        items: [
          {
            tenant_id: "tnt_1",
            name: "Operação 1",
            city: null,
            version: 1,
            status: "active",
          },
          {
            tenant_id: "tnt_2",
            name: "Operação 2",
            city: null,
            version: 1,
            status: "active",
          },
        ],
      });
    if (
      path === "/tenants/tnt_2/ponds" ||
      path === "/tenants/tnt_2/devices" ||
      path === "/tenants/tnt_2/alert-events/active?limit=100"
    )
      return Promise.resolve({ items: [], has_more: false });
    if (path === "/tenants/tnt_1/ponds")
      return Promise.resolve({
        items: [
          {
            pond_id: "pond_1",
            asset_id: "ast_1",
            tenant_id: "tnt_1",
            name: "Viveiro 1",
            status: "active",
            version: 1,
          },
          {
            pond_id: "pond_2",
            asset_id: "ast_2",
            tenant_id: "tnt_1",
            name: "Viveiro 2",
            status: "active",
            version: 1,
          },
        ],
      });
    if (path === "/tenants/tnt_1/devices")
      return Promise.resolve({ items: [] });
    if (path === "/tenants/tnt_1/alert-events/active?limit=100")
      return Promise.resolve({
        items: [
          {
            event_id: "alert_1",
            asset_id: "ast_1",
            component_id: "cmp_1",
            status: "open",
            metric_key: "water.ph",
          },
          {
            event_id: "alert_2",
            asset_id: "ast_9",
            component_id: null,
            status: "acknowledged",
            metric_key: "water.dissolved_oxygen",
          },
        ],
        has_more: true,
      });
    throw new Error(`unexpected v1 path: ${path}`);
  });
  v2.mockImplementation((path: string) => {
    if (path === latestPath("ast_1"))
      return Promise.resolve({
        items: [
          observation(
            "ast_1",
            "cmp_1",
            "water.dissolved_oxygen",
            4.2,
            minutesAgo(9),
          ),
          observation(
            "ast_1",
            "cmp_2",
            "water.dissolved_oxygen",
            5.6,
            minutesAgo(2),
          ),
          observation("ast_1", "cmp_1", "water.ph", 7.1, minutesAgo(2)),
          observation("ast_1", "cmp_1", "water.temperature", 26, minutesAgo(2)),
        ],
      });
    if (path === latestPath("ast_2"))
      return Promise.resolve({
        items: [
          observation(
            "ast_2",
            "cmp_3",
            "water.dissolved_oxygen",
            3.3,
            minutesAgo(1),
          ),
        ],
      });
    if (path.startsWith("/tenants/tnt_1/observations/summary?asset_id=ast_1&"))
      return Promise.resolve({
        asset_id: "ast_1",
        period: "24h",
        interval: "5m",
        series: [
          {
            observed_at: minutesAgo(5),
            metric_key: "water.dissolved_oxygen",
            mean: 4.9,
          },
          { observed_at: minutesAgo(5), metric_key: "water.ph", mean: 7.1 },
        ],
        statistics: {
          "water.dissolved_oxygen": {
            unit: "mg/L",
            count: 7,
            mean: 4.9,
            min: 3.8,
            max: 6.3,
          },
          "water.ph": { unit: "pH", count: 3, mean: 7.1, min: 7, max: 7.2 },
          "water.temperature": {
            unit: "degC",
            count: 0,
            mean: null,
            min: null,
            max: null,
          },
        },
      });
    throw new Error(`unexpected v2 path: ${path}`);
  });
});
function renderDashboard() {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter>
        <Dashboard onContact={() => {}} />
      </MemoryRouter>
    </QueryClientProvider>,
  );
  return queryClient;
}
it("polls bounded active-alert view and marks truncated counts", async () => {
  renderDashboard();
  await waitFor(() =>
    expect(
      api.mock.calls.some(
        ([path]) => path === "/tenants/tnt_1/alert-events/active?limit=100",
      ),
    ).toBe(true),
  );
  expect(
    await screen.findByText(/Exibindo os 100 alertas mais recentes/),
  ).toBeInTheDocument();
  expect(screen.getAllByText("2+").length).toBeGreaterThan(0);
  expect(
    api.mock.calls.some(([path]) => path === "/tenants/tnt_1/alert-events"),
  ).toBe(false);
});
it("reads the latest observations of every pond asset from /v2 only", async () => {
  renderDashboard();
  await waitFor(() => {
    expect(v2).toHaveBeenCalledWith(latestPath("ast_1"), expect.anything());
    expect(v2).toHaveBeenCalledWith(latestPath("ast_2"), expect.anything());
  });
  expect(api.mock.calls.some(([path]) => /metrics|readings/.test(path))).toBe(
    false,
  );
  const rows = await screen.findAllByRole("row");
  const first = rows.find((row) => within(row).queryByText("Viveiro 1"))!;
  await waitFor(() => expect(first).toHaveTextContent("5,6"));
  expect(first).toHaveTextContent("7,1");
  expect(first).toHaveTextContent("26,0");
  const second = rows.find((row) => within(row).queryByText("Viveiro 2"))!;
  await waitFor(() => expect(second).toHaveTextContent("3,3"));
});
it("shows the summary statistics of the selected metric and asset", async () => {
  renderDashboard();
  await waitFor(() =>
    expect(v2).toHaveBeenCalledWith(
      summaryPath("ast_1", "24h"),
      expect.anything(),
    ),
  );
  const summary = await screen.findByText("Média");
  const panel = summary.closest(".metric-summary") as HTMLElement;
  await waitFor(() => expect(panel).toHaveTextContent("4,9"));
  expect(panel).toHaveTextContent("3,8");
  expect(panel).toHaveTextContent("6,3");
  expect(panel).toHaveTextContent("5,6");
  expect(
    screen.getByRole("img", { name: /Oxigênio dissolvido: 1 pontos/ }),
  ).toBeInTheDocument();
  fireEvent.click(screen.getByRole("tab", { name: /Temperatura/ }));
  expect(
    await screen.findByText("Sem telemetria neste período."),
  ).toBeInTheDocument();
});
it("judges the freshness of the selected metric by its own reading", async () => {
  const fallback = v2.getMockImplementation()!;
  v2.mockImplementation((path: string) => {
    if (path === latestPath("ast_1"))
      return Promise.resolve({
        items: [
          observation(
            "ast_1",
            "cmp_1",
            "water.dissolved_oxygen",
            4.2,
            minutesAgo(20),
          ),
          observation("ast_1", "cmp_1", "water.ph", 7.1, minutesAgo(2)),
          observation("ast_1", "cmp_1", "water.temperature", 26, minutesAgo(2)),
        ],
      });
    return fallback(path);
  });
  renderDashboard();
  const summary = await screen.findByText("Último valor");
  const panel = summary.closest(".metric-summary") as HTMLElement;
  const badge = () => panel.querySelector(".badge") as HTMLElement;
  await waitFor(() => expect(panel).toHaveTextContent("4,2"));
  expect(badge()).toHaveTextContent("Leitura antiga");
  expect(badge()).toHaveClass("warning");
  fireEvent.click(screen.getByRole("tab", { name: /Temperatura/ }));
  await waitFor(() => expect(panel).toHaveTextContent("26,0"));
  expect(badge()).not.toHaveTextContent("Leitura antiga");
  expect(badge()).not.toHaveClass("warning");
});
it("matches alerts to ponds by asset_id and names their metric_key", async () => {
  renderDashboard();
  expect(
    await screen.findByText("Viveiro 1 · pH · Em aberto"),
  ).toBeInTheDocument();
  expect(
    screen.getByText("ast_9 · Oxigênio dissolvido · Reconhecido"),
  ).toBeInTheDocument();
  const rows = screen.getAllByRole("row");
  const badge = (name: string) =>
    rows
      .find((row) => within(row).queryByText(name))!
      .querySelector(".badge") as HTMLElement;
  expect(badge("Viveiro 1")).toHaveTextContent(/^1$/);
  expect(badge("Viveiro 1")).toHaveClass("warning");
  expect(badge("Viveiro 2")).toHaveTextContent(/^Nenhum$/);
  expect(
    await screen.findByText(/1 alerta\(s\) requerem acompanhamento/),
  ).toBeInTheDocument();
});
it("uses period-specific summary refresh intervals", async () => {
  const queryClient = renderDashboard();
  const period = await screen.findByRole("combobox", { name: "Período" });
  for (const [selectedPeriod, interval] of [
    ["24h", 60000],
    ["7d", 60000],
    ["30d", 5 * 60000],
  ] as const) {
    fireEvent.change(period, { target: { value: selectedPeriod } });
    await waitFor(() =>
      expect(v2).toHaveBeenCalledWith(
        summaryPath("ast_1", selectedPeriod),
        expect.anything(),
      ),
    );
    const query = queryClient.getQueryCache().find({
      queryKey: ["summary", "tnt_1", "ast_1", selectedPeriod],
    });
    const options = query?.options as { refetchInterval?: number } | undefined;
    expect(options?.refetchInterval).toBe(interval);
  }
});
it("creates a new notification session on every tenant switch", async () => {
  localStorage.clear();
  renderDashboard();
  const open = (tenantId: string) =>
    screen.findByRole("button", { name: `Notificações de token_${tenantId}` });
  await open("tnt_1");
  expect(sessionPosts("tnt_1")).toBe(1);
  const select = screen.getByRole("combobox", { name: "Propriedade" });
  fireEvent.change(select, { target: { value: "tnt_2" } });
  await open("tnt_2");
  expect(sessionPosts("tnt_2")).toBe(1);
  fireEvent.change(select, { target: { value: "tnt_1" } });
  await open("tnt_1");
  expect(sessionPosts("tnt_1")).toBe(2);
  expect(providers.map((provider) => provider.initialToken)).toEqual([
    "token_tnt_1",
    "token_tnt_2",
    "token_tnt_1",
  ]);
  createNotificationSession.mockClear();
  await providers[1].getToken();
  expect(createNotificationSession.mock.calls).toEqual([["tnt_2"]]);
  localStorage.clear();
});
it("keeps the dashboard working when the notification session fails", async () => {
  createNotificationSession.mockRejectedValue(new Error("unavailable"));
  renderDashboard();
  expect(
    await screen.findByText("Viveiro 1 · pH · Em aberto"),
  ).toBeInTheDocument();
  await waitFor(() => expect(sessionPosts("tnt_1")).toBe(1));
  expect(screen.queryByRole("button", { name: /Notificações/ })).toBeNull();
  expect(screen.getByRole("button", { name: "Sair" })).toBeInTheDocument();
});
