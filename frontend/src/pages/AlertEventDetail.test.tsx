import { render, screen } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { MemoryRouter, Route, Routes } from "react-router";
import { beforeEach, describe, expect, it, vi } from "vitest";
const api = vi.hoisted(() => vi.fn());
vi.mock("../lib/api", () => ({ api }));
import { AlertEventDetail } from "./AlertEventDetail";
beforeEach(() => vi.clearAllMocks());
function renderDetail() {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={["/tenants/tnt_1/alert-events/a1"]}>
        <Routes>
          <Route
            path="/tenants/:tenantId/alert-events/:eventId"
            element={<AlertEventDetail />}
          />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}
describe("AlertEventDetail", () => {
  it.each([
    ["forbidden", "Você não tem permissão para acessar estes dados."],
    ["missing", "Alerta não encontrado."],
  ])("renders %s error state", async (_name, message) => {
    api.mockRejectedValueOnce(new Error(message));
    renderDetail();
    expect(await screen.findByRole("alert")).toHaveTextContent(message);
  });
  it("shows the asset, component and metric_key of the event", async () => {
    api.mockResolvedValueOnce({
      event_id: "a1",
      rule_name: "Oxigênio baixo",
      asset_id: "ast_1",
      component_id: "cmp_1",
      metric_key: "water.dissolved_oxygen",
      status: "open",
      severity: "critical",
    });
    renderDetail();
    expect(
      await screen.findByRole("heading", { name: "Oxigênio baixo" }),
    ).toBeInTheDocument();
    expect(api).toHaveBeenCalledWith(
      "/tenants/tnt_1/alert-events/a1",
      expect.anything(),
    );
    expect(screen.getByText("Oxigênio dissolvido")).toBeInTheDocument();
    expect(screen.getByText("ast_1")).toBeInTheDocument();
    expect(screen.getByText("cmp_1")).toBeInTheDocument();
    expect(screen.getByText("critical")).toBeInTheDocument();
  });
  it("falls back to the raw metric_key and a missing component", async () => {
    api.mockResolvedValueOnce({
      event_id: "a1",
      asset_id: "ast_1",
      component_id: null,
      metric_key: "water.salinity",
      status: "acknowledged",
    });
    renderDetail();
    expect(await screen.findByText("water.salinity")).toBeInTheDocument();
    const component = screen.getByText("Componente").nextElementSibling;
    expect(component).toHaveTextContent("—");
  });
});
