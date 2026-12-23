import { act, render, screen, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { ReactNode } from "react";
import fc from "fast-check";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
const { fetchMock, provider, inbox, telegram, unread } = vi.hoisted(() => ({
  unread: { total: 0 },
  fetchMock: vi.fn(),
  provider: vi.fn(),
  inbox: vi.fn(),
  telegram: vi.fn(),
}));
vi.mock("../lib/auth", () => ({
  devAuthEnabled: () => false,
  currentUser: vi.fn(),
  accessToken: () => Promise.resolve("cognito-token"),
}));
vi.mock("@novu/react", () => ({
  NovuProvider: (props: { children: ReactNode }) => {
    provider(props);
    return <div>{props.children}</div>;
  },
  Inbox: (props: {
    renderBell: (unreadCount: { total: number }) => ReactNode;
  }) => {
    inbox(props);
    return <button>{props.renderBell({ total: unread.total })}</button>;
  },
  TelegramConnectButton: (props: object) => {
    telegram(props);
    return <button>Conectar Telegram</button>;
  },
}));
import { NotificationCenter } from "./NotificationCenter";
const reply = (status: number, token = "token_1") =>
  Promise.resolve(
    new Response(
      JSON.stringify({
        application_identifier: "app_1",
        token,
        expires_at: "2026-12-23T12:15:00Z",
      }),
      { status },
    ),
  );
const identityProps = [
  "applicationIdentifier",
  "subscriber",
  "subscriberId",
  "subscriberHash",
  "getToken",
  "initialToken",
];
async function mountedGetToken() {
  renderCenter();
  await waitFor(() => expect(provider).toHaveBeenCalled());
  fetchMock.mockClear();
  return provider.mock.lastCall![0].getToken as () => Promise<string | null>;
}
beforeEach(() => {
  vi.clearAllMocks();
  inbox.mockReset();
  unread.total = 0;
  fetchMock.mockImplementation(() => reply(200));
  vi.stubGlobal("fetch", fetchMock);
});
afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});
function renderCenter() {
  const client = new QueryClient();
  const view = render(
    <QueryClientProvider client={client}>
      <p>painel</p>
      <NotificationCenter userId="user-1" tenantId="tnt_1" />
    </QueryClientProvider>,
  );
  return { client, ...view };
}
it("signs the SDK in with the session token and no subscriber identity", async () => {
  renderCenter();
  expect(
    await screen.findByRole("button", { name: "Conectar Telegram" }),
  ).toBeInTheDocument();
  expect(fetchMock).toHaveBeenCalledTimes(1);
  const [url, options] = fetchMock.mock.lastCall!;
  expect(url).toBe("/v2/tenants/tnt_1/me/notification-session");
  expect(options.method).toBe("POST");
  expect(options.body).toBeUndefined();
  expect(options.headers.get("Authorization")).toBe("Bearer cognito-token");
  const props = provider.mock.lastCall![0];
  expect(props).toMatchObject({
    applicationIdentifier: "app_1",
    initialToken: "token_1",
    getToken: expect.any(Function),
  });
  for (const name of ["subscriber", "subscriberId", "subscriberHash"])
    expect(props).not.toHaveProperty(name);
  for (const name of identityProps) {
    expect(inbox.mock.lastCall![0]).not.toHaveProperty(name);
    expect(telegram.mock.lastCall![0]).not.toHaveProperty(name);
  }
  expect(telegram.mock.lastCall![0]).toMatchObject({
    integrationIdentifier: "telegram",
    connectLabel: "Conectar Telegram",
    connectedLabel: "Telegram conectado",
  });
});
it("mints a fresh token for the tenant on every getToken call", async () => {
  const getToken = await mountedGetToken();
  fetchMock.mockImplementationOnce(() => reply(200, "token_2"));
  await expect(getToken()).resolves.toBe("token_2");
  fetchMock.mockImplementationOnce(() => reply(200, "token_3"));
  await expect(getToken()).resolves.toBe("token_3");
  expect(fetchMock.mock.calls.map(([url]) => url)).toEqual([
    "/v2/tenants/tnt_1/me/notification-session",
    "/v2/tenants/tnt_1/me/notification-session",
  ]);
  expect(provider.mock.lastCall![0].getToken).toBe(getToken);
});
it.each([401, 403])("signs the SDK out on %i", async (status) => {
  const getToken = await mountedGetToken();
  fetchMock.mockImplementation(() => reply(status));
  await expect(getToken()).resolves.toBeNull();
});
it("reports an outage to the SDK on 503 and on network errors", async () => {
  const getToken = await mountedGetToken();
  fetchMock.mockImplementationOnce(() => reply(503));
  await expect(getToken()).rejects.toMatchObject({ status: 503 });
  fetchMock.mockImplementationOnce(() =>
    Promise.reject(new TypeError("network")),
  );
  await expect(getToken()).rejects.toThrow("network");
});
it.each([
  [0, "Notificações", null],
  [1, "Notificações, 1 não lida", "1"],
  [3, "Notificações, 3 não lidas", "3"],
])("names the bell with %i unread", async (total, name, badge) => {
  unread.total = total;
  renderCenter();
  const bell = await screen.findByRole("button", { name });
  expect(bell.querySelector("svg")).toHaveAttribute("aria-hidden", "true");
  expect(bell.querySelector(".notification-badge")?.textContent ?? null).toBe(
    badge,
  );
});
const settle = (milliseconds: number) =>
  act(() => vi.advanceTimersByTimeAsync(milliseconds));
it("shows the bell after a transient failure on mount", async () => {
  vi.useFakeTimers();
  fetchMock
    .mockImplementationOnce(() => reply(503))
    .mockImplementationOnce(() => Promise.reject(new TypeError("network")));
  const { container } = renderCenter();
  await settle(0);
  expect(container.innerHTML).toBe("<p>painel</p>");
  await settle(5000);
  vi.useRealTimers();
  expect(
    await screen.findByRole("button", { name: "Notificações" }),
  ).toBeInTheDocument();
  expect(fetchMock).toHaveBeenCalledTimes(3);
});
it("backs off, then keeps checking at a low rate until the session recovers", async () => {
  vi.useFakeTimers();
  fetchMock.mockImplementation(() => reply(503));
  const { container } = renderCenter();
  await settle(60000);
  expect(container.innerHTML).toBe("<p>painel</p>");
  expect(fetchMock).toHaveBeenCalledTimes(4);
  fetchMock.mockImplementation(() => reply(200));
  await settle(5 * 60000);
  expect(fetchMock).toHaveBeenCalledTimes(5);
  await settle(60 * 60000);
  expect(fetchMock).toHaveBeenCalledTimes(5);
  vi.useRealTimers();
  expect(
    await screen.findByRole("button", { name: "Notificações" }),
  ).toBeInTheDocument();
});
it("never retries a denied session", async () => {
  vi.useFakeTimers();
  fetchMock.mockImplementation(() => reply(403));
  const { container } = renderCenter();
  await settle(60 * 60000);
  expect(container.innerHTML).toBe("<p>painel</p>");
  expect(fetchMock).toHaveBeenCalledTimes(1);
});
it("only refreshes the bearer once on 401 and then stops", async () => {
  vi.useFakeTimers();
  fetchMock.mockImplementation(() => reply(401));
  renderCenter();
  await settle(60 * 60000);
  expect(fetchMock).toHaveBeenCalledTimes(2);
});
it("keeps siblings rendered when the SDK throws", async () => {
  vi.spyOn(console, "error").mockImplementation(() => {});
  inbox.mockImplementation(() => {
    throw new Error("sdk");
  });
  const { container } = renderCenter();
  await waitFor(() => expect(inbox).toHaveBeenCalled());
  await waitFor(() => expect(container.innerHTML).toBe("<p>painel</p>"));
});
it("localizes the inbox in pt-BR with correct plurals", async () => {
  renderCenter();
  await waitFor(() => expect(inbox).toHaveBeenCalled());
  const { localization } = inbox.mock.lastCall![0];
  expect(localization.locale).toBe("pt-BR");
  const fresh = localization["notifications.newNotifications"];
  expect(fresh({ notificationCount: 1 })).toBe("1 nova notificação");
  expect(fresh({ notificationCount: 3 })).toBe("3 novas notificações");
  expect(fresh({ notificationCount: 100 })).toBe("99+ novas notificações");
  const limit = localization["snooze.datePicker.exceedingLimitTooltip"];
  expect(limit({ days: 1 })).toContain("24 horas");
  expect(limit({ days: 3 })).toContain("3 dias");
  fc.assert(
    fc.property(fc.integer({ min: 2, max: 100000 }), (notificationCount) => {
      expect(fresh({ notificationCount })).toBe(
        `${notificationCount > 99 ? "99+" : notificationCount} novas notificações`,
      );
    }),
  );
});
