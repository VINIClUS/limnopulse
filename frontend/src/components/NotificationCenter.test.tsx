import { render, screen, waitFor } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import type { ReactNode } from "react";
import fc from "fast-check";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
const { v2, provider, inbox, telegram, unread } = vi.hoisted(() => ({
  unread: { total: 0 },
  v2: vi.fn(),
  provider: vi.fn(),
  inbox: vi.fn(),
  telegram: vi.fn(),
}));
vi.mock("../lib/api", () => ({ v2 }));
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
const identity = {
  applicationIdentifier: "app_1",
  subscriberId: "sub_1",
  subscriberHash: "hash_1",
};
const session = {
  application_identifier: "app_1",
  subscriber_id: "sub_1",
  subscriber_hash: "hash_1",
};
beforeEach(() => {
  vi.clearAllMocks();
  inbox.mockReset();
  unread.total = 0;
  v2.mockResolvedValue(session);
});
afterEach(() => vi.restoreAllMocks());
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
it("passes the session identity to the provider, inbox and Telegram button", async () => {
  renderCenter();
  expect(
    await screen.findByRole("button", { name: "Conectar Telegram" }),
  ).toBeInTheDocument();
  expect(v2).toHaveBeenCalledWith(
    "/tenants/tnt_1/me/notification-session",
    expect.objectContaining({ method: "POST" }),
  );
  expect(provider.mock.lastCall![0]).toMatchObject(identity);
  expect(inbox.mock.lastCall![0]).toMatchObject(identity);
  expect(telegram.mock.lastCall![0]).toMatchObject({
    integrationIdentifier: "telegram",
    connectLabel: "Conectar Telegram",
    connectedLabel: "Telegram conectado",
  });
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
it("renders nothing when the session is unavailable", async () => {
  v2.mockRejectedValue(Object.assign(new Error("off"), { status: 503 }));
  const { client, container } = renderCenter();
  await waitFor(() =>
    expect(client.getQueryCache().getAll()[0].state.status).toBe("error"),
  );
  expect(container.innerHTML).toBe("<p>painel</p>");
  expect(v2).toHaveBeenCalledTimes(1);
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
