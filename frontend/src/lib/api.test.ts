import { vi, it, expect, beforeEach } from "vitest";
const auth = vi.hoisted(() => ({
  accessToken: vi.fn(),
  currentUser: vi.fn(),
  devAuthEnabled: () => false,
}));
vi.mock("./auth", () => auth);
import { api, getDeviceHealth, v2 } from "./api";
beforeEach(() => vi.clearAllMocks());
it("preserves the session when token refresh has a network failure", async () => {
  auth.accessToken.mockRejectedValue(
    Object.assign(new Error("Network unavailable"), { name: "NetworkError" }),
  );
  const expired = vi.fn();
  window.addEventListener("session-expired", expired);
  await expect(api("/tenants")).rejects.toMatchObject({ status: 503 });
  expect(expired).not.toHaveBeenCalled();
  window.removeEventListener("session-expired", expired);
});
it("expires a definitively unauthenticated session", async () => {
  auth.accessToken.mockRejectedValue(
    Object.assign(new Error("missing"), {
      name: "UserUnAuthenticatedException",
    }),
  );
  const expired = vi.fn();
  window.addEventListener("session-expired", expired);
  await expect(api("/tenants")).rejects.toMatchObject({ status: 401 });
  expect(expired).toHaveBeenCalledOnce();
  window.removeEventListener("session-expired", expired);
});
it("retries a 401 once with a renewed access token", async () => {
  auth.accessToken.mockResolvedValueOnce("old").mockResolvedValueOnce("new");
  const fetcher = vi
    .spyOn(globalThis, "fetch")
    .mockResolvedValueOnce(new Response("{}", { status: 401 }))
    .mockResolvedValueOnce(new Response('{"items":[]}', { status: 200 }));
  await expect(api("/tenants")).resolves.toEqual({ items: [] });
  expect(auth.accessToken).toHaveBeenLastCalledWith(true);
  expect(
    (fetcher.mock.calls[1][1]?.headers as Headers).get("Authorization"),
  ).toBe("Bearer new");
  fetcher.mockRestore();
});
it("sends v2 requests to the /v2 base with the same authentication", async () => {
  auth.accessToken.mockResolvedValueOnce("old").mockResolvedValueOnce("new");
  const fetcher = vi
    .spyOn(globalThis, "fetch")
    .mockResolvedValueOnce(new Response("{}", { status: 401 }))
    .mockResolvedValueOnce(new Response('{"items":[]}', { status: 200 }));
  const path = "/tenants/tnt_1/observations/latest?asset_id=ast_1";
  await expect(v2(path)).resolves.toEqual({ items: [] });
  expect(fetcher.mock.calls.map(([url]) => url)).toEqual([
    `/v2${path}`,
    `/v2${path}`,
  ]);
  expect(
    (fetcher.mock.calls[1][1]?.headers as Headers).get("Authorization"),
  ).toBe("Bearer new");
  fetcher.mockRestore();
});
it("maps v2 errors like v1 errors", async () => {
  auth.accessToken.mockResolvedValue("token");
  const fetcher = vi
    .spyOn(globalThis, "fetch")
    .mockResolvedValueOnce(new Response("{}", { status: 503 }));
  await expect(v2("/tenants/tnt_1/observations/summary")).rejects.toMatchObject(
    { status: 503 },
  );
  fetcher.mockRestore();
});
it("reads the health of one device from /v2 and passes the signal on", async () => {
  auth.accessToken.mockResolvedValue("token");
  const health = {
    state: "healthy",
    dimensions: [],
    reasons: [],
    components: [],
  };
  const fetcher = vi
    .spyOn(globalThis, "fetch")
    .mockResolvedValueOnce(new Response(JSON.stringify(health)));
  const { signal } = new AbortController();
  await expect(getDeviceHealth("tnt_1", "dev_1", signal)).resolves.toEqual(
    health,
  );
  expect(fetcher).toHaveBeenCalledOnce();
  expect(fetcher).toHaveBeenCalledWith(
    "/v2/tenants/tnt_1/devices/dev_1/health",
    expect.objectContaining({ signal }),
  );
  fetcher.mockRestore();
});
