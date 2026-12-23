import { Component, lazy, Suspense, type ReactNode } from "react";
import { useQuery } from "@tanstack/react-query";
import { createNotificationSession, isAccessDenied } from "../lib/api";
const maxRetries = 3;
const recoveryInterval = 5 * 60000;
const NotificationInbox = lazy(() => import("./NotificationInbox"));
class SilentBoundary extends Component<
  { children: ReactNode },
  { failed: boolean }
> {
  state = { failed: false };
  static getDerivedStateFromError() {
    return { failed: true };
  }
  render() {
    return this.state.failed ? null : this.props.children;
  }
}
export function NotificationCenter({
  userId,
  tenantId,
}: {
  userId: string;
  tenantId: string;
}) {
  const session = useQuery({
    queryKey: ["notification-session", userId, tenantId],
    queryFn: ({ signal }) => createNotificationSession(tenantId, signal),
    retry: (failures, error) => failures < maxRetries && !isAccessDenied(error),
    retryDelay: (failures) => 1000 * 2 ** failures,
    refetchInterval: ({ state }) =>
      state.status === "error" && !isAccessDenied(state.error)
        ? recoveryInterval
        : false,
    staleTime: Infinity,
    gcTime: 0,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
  });
  if (!session.isSuccess) return null;
  return (
    <SilentBoundary>
      <Suspense fallback={null}>
        <NotificationInbox tenantId={tenantId} session={session.data} />
      </Suspense>
    </SilentBoundary>
  );
}
