import { Component, lazy, Suspense, type ReactNode } from "react";
import { useQuery } from "@tanstack/react-query";
import { v2, type NotificationSession } from "../lib/api";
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
    queryFn: ({ signal }) =>
      v2<NotificationSession>(`/tenants/${tenantId}/me/notification-session`, {
        method: "POST",
        signal,
      }),
    retry: false,
    staleTime: Infinity,
    gcTime: 0,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
  });
  if (!session.isSuccess) return null;
  return (
    <SilentBoundary>
      <Suspense fallback={null}>
        <NotificationInbox session={session.data} />
      </Suspense>
    </SilentBoundary>
  );
}
