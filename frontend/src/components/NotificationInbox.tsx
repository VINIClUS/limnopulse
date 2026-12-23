import {
  Inbox,
  NovuProvider,
  TelegramConnectButton,
  type InboxLocalization,
} from "@novu/react";
import { Bell } from "lucide-react";
import { useCallback } from "react";
import {
  ApiError,
  createNotificationSession,
  type NotificationSession,
} from "../lib/api";
const appearance = { variables: { colorPrimary: "#078552" } };
const inboxAppearance = {
  ...appearance,
  elements: { popoverContent: "notification-popover" },
};
const telegramAppearance = {
  ...appearance,
  elements: { channelConnectButtonLabel: "notification-telegram-label" },
};
const localization = {
  locale: "pt-BR",
  "signInFailed.notice": "Não foi possível carregar agora.",
  "signInFailed.retry": "Tentar novamente",
  "subscriberTokenRequired.title": "Token de assinante obrigatório",
  "subscriberTokenRequired.description":
    "Este ambiente aceita apenas tokens de assinante assinados.",
  "subscriberTokenRequired.link": "Configurar rota de token",
  "inbox.filters.dropdownOptions.unread": "Somente não lidas",
  "inbox.filters.dropdownOptions.default": "Não lidas e lidas",
  "inbox.filters.dropdownOptions.archived": "Arquivadas",
  "inbox.filters.dropdownOptions.snoozed": "Adiadas",
  "inbox.filters.labels.unread": "Não lidas",
  "inbox.filters.labels.default": "Caixa de entrada",
  "inbox.filters.labels.archived": "Arquivadas",
  "inbox.filters.labels.snoozed": "Adiadas",
  "notifications.emptyNotice": "Tudo tranquilo por enquanto. Volte mais tarde.",
  "notifications.actions.readAll": "Marcar todas como lidas",
  "notifications.actions.archiveAll": "Arquivar todas",
  "notifications.actions.archiveRead": "Arquivar lidas",
  "notifications.newNotifications": ({
    notificationCount,
  }: {
    notificationCount: number;
  }) =>
    `${notificationCount > 99 ? "99+" : notificationCount} ${notificationCount === 1 ? "nova notificação" : "novas notificações"}`,
  "notification.actions.read.tooltip": "Marcar como lida",
  "notification.actions.unread.tooltip": "Marcar como não lida",
  "notification.actions.archive.tooltip": "Arquivar",
  "notification.actions.unarchive.tooltip": "Desarquivar",
  "notification.actions.snooze.tooltip": "Adiar",
  "notification.actions.unsnooze.tooltip": "Cancelar adiamento",
  "notification.snoozedUntil": "Adiada até",
  "preferences.title": "Preferências",
  "preferences.emptyNotice":
    "Ainda não há preferências específicas de notificação.",
  "preferences.global": "Preferências gerais",
  "preferences.schedule.title": "Horários",
  "preferences.schedule.description": "Permitir notificações entre:",
  "preferences.schedule.headerInfo":
    "Defina seus horários. Os canais externos de notificação ficam pausados fora deles. Notificações no aplicativo e críticas são sempre entregues.",
  "preferences.schedule.info":
    "Notificações críticas e no aplicativo continuam chegando fora dos seus horários.",
  "preferences.schedule.days": "Dias",
  "preferences.schedule.from": "Das",
  "preferences.schedule.to": "Até",
  "preferences.schedule.copyTimesTo": "Copiar horários para",
  "preferences.schedule.sunday": "Domingo",
  "preferences.schedule.monday": "Segunda-feira",
  "preferences.schedule.tuesday": "Terça-feira",
  "preferences.schedule.wednesday": "Quarta-feira",
  "preferences.schedule.thursday": "Quinta-feira",
  "preferences.schedule.friday": "Sexta-feira",
  "preferences.schedule.saturday": "Sábado",
  "preferences.schedule.dayScheduleCopy.title": "Copiar horários para:",
  "preferences.schedule.dayScheduleCopy.selectAll": "Selecionar todos",
  "preferences.schedule.dayScheduleCopy.apply": "Aplicar",
  "preferences.workflow.disabled.notice":
    "Fale com o administrador para gerenciar a inscrição nesta notificação crítica.",
  "preferences.workflow.disabled.tooltip":
    "Fale com o administrador para editar",
  "preferences.group.info": "Vale para todas as notificações deste grupo.",
  "snooze.datePicker.timePickerLabel": "Horário",
  "snooze.datePicker.apply": "Aplicar",
  "snooze.datePicker.cancel": "Cancelar",
  "snooze.datePicker.pastDateTooltip":
    "O horário escolhido deve estar pelo menos 3 minutos no futuro",
  "snooze.datePicker.noDateSelectedTooltip": "Selecione uma data",
  "snooze.datePicker.exceedingLimitTooltip": ({ days }: { days: number }) =>
    `O horário escolhido não pode passar de ${days === 1 ? "24 horas" : `${days} dias`} a partir de agora`,
  "snooze.options.anHourFromNow": "Daqui a uma hora",
  "snooze.options.customTime": "Outro horário...",
  "snooze.options.inOneDay": "Amanhã",
  "snooze.options.inOneWeek": "Próxima semana",
} satisfies Required<Omit<InboxLocalization, "dynamic">>;
function renderBell({ total }: { total: number }) {
  return (
    <span className="notification-bell">
      <Bell size={20} aria-hidden="true" />
      {total > 0 && (
        <span className="notification-badge" aria-hidden="true">
          {total}
        </span>
      )}
      <span className="sr-only">
        {total > 0
          ? `Notificações, ${total} ${total === 1 ? "não lida" : "não lidas"}`
          : "Notificações"}
      </span>
    </span>
  );
}
export default function NotificationInbox({
  tenantId,
  session,
}: {
  tenantId: string;
  session: NotificationSession;
}) {
  const getToken = useCallback(async () => {
    try {
      return (await createNotificationSession(tenantId)).token;
    } catch (error) {
      if (error instanceof ApiError && [401, 403].includes(error.status))
        return null;
      throw error;
    }
  }, [tenantId]);
  return (
    <NovuProvider
      applicationIdentifier={session.application_identifier}
      initialToken={session.token}
      getToken={getToken}
    >
      <div className="notification-center">
        <Inbox
          appearance={inboxAppearance}
          localization={localization}
          renderBell={renderBell}
        />
        <TelegramConnectButton
          integrationIdentifier="telegram"
          connectLabel="Conectar Telegram"
          connectedLabel="Telegram conectado"
          appearance={telegramAppearance}
        />
      </div>
    </NovuProvider>
  );
}
