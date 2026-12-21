import { setWatch, watchStatus } from "../../application/notifications";
import type { NotificationsRepo } from "../../notifications/repo";
import { notificationsRouter } from "../../rpc/notifications-router";
import { bind, type RpcServices } from "./binding";

type Sources = { notifications: Pick<NotificationsRepo, "watchStatus" | "setWatch"> };

export function bindings({ notifications }: Sources, _services: RpcServices) {
  const { routes } = notificationsRouter;
  return [
    bind(routes.watchStatus, watchStatus, ({ userId }) => ({
      status: title => notifications.watchStatus(userId, title),
    })),
    bind(routes.setWatch, setWatch, ({ userId }) => ({
      set: (title, enabled) => notifications.setWatch(userId, title, enabled),
    })),
  ];
}
