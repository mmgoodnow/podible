import type { LibraryStore } from "../../db/library-store";
import type { Database } from "bun:sqlite";
import { notifications as watches } from "../persistence/accounts";
import { setWatch, watchStatus } from "../../application/notifications";
import { notificationsRouter } from "../../rpc/notifications-router";
import { bind } from "./binding";

export function bindings(db: Database, jobs: LibraryStore) {
  const notifications = watches(db, jobs.writeFence(db));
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
