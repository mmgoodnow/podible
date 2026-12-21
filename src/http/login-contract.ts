export type LoginResult = { kind: "error"; error: string } | { kind: "success"; sessionToken: string };

export type BrowserLogin = {
  start(forward: (pinId: number) => string): Promise<{ pinId: number; authUrl: string } | null>;
  complete(pinId: number | null): Promise<LoginResult>;
};

export type AuthorizeApp = (id: string | undefined, userId: number | undefined, complete: boolean) =>
  | { kind: "login" | "continue"; id: string }
  | { kind: "callback"; redirect: string; state: string; code: string }
  | null;
