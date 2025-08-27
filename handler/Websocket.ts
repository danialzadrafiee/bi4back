import { parseParams } from "@b/utils/ws";
import { authenticate, rateLimit, rolesGate } from "./Middleware";
import { Request } from "./Request";
import { Response } from "./Response";
import { makeUuid } from "@b/utils/passwords";
import { getRecord, getRecords } from "@b/utils/query";
import { logError } from "@b/utils/logger";
import { routeCache } from "./Routes";
import type { App } from "uWebSockets.js";
import type { RawData } from "ws";

/**
 * Represents a connected WebSocket client and its subscriptions.
 */
export interface WSClient {
  ws: any;
  subscriptions: Set<string>;
}

/**
 * Manages WebSocket clients, subscriptions, and heartbeat.
 */
export class WSManager {
  public clients = new Map<string, Map<string, WSClient>>();

  add(route: string, clientId: string, ws: any, subscription?: string) {
    if (!this.clients.has(route)) this.clients.set(route, new Map());
    const routeClients = this.clients.get(route)!;
    const existing = routeClients.get(clientId);
    if (existing) {
      subscription && existing.subscriptions.add(subscription);
    } else {
      routeClients.set(clientId, {
        ws,
        subscriptions: new Set(subscription ? [subscription] : []),
      });
    }
  }

  remove(route: string, clientId: string) {
    const routeClients = this.clients.get(route);
    if (!routeClients) return;
    routeClients.delete(clientId);
    if (routeClients.size === 0) this.clients.delete(route);
  }

  changeSub(
    route: string,
    clientId: string,
    subscription: string,
    subscribe: boolean
  ) {
    const client = this.clients.get(route)?.get(clientId);
    if (!client) return;
    subscribe
      ? client.subscriptions.add(subscription)
      : client.subscriptions.delete(subscription);
    if (client.subscriptions.size === 0) this.remove(route, clientId);
  }

  sendToClient(
    route: string,
    clientId: string,
    message: RawData | string,
    isBinary = false
  ) {
    const client = this.clients.get(route)?.get(clientId);
    if (!client) {
      console.warn(`Client ${clientId} not found on ${route}`);
      return;
    }
    try {
      client.ws.cork(() => client.ws.send(message, isBinary));
    } catch (err) {
      logError("websocket", err, route);
      this.remove(route, clientId);
    }
  }

  broadcast(route: string, subscriptionKey: string, message: string) {
    const routeClients = this.clients.get(route);
    if (!routeClients) return;
    routeClients.forEach(({ ws, subscriptions }) => {
      if (subscriptions.has(subscriptionKey)) {
        try {
          ws.cork(() => ws.send(message));
        } catch (err) {
          logError("websocket", err, route);
        }
      }
    });
  }
}

export type ClientsMap = Map<string, Map<string, WSClient>>;

/**
 * Heartbeat: ping/pong keepalive and cleanup
 */
export function startHeartbeat(clients: ClientsMap, interval: number) {
  return setInterval(() => {
    for (const [route, routeClients] of clients.entries()) {
      for (const [clientId, clientRecord] of routeClients.entries()) {
        if (clientRecord.ws.isClosed || !clientRecord.ws.isAlive) {
          try {
            clientRecord.ws.close();
          } catch (e) {
            logError("websocket", e, route);
          }
          routeClients.delete(clientId);
        } else {
          clientRecord.ws.isAlive = false;
          try {
            clientRecord.ws.ping();
          } catch (e) {
            logError("websocket", e, route);
            routeClients.delete(clientId);
          }
        }
      }
      if (routeClients.size === 0) clients.delete(route);
    }
  }, interval);
}

const wsManager = new WSManager();
startHeartbeat(wsManager.clients, 5000);

/**
 * Helper to resolve payload and final method
 */
async function resolvePayloadAndMethod({
  model,
  id,
  data,
  method,
  status,
}: {
  model?: string;
  id?: string | string[];
  data?: object;
  method: "create" | "update" | "delete";
  status?: boolean;
}): Promise<{ payload: any; method: "create" | "update" | "delete" }> {
  let finalMethod = method;
  let payload: any;
  const fetchRecord = async () => {
    if (!model || !id) throw new Error("Model and ID required");
    return Array.isArray(id)
      ? await getRecords(model, id)
      : await getRecord(model, id);
  };

  if (method === "update") {
    if (status === true) {
      payload = await fetchRecord();
      finalMethod = "create";
    } else if (status === false) {
      payload = Array.isArray(id) ? id.map((i) => ({ id: i })) : { id };
      finalMethod = "delete";
    } else {
      payload = { id, data };
    }
  } else if (method === "create") {
    payload = data ?? (await fetchRecord());
  } else if (method === "delete") {
    payload = Array.isArray(id) ? id.map((i) => ({ id: i })) : { id };
  }

  return { payload, method: finalMethod };
}

/**
 * Utility for broadcasting from server-side events.
 */
export async function handleRouteClientsMessage(params: {
  type: string;
  method: "create" | "update" | "delete";
  model?: string;
  id?: string | string[];
  data?: object;
  status?: boolean;
}) {
  const { type, ...rest } = params;
  const { payload, method: finalMethod } = await resolvePayloadAndMethod(
    rest as any
  );
  const message = JSON.stringify({ type, method: finalMethod, payload });
  const subKey = JSON.stringify({ type });
  wsManager.broadcast("/api/user", subKey, message);
}

/**
 * Utility for sending to a single client.
 */
export async function handleClientMessage(params: {
  type: string;
  method: "create" | "update" | "delete";
  clientId: string;
  model?: string;
  id?: string | string[];
  data?: object;
  status?: boolean;
}) {
  const { type, clientId, ...rest } = params;
  const { payload, method: finalMethod } = await resolvePayloadAndMethod(
    rest as any
  );
  const message = JSON.stringify({ type, method: finalMethod, payload });
  wsManager.sendToClient("/api/user", clientId, message);
}

/**
 * Sets up the WebSocket endpoint with auth, upgrade, and events
 */
export async function handleWsMethod(
  app,
  routePath: string,
  entryPath: string
) {
  let { handler, metadata, onClose } = routeCache.get(entryPath) ?? {};
  if (!handler || !metadata) {
    const mod = await import(entryPath);
    handler = mod.default;
    metadata = mod.metadata;
    onClose = mod.onClose;
    if (typeof handler !== "function" || !metadata)
      throw new Error(`Invalid handler/metadata for ${entryPath}`);
    routeCache.set(entryPath, { handler, metadata, onClose });
  }

  app.ws(routePath, {
    pong: (ws) => (ws.isAlive = true),

    upgrade: async (resRaw, reqRaw, ctx) => {
      const res = new Response(resRaw);
      const req = new Request(resRaw, reqRaw);
      req.params = parseParams(routePath, req.url);
      try {
        req.setMetadata(metadata);
      } catch (e) {
        logError("websocket", e, entryPath);
        return res.cork(() => res.handleError(500, "Internal Server Error"));
      }
      const doUpgrade = (user: any) =>
        res.upgrade(
          { user, params: req.params, query: req.query, path: req.url },
          req.headers["sec-websocket-key"],
          req.headers["sec-websocket-protocol"],
          req.headers["sec-websocket-extensions"],
          ctx
        );

      try {
        if (metadata.requiresAuth) {
          await rateLimit(res, req, () =>
            authenticate(res, req, () =>
              rolesGate(app, res, req, routePath, "ws", () =>
                res.cork(() => doUpgrade(req.user))
              )
            )
          );
        } else {
          const guest = {
            id: req.query?.userId ?? makeUuid(),
            role: req.query?.userId ? "user" : "guest",
          };
          res.cork(() => doUpgrade(guest));
        }
      } catch (e) {
        logError("websocket", e, entryPath);
        return res.cork(() => res.close());
      }
    },

    open: (ws) => {
      ws.isAlive = true;
      ws.isClosed = false;
      const { user, path } = ws;
      if (!user?.id) return ws.close();
      wsManager.add(path, user.id, ws);
    },

    message: async (ws, message, isBinary) => {
      let msg;
      try {
        msg = JSON.parse(Buffer.from(message).toString());
      } catch (e) {
        logError("websocket", e, entryPath);
        return;
      }

      if (["SUBSCRIBE", "UNSUBSCRIBE"].includes(msg.action)) {
        if (!msg.payload) throw new Error("Invalid subscription payload");
        const key = JSON.stringify(msg.payload);
        wsManager.changeSub(
          ws.path,
          ws.user.id,
          key,
          msg.action === "SUBSCRIBE"
        );
      }

      try {
        const result = await handler(ws, msg, isBinary);
        if (result) {
          const payloadStr = JSON.stringify({
            type: result.type,
            method: result.method,
            payload: result.payload,
          });
          if (["create", "update", "delete"].includes(result.method)) {
            wsManager.broadcast(
              "/api/user",
              result.subscriptionKey || payloadStr,
              payloadStr
            );
          } else {
            const buffer = isBinary ? Buffer.from(payloadStr) : payloadStr;
            wsManager.sendToClient(ws.path, ws.user.id, buffer, isBinary);
          }
        }
      } catch (e) {
        logError("websocket", e, entryPath);
      }
    },

    close: async (ws) => {
      ws.isClosed = true;
      wsManager.remove(ws.path, ws.user.id);
      if (onClose) await onClose(ws, ws.path, ws.user.id);
    },
  });
}

// ----------------------------------------------------------------------
// Legacy utility functions (returned for backwards compatibility)
// ----------------------------------------------------------------------

/**
 * Register a new client connection with optional initial subscription.
 */
export function addClient(
  route: string,
  clientId: string,
  ws: any,
  subscription?: string
) {
  wsManager.add(route, clientId, ws, subscription);
}

/**
 * Deregister a client connection.
 */
export function removeClient(route: string, clientId: string) {
  wsManager.remove(route, clientId);
}

/**
 * Remove a specific subscription for a client.
 */
export function removeSubscription(
  route: string,
  clientId: string,
  subscription: string
) {
  wsManager.changeSub(route, clientId, subscription, false);
}

/**
 * Broadcast raw data to all clients on a route, ignoring subscriptions.
 */
export function sendMessageToRouteClients(route: string, data: any) {
  const message = typeof data === "string" ? data : JSON.stringify(data);
  // send to every client
  const subsKey = "";
  wsManager.broadcast(route, subsKey, message);
}

/**
 * Broadcast a payload-filtered message to a route.
 */
export function sendMessageToRoute(route: string, payload: any, data: any) {
  const key = JSON.stringify(payload);
  const message = typeof data === "string" ? data : JSON.stringify(data);
  wsManager.broadcast(route, key, message);
}

/**
 * Send direct message to a client.
 */
export function sendMessageToClient(
  clientId: string,
  message: any,
  isBinary = false
) {
  const raw = typeof message === "string" ? message : JSON.stringify(message);
  wsManager.sendToClient("/api/user", clientId, raw, isBinary);
}

/**
 * Query utility functions to inspect current clients.
 */
export function getClients(): ClientsMap {
  return wsManager.clients;
}
export function hasClients(route: string): boolean {
  const m = wsManager.clients.get(route);
  return !!m && m.size > 0;
}
export function getRouteClients(route: string): Map<string, WSClient> {
  return wsManager.clients.get(route) ?? new Map();
}
export function getRouteClient(
  route: string,
  clientId: string
): WSClient | null {
  return wsManager.clients.get(route)?.get(clientId) ?? null;
}
export function getRouteClientSubscriptions(
  route: string,
  clientId: string
): Set<string> {
  return (
    wsManager.clients.get(route)?.get(clientId)?.subscriptions ?? new Set()
  );
}
export function getRouteSubscriptions(route: string): Set<string> {
  const subs = new Set<string>();
  wsManager.clients
    .get(route)
    ?.forEach((c) => c.subscriptions.forEach((s) => subs.add(s)));
  return subs;
}
export function getRouteClientCount(route: string): number {
  return wsManager.clients.get(route)?.size ?? 0;
}
