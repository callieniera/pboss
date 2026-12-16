/**
 * ProcBoss (pboss) — JavaScript & TypeScript Process Manager
 * A production-grade, runtime-agnostic process manager — Bun, Node.js and Deno.
 *
 * Features:
 * - Fork & cluster execution modes
 * - Auto-restart & crash recovery
 * - Health checks & monitoring
 * - Log management & rotation
 * - Deployment support
 *
 * https://procboss.com
 * https://github.com/procboss/pboss
 * License: GPL-3.0-only
 */

import { readFile, writeFile, mkdir } from "node:fs/promises";
import { dirname } from "node:path";
import { ProcessManager } from "./process-manager.ts";
import { getDashboardHTML } from "./dashboard-ui.ts";
import { DASHBOARD_CONFIG_FILE, DASHBOARD_PORT, METRICS_PORT } from "./constants.ts";
import { ignore } from "./error-handling.ts";
import { getRuntime } from "./runtime/index.ts";
import type { PBServerHandle, PBWsSocket } from "./runtime/index.ts";

const R = getRuntime();

export interface DashboardConfig {
  enabled: boolean;
  port: number;
  metricsPort: number;
}

function validPort(v: unknown, fallback: number): number {
  return typeof v === "number" && Number.isInteger(v) && v >= 1 && v <= 65535
    ? v
    : fallback;
}

/**
 * Read ~/.pboss/dashboard.json. Tolerant: a missing, malformed, or
 * non-object file is recorded via ignore() and returns null (never throws).
 */
export async function loadDashboardConfig(
  path: string = DASHBOARD_CONFIG_FILE
): Promise<DashboardConfig | null> {
  try {
    const parsed: unknown = JSON.parse(await readFile(path, "utf-8"));
    if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
      ignore(`read dashboard config ${path}`, new Error("dashboard config must be a JSON object"));
      return null;
    }
    if (!("enabled" in parsed) || typeof parsed.enabled !== "boolean") {
      return null;
    }
    const portVal = "port" in parsed ? parsed.port : undefined;
    const metricsPortVal = "metricsPort" in parsed ? parsed.metricsPort : undefined;
    return {
      enabled: parsed.enabled,
      port: validPort(portVal, DASHBOARD_PORT),
      metricsPort: validPort(metricsPortVal, METRICS_PORT),
    };
  } catch (err) {
    ignore(`read dashboard config ${path}`, err);
    return null;
  }
}

/** Persist the dashboard configuration to disk (mkdir-safe). */
export async function saveDashboardConfig(
  cfg: DashboardConfig,
  path: string = DASHBOARD_CONFIG_FILE
): Promise<void> {
  try {
    await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  } catch {
    // exists already — writeFile reports the honest error below
  }
  await writeFile(path, JSON.stringify(cfg, null, 2));
}

export class Dashboard {

  private server: PBServerHandle | null = null;
  private metricsServer: PBServerHandle | null = null;
  private currentPort: number | null = null;
  private currentMetricsPort: number | null = null;

  private clients: Set<PBWsSocket> = new Set();
  private pm: ProcessManager;
  private updateInterval: ReturnType<typeof setInterval> | null = null;

  constructor(pm: ProcessManager) {
    this.pm = pm;
  }

  get port(): number | null {
    return this.currentPort;
  }

  get metricsPort(): number | null {
    return this.currentMetricsPort;
  }

  async start(port: number = DASHBOARD_PORT, metricsPort: number = METRICS_PORT): Promise<void> {
    // If already running (e.g. changing ports), cleanly stop existing servers
    // and timer before re-binding so no sockets or intervals leak.
    if (this.server || this.metricsServer || this.updateInterval) {
      await this.stop();
    }

    // Dashboard + WebSocket server — the runtime adapter's native serve
    // (Bun.serve / node:http+ws / Deno.serve, with native WS upgrades).
    const server = await R.network.serve({
      port,
      fetch: (req, ctx) => {
        const url = new URL(req.url);

        if (url.pathname === "/ws") {
          const upgraded = ctx.upgrade(req);
          if (upgraded) return upgraded;
          return new Response("WebSocket upgrade failed", { status: 400 });
        }

        if (url.pathname === "/api/processes") {
          return Response.json(this.pm.list());
        }

        if (url.pathname === "/api/metrics") {
          const metrics = this.pm.monitor.getLatest();
          return Response.json(metrics);
        }

        if (url.pathname === "/api/metrics/history") {
          const seconds = parseInt(url.searchParams.get("seconds") || "300");
          return Response.json(this.pm.getMetricsHistory(seconds));
        }

        if (url.pathname === "/api/prometheus" || url.pathname === "/metrics") {
          return new Response(this.pm.getPrometheusMetrics(), {
            headers: { "Content-Type": "text/plain; charset=utf-8" },
          });
        }

        // Action endpoints
        if (req.method === "POST") {
          return this.handleAction(url.pathname, req);
        }

        // Serve dashboard HTML
        return new Response(getDashboardHTML(), {
          headers: { "Content-Type": "text/html" },
        });
      },
      websocket: {
        open: (ws) => {
          this.clients.add(ws);
          // Send initial state
          const state = {
            processes: this.pm.list(),
            metrics: this.pm.monitor.getLatest(),
          };
          ws.send(JSON.stringify({ type: "state", data: state }));
        },
        message: async (ws, message) => {
          try {
            const msg = JSON.parse(String(message));
            await this.handleWsMessage(ws, msg);
          } catch (err) {
            // Malformed/mid-disconnect client frames are noise, not errors.
            ignore("handle dashboard ws message", err);
          }
        },
        close: (ws) => {
          this.clients.delete(ws);
        },
      },
    });

    // Separate Prometheus metrics server. If binding fails, tear down the
    // dashboard server we just opened so no partial listener leaks.
    let metricsServer: PBServerHandle;
    try {
      metricsServer = await R.network.serve({
        port: metricsPort,
        fetch: (req) => {
          const url = new URL(req.url);
          if (url.pathname === "/metrics") {
            return new Response(this.pm.getPrometheusMetrics(), {
              headers: { "Content-Type": "text/plain; charset=utf-8" },
            });
          }
          return new Response("ProcBoss Metrics Server\nGET /metrics for Prometheus format", {
            status: 200,
          });
        },
      });
    } catch (err) {
      this.clients.clear();
      try {
        await server.stop();
      } catch (stopErr) {
        ignore("cleanup dashboard server after metrics bind failure", stopErr);
      }
      throw err;
    }

    this.server = server;
    this.metricsServer = metricsServer;
    this.currentPort = port;
    this.currentMetricsPort = metricsPort;

    // Periodic broadcast
    this.updateInterval = setInterval(async () => {
      await this.pm.getMetrics(); // Collect snapshot
      this.broadcast();
    }, 2000);

    console.log(`[pboss] Dashboard running at http://localhost:${port}`);
    console.log(`[pboss] Prometheus metrics at http://localhost:${metricsPort}/metrics`);
  }

  private async handleAction(pathname: string, req: Request): Promise<Response> {
    try {

        const body = (await req.json()) as { target?: string; count?: number };

      switch (pathname) {
        case "/api/restart":
          return Response.json(await this.pm.restart(body.target || "all"));
        case "/api/stop":
          return Response.json(await this.pm.stop(body.target || "all"));
        case "/api/reload":
          return Response.json(await this.pm.reload(body.target || "all"));
        case "/api/delete":
          return Response.json(await this.pm.del(body.target!));
        case "/api/scale":
          return Response.json(await this.pm.scale(body.target!, body.count!));
        case "/api/flush":
          await this.pm.flushLogs(body.target);
          return Response.json({ success: true });
        default:
          return new Response("Not Found", { status: 404 });
      }
    } catch (err: any) {
      return Response.json({ error: err.message }, { status: 500 });
    }
  }

  private async handleWsMessage(ws: PBWsSocket, msg: any) {
    switch (msg.type) {
      case "getState": {
        const state = {
          processes: this.pm.list(),
          metrics: this.pm.monitor.getLatest(),
        };
        ws.send(JSON.stringify({ type: "state", data: state }));
        break;
      }
      case "getLogs": {
        const logs = await this.pm.getLogs(msg.data.target, msg.data.lines || 50);
        ws.send(JSON.stringify({ type: "logs", data: logs }));
        break;
      }
      case "restart":
        await this.pm.restart(msg.data.target);
        break;
      case "stop":
        await this.pm.stop(msg.data.target);
        break;
      case "reload":
        await this.pm.reload(msg.data.target);
        break;
      case "scale":
        await this.pm.scale(msg.data.target, msg.data.count);
        break;
    }
  }

  private broadcast() {
    const state = {
      processes: this.pm.list(),
      metrics: this.pm.monitor.getLatest(),
    };
    const message = JSON.stringify({ type: "state", data: state });
    for (const client of this.clients) {
      try {
        client.send(message);
      } catch {
        this.clients.delete(client);
      }
    }
  }

  async stop(): Promise<void> {
    if (this.updateInterval) {
      clearInterval(this.updateInterval);
      this.updateInterval = null;
    }
    const server = this.server;
    const metricsServer = this.metricsServer;
    this.server = null;
    this.metricsServer = null;
    this.currentPort = null;
    this.currentMetricsPort = null;
    this.clients.clear();

    const stops: Promise<void>[] = [];
    if (server) {
      stops.push(
        Promise.resolve(server.stop()).catch((err) => {
          ignore("stop dashboard server", err);
        })
      );
    }
    if (metricsServer) {
      stops.push(
        Promise.resolve(metricsServer.stop()).catch((err) => {
          ignore("stop dashboard metrics server", err);
        })
      );
    }
    if (stops.length > 0) {
      await Promise.all(stops);
    }
  }
}
