/**
 * Web dashboard configuration persistence & auto-restore tests.
 *
 * Covers:
 *   1. Unit tests for loadDashboardConfig / saveDashboardConfig (missing file,
 *      valid enabled/disabled configs, custom ports, malformed/non-object JSON,
 *      invalid enabled/port fallbacks, nested directory creation).
 *   2. Unit tests for Dashboard.start() / Dashboard.stop() hardening (re-binding
 *      ports without leaking old listeners, rollback when metricsServer fails).
 *   3. End-to-end daemon restart integration tests with hermetic PBOSS_HOME and
 *      ephemeral ports (skipped on win32 where unix sockets are not used).
 */
import { describe, test, expect, afterAll } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync, existsSync, readFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DASHBOARD_PORT, METRICS_PORT } from "../src/constants.ts";
import {
  Dashboard,
  loadDashboardConfig,
  saveDashboardConfig,
  type DashboardConfig,
} from "../src/dashboard.ts";
import { ProcessManager } from "../src/process-manager.ts";
import { probeDaemon } from "../src/daemon-probe.ts";

const CLI = join(import.meta.dir, "..", "src", "index.ts");

function spawnCli(args: string[], home: string) {
  return Bun.spawn(["bun", "run", CLI, ...args], {
    env: { ...process.env, PBOSS_HOME: home },
    stdout: "pipe",
    stderr: "pipe",
    stdin: "ignore",
  });
}

async function drain(p: {
  stdout: ReadableStream<Uint8Array>;
  stderr: ReadableStream<Uint8Array>;
}) {
  const [out, err] = await Promise.all([
    new Response(p.stdout).text().catch(() => ""),
    new Response(p.stderr).text().catch(() => ""),
  ]);
  return { out, err };
}

async function waitResponsive(home: string, timeoutMs = 15_000): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await probeDaemon(join(home, "daemon.sock"))) return true;
    await Bun.sleep(150);
  }
  return false;
}

async function hardKillDaemon(home: string) {
  const pidFile = join(home, "daemon.pid");
  if (existsSync(pidFile)) {
    const pid = parseInt(readFileSync(pidFile, "utf-8").trim());
    if (Number.isFinite(pid) && pid !== process.pid) {
      try {
        process.kill(pid, "SIGKILL");
      } catch {
        /* already gone */
      }
      const deadline = Date.now() + 5_000;
      while (Date.now() < deadline) {
        try {
          process.kill(pid, 0);
          await Bun.sleep(100);
        } catch {
          break;
        }
      }
    }
  }
}

async function getTwoFreePorts(): Promise<[number, number]> {
  const open = () =>
    new Promise<{ srv: ReturnType<typeof createServer>; port: number }>((resolve, reject) => {
      const srv = createServer();
      srv.unref();
      srv.on("error", reject);
      srv.listen(0, "127.0.0.1", () => {
        const addr = srv.address();
        if (!addr || typeof addr === "string") {
          srv.close(() => reject(new Error("failed to allocate ephemeral port")));
          return;
        }
        resolve({ srv, port: addr.port });
      });
    });

  const first = await open();
  try {
    const second = await open();
    try {
      const ports: [number, number] = [first.port, second.port];
      await new Promise<void>((r) => second.srv.close(() => r()));
      await new Promise<void>((r) => first.srv.close(() => r()));
      return ports;
    } catch (err) {
      await new Promise<void>((r) => second.srv.close(() => r()));
      throw err;
    }
  } catch (err) {
    await new Promise<void>((r) => first.srv.close(() => r()));
    throw err;
  }
}

async function isHttpListening(url: string): Promise<boolean> {
  try {
    const res = await fetch(url, { signal: AbortSignal.timeout(1000) });
    return res.ok;
  } catch {
    return false;
  }
}

async function waitHttpListening(url: string, timeoutMs = 5_000): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await isHttpListening(url)) return true;
    await Bun.sleep(100);
  }
  return false;
}

const tempDirs: string[] = [];
afterAll(() => {
  for (const dir of tempDirs) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe("loadDashboardConfig / saveDashboardConfig", () => {
  test("returns null when config file does not exist", async () => {
    const dir = mkdtempSync(join(tmpdir(), "pboss-dash-missing-"));
    tempDirs.push(dir);
    const cfg = await loadDashboardConfig(join(dir, "dashboard.json"));
    expect(cfg).toBeNull();
  });

  test("round-trips valid enabled config with custom ports", async () => {
    const dir = mkdtempSync(join(tmpdir(), "pboss-dash-enabled-"));
    tempDirs.push(dir);
    const file = join(dir, "nested", "dashboard.json");
    const expected: DashboardConfig = { enabled: true, port: 19615, metricsPort: 19616 };

    await saveDashboardConfig(expected, file);
    const loaded = await loadDashboardConfig(file);
    expect(loaded).toEqual(expected);
  });

  test("round-trips valid disabled config preserving ports", async () => {
    const dir = mkdtempSync(join(tmpdir(), "pboss-dash-disabled-"));
    tempDirs.push(dir);
    const file = join(dir, "dashboard.json");
    const expected: DashboardConfig = { enabled: false, port: 18080, metricsPort: 18081 };

    await saveDashboardConfig(expected, file);
    const loaded = await loadDashboardConfig(file);
    expect(loaded).toEqual(expected);
  });

  test("returns null on malformed JSON without throwing", async () => {
    const dir = mkdtempSync(join(tmpdir(), "pboss-dash-corrupt-"));
    tempDirs.push(dir);
    const file = join(dir, "dashboard.json");
    writeFileSync(file, "{not valid json");

    const loaded = await loadDashboardConfig(file);
    expect(loaded).toBeNull();
  });

  test("returns null on non-object JSON values", async () => {
    const dir = mkdtempSync(join(tmpdir(), "pboss-dash-nonobj-"));
    tempDirs.push(dir);
    const file = join(dir, "dashboard.json");

    for (const raw of ["null", "[]", '"hello"', "42", "true"]) {
      writeFileSync(file, raw);
      expect(await loadDashboardConfig(file)).toBeNull();
    }
  });

  test("returns null when enabled is missing or not a boolean", async () => {
    const dir = mkdtempSync(join(tmpdir(), "pboss-dash-badenabled-"));
    tempDirs.push(dir);
    const file = join(dir, "dashboard.json");

    for (const raw of [
      JSON.stringify({ port: 9615, metricsPort: 9616 }),
      JSON.stringify({ enabled: "true", port: 9615, metricsPort: 9616 }),
      JSON.stringify({ enabled: 1, port: 9615, metricsPort: 9616 }),
    ]) {
      writeFileSync(file, raw);
      expect(await loadDashboardConfig(file)).toBeNull();
    }
  });

  test("falls back to default ports when port fields are missing or invalid", async () => {
    const dir = mkdtempSync(join(tmpdir(), "pboss-dash-badports-"));
    tempDirs.push(dir);
    const file = join(dir, "dashboard.json");

    writeFileSync(file, JSON.stringify({ enabled: true }));
    expect(await loadDashboardConfig(file)).toEqual({
      enabled: true,
      port: DASHBOARD_PORT,
      metricsPort: METRICS_PORT,
    });

    writeFileSync(file, JSON.stringify({ enabled: true, port: 0, metricsPort: 70000 }));
    expect(await loadDashboardConfig(file)).toEqual({
      enabled: true,
      port: DASHBOARD_PORT,
      metricsPort: METRICS_PORT,
    });

    writeFileSync(file, JSON.stringify({ enabled: false, port: 3.14, metricsPort: "9616" }));
    expect(await loadDashboardConfig(file)).toEqual({
      enabled: false,
      port: DASHBOARD_PORT,
      metricsPort: METRICS_PORT,
    });

    writeFileSync(file, JSON.stringify({ enabled: true, port: 19999, metricsPort: -5 }));
    expect(await loadDashboardConfig(file)).toEqual({
      enabled: true,
      port: 19999,
      metricsPort: METRICS_PORT,
    });
  });
});

describe("Dashboard start/stop hardening", () => {
  test("re-starting on new ports cleanly closes previous listeners", async () => {
    const pm = new ProcessManager();
    const dash = new Dashboard(pm);
    const [port1, metrics1] = await getTwoFreePorts();
    const [port2, metrics2] = await getTwoFreePorts();

    try {
      await dash.start(port1, metrics1);
      expect(dash.port).toBe(port1);
      expect(dash.metricsPort).toBe(metrics1);
      expect(await isHttpListening(`http://127.0.0.1:${port1}/api/processes`)).toBeTrue();
      expect(await isHttpListening(`http://127.0.0.1:${metrics1}/metrics`)).toBeTrue();

      await dash.start(port2, metrics2);
      expect(dash.port).toBe(port2);
      expect(dash.metricsPort).toBe(metrics2);
      expect(await isHttpListening(`http://127.0.0.1:${port2}/api/processes`)).toBeTrue();
      expect(await isHttpListening(`http://127.0.0.1:${metrics2}/metrics`)).toBeTrue();
      expect(await isHttpListening(`http://127.0.0.1:${port1}/api/processes`)).toBeFalse();
      expect(await isHttpListening(`http://127.0.0.1:${metrics1}/metrics`)).toBeFalse();
    } finally {
      await dash.stop();
      expect(dash.port).toBeNull();
      expect(dash.metricsPort).toBeNull();
    }
  });

  test("cleans up dashboard server if metricsServer fails to bind", async () => {
    const pm = new ProcessManager();
    const dash = new Dashboard(pm);
    const [dashPort, blockedMetricsPort] = await getTwoFreePorts();

    const blocker = createServer();
    await new Promise<void>((resolve, reject) => {
      blocker.once("error", reject);
      blocker.listen(blockedMetricsPort, "0.0.0.0", () => resolve());
    });

    try {
      await expect(dash.start(dashPort, blockedMetricsPort)).rejects.toThrow();
      expect(dash.port).toBeNull();
      expect(dash.metricsPort).toBeNull();
      expect(await isHttpListening(`http://127.0.0.1:${dashPort}/api/processes`)).toBeFalse();
    } finally {
      await dash.stop();
      await new Promise<void>((resolve) => blocker.close(() => resolve()));
    }
  });
});

describe("daemon dashboard persistence end-to-end", () => {
  test.skipIf(process.platform === "win32")(
    "auto-restores dashboard on custom ports after pboss kill and after SIGKILL",
    async () => {
      const home = mkdtempSync(join(tmpdir(), "pboss-dash-e2e-"));
      tempDirs.push(home);
      const [dashPort, metricsPort] = await getTwoFreePorts();
      const configPath = join(home, "dashboard.json");

      let daemon1: ReturnType<typeof spawnCli> | null = null;
      let daemon2: ReturnType<typeof spawnCli> | null = null;
      let daemon3: ReturnType<typeof spawnCli> | null = null;

      try {
        // 1. Boot daemon and start dashboard on custom ports.
        daemon1 = spawnCli(["__daemon"], home);
        expect(await waitResponsive(home)).toBeTrue();

        const startCmd = spawnCli(
          ["dashboard", "--port", String(dashPort), "--metrics-port", String(metricsPort)],
          home
        );
        expect(await startCmd.exited).toBe(0);
        await drain(startCmd);

        expect(await waitHttpListening(`http://127.0.0.1:${dashPort}/api/processes`)).toBeTrue();
        expect(await waitHttpListening(`http://127.0.0.1:${metricsPort}/metrics`)).toBeTrue();
        expect(await loadDashboardConfig(configPath)).toEqual({
          enabled: true,
          port: dashPort,
          metricsPort,
        });

        // 2. Graceful daemon shutdown (`pboss kill`) must NOT overwrite dashboard.json.
        const killCmd = spawnCli(["kill"], home);
        expect(await killCmd.exited).toBe(0);
        await drain(killCmd);
        await daemon1.exited;
        await drain(daemon1);
        daemon1 = null;

        expect(await loadDashboardConfig(configPath)).toEqual({
          enabled: true,
          port: dashPort,
          metricsPort,
        });
        expect(await isHttpListening(`http://127.0.0.1:${dashPort}/api/processes`)).toBeFalse();

        // 3. Restart daemon: dashboard must come back automatically on the same ports.
        daemon2 = spawnCli(["__daemon"], home);
        expect(await waitResponsive(home)).toBeTrue();
        expect(await waitHttpListening(`http://127.0.0.1:${dashPort}/api/processes`)).toBeTrue();
        expect(await waitHttpListening(`http://127.0.0.1:${metricsPort}/metrics`)).toBeTrue();

        // 4. Abrupt SIGKILL + restart: dashboard must still auto-restore.
        await hardKillDaemon(home);
        await daemon2.exited;
        await drain(daemon2);
        daemon2 = null;

        daemon3 = spawnCli(["__daemon"], home);
        expect(await waitResponsive(home)).toBeTrue();
        expect(await waitHttpListening(`http://127.0.0.1:${dashPort}/api/processes`)).toBeTrue();
        expect(await waitHttpListening(`http://127.0.0.1:${metricsPort}/metrics`)).toBeTrue();
      } finally {
        await hardKillDaemon(home);
        for (const proc of [daemon1, daemon2, daemon3]) {
          if (proc) {
            try {
              proc.kill("SIGKILL");
            } catch {
              /* already exited */
            }
            await proc.exited;
            await drain(proc);
          }
        }
      }
    }
  );

  test.skipIf(process.platform === "win32")(
    "dashboard stop persists enabled:false (preserving ports) and does not restore on restart",
    async () => {
      const home = mkdtempSync(join(tmpdir(), "pboss-dash-stop-"));
      tempDirs.push(home);
      const [dashPort, metricsPort] = await getTwoFreePorts();
      const configPath = join(home, "dashboard.json");

      let daemon1: ReturnType<typeof spawnCli> | null = null;
      let daemon2: ReturnType<typeof spawnCli> | null = null;

      try {
        daemon1 = spawnCli(["__daemon"], home);
        expect(await waitResponsive(home)).toBeTrue();

        const startCmd = spawnCli(
          ["dashboard", "--port", String(dashPort), "--metrics-port", String(metricsPort)],
          home
        );
        expect(await startCmd.exited).toBe(0);
        await drain(startCmd);
        expect(await waitHttpListening(`http://127.0.0.1:${dashPort}/api/processes`)).toBeTrue();

        const stopCmd = spawnCli(["dashboard", "stop"], home);
        expect(await stopCmd.exited).toBe(0);
        await drain(stopCmd);

        expect(await loadDashboardConfig(configPath)).toEqual({
          enabled: false,
          port: dashPort,
          metricsPort,
        });
        expect(await isHttpListening(`http://127.0.0.1:${dashPort}/api/processes`)).toBeFalse();
        expect(await isHttpListening(`http://127.0.0.1:${metricsPort}/metrics`)).toBeFalse();

        // Kill and restart daemon: dashboard must stay stopped.
        const killCmd = spawnCli(["kill"], home);
        expect(await killCmd.exited).toBe(0);
        await drain(killCmd);
        await daemon1.exited;
        await drain(daemon1);
        daemon1 = null;

        daemon2 = spawnCli(["__daemon"], home);
        expect(await waitResponsive(home)).toBeTrue();
        await Bun.sleep(300);

        expect(await isHttpListening(`http://127.0.0.1:${dashPort}/api/processes`)).toBeFalse();
        expect(await isHttpListening(`http://127.0.0.1:${metricsPort}/metrics`)).toBeFalse();
      } finally {
        await hardKillDaemon(home);
        for (const proc of [daemon1, daemon2]) {
          if (proc) {
            try {
              proc.kill("SIGKILL");
            } catch {
              /* already exited */
            }
            await proc.exited;
            await drain(proc);
          }
        }
      }
    }
  );

  test.skipIf(process.platform === "win32")(
    "corrupt dashboard.json does not block daemon startup",
    async () => {
      const home = mkdtempSync(join(tmpdir(), "pboss-dash-corrupt-e2e-"));
      tempDirs.push(home);
      writeFileSync(join(home, "dashboard.json"), "{corrupt json!!!");

      let daemon: ReturnType<typeof spawnCli> | null = null;
      try {
        daemon = spawnCli(["__daemon"], home);
        expect(await waitResponsive(home)).toBeTrue();

        const pingCmd = spawnCli(["ping"], home);
        expect(await pingCmd.exited).toBe(0);
        const { out } = await drain(pingCmd);
        expect(out).toContain("Daemon is alive");
      } finally {
        await hardKillDaemon(home);
        if (daemon) {
          try {
            daemon.kill("SIGKILL");
          } catch {
            /* already exited */
          }
          await daemon.exited;
          await drain(daemon);
        }
      }
    }
  );

  test.skipIf(process.platform === "win32")(
    "port conflict during dashboard restore logs an error and still boots the daemon",
    async () => {
      const home = mkdtempSync(join(tmpdir(), "pboss-dash-conflict-e2e-"));
      tempDirs.push(home);
      const [dashPort, metricsPort] = await getTwoFreePorts();

      await saveDashboardConfig(
        { enabled: true, port: dashPort, metricsPort },
        join(home, "dashboard.json")
      );

      // Occupy dashPort so restoring the dashboard hits EADDRINUSE.
      const blocker = createServer();
      await new Promise<void>((resolve, reject) => {
        blocker.once("error", reject);
        blocker.listen(dashPort, "0.0.0.0", () => resolve());
      });

      let daemon: ReturnType<typeof spawnCli> | null = null;
      try {
        daemon = spawnCli(["__daemon"], home);
        expect(await waitResponsive(home)).toBeTrue();

        const pingCmd = spawnCli(["ping"], home);
        expect(await pingCmd.exited).toBe(0);
        const { out } = await drain(pingCmd);
        expect(out).toContain("Daemon is alive");

        // Metrics port must not have been left open either.
        expect(await isHttpListening(`http://127.0.0.1:${metricsPort}/metrics`)).toBeFalse();

        await hardKillDaemon(home);
        await daemon.exited;
        const { err } = await drain(daemon);
        daemon = null;
        expect(err).toContain("Failed to restore web dashboard");
      } finally {
        await hardKillDaemon(home);
        if (daemon) {
          try {
            daemon.kill("SIGKILL");
          } catch {
            /* already exited */
          }
          await daemon.exited;
          await drain(daemon);
        }
        await new Promise<void>((resolve) => blocker.close(() => resolve()));
      }
    }
  );
});
