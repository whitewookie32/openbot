import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { EventEmitter } from "node:events";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { AGENT_PROVIDERS, type AgentSummary } from "@openbot/contracts/ipc";
import { isDynamicRecord } from "@openbot/contracts/runtime-values";
import { Effect } from "effect";
import type { AgentBrowserHost } from "../src/backend/agent/turn-lifecycle";
import type { PrepareTurnRuntime, TurnRuntimeChoice } from "../src/backend/agent/turn-runtime-routing";
import type { AgentClient, AgentProvider, DiagnosticOrigin } from "../src/backend/agent-client";
import type { HostMemory } from "../src/backend/host-memory";
import type { AppServerNotification, AppServerRequest, RequestId, ResponseDecoder } from "../src/backend/protocol";
import { getString } from "../src/backend/protocol";
import { type ProviderClientOperationError, providerSync } from "../src/backend/provider-client-effects";

const OUT = resolve(import.meta.dirname, "../.openbot-build/turn-runtime-routing-e2e");
const root = await mkdtemp(join(tmpdir(), "openbot-turn-runtime-routing-"));
const home = join(root, "home");
const userData = join(root, "user-data");
const originalPaths = {
  codex: process.env.OPENBOT_CODEX_PATH,
  claude: process.env.OPENBOT_CLAUDE_PATH,
};
const fakeCodex = join(root, "codex");
const fakeClaude = join(root, "claude");
process.env.OPENBOT_CODEX_PATH = fakeCodex;
process.env.OPENBOT_CLAUDE_PATH = fakeClaude;
await mkdir(home, { recursive: true });
await writeFile(fakeCodex, `#!${process.execPath}\nprocess.stdout.write("codex-cli 0.170.0\\n");\n`, { mode: 0o755 });
await writeFile(fakeClaude, `#!${process.execPath}\nprocess.stdout.write("2.1.302 (Claude Code)\\n");\n`, {
  mode: 0o755,
});

const { AgentService } = await import("../src/backend/agent-service");
const { AgentStore } = await import("../src/backend/agent-store");
const { runCauseEffect } = await import("../src/backend/effect-boundary");
const { MailboxStore } = await import("../src/backend/mailbox-store");
const { OpenBotDatabase } = await import("../src/backend/openbot-database");
const { TurnRuntimeRouting } = await import("../src/backend/agent/turn-runtime-routing");

const CODEX_BASE = "codex-e2e-base";
const CODEX_LOW = "codex-e2e-low";
const CLAUDE_CHOSEN = "claude-e2e-chosen";
const low: TurnRuntimeChoice = { provider: "codex", model: CODEX_LOW, reasoningEffort: "low" };
const coldChoice: TurnRuntimeChoice = { provider: "claude", model: CLAUDE_CHOSEN, reasoningEffort: "low" };
const high: TurnRuntimeChoice = { provider: "codex", model: CODEX_BASE, reasoningEffort: "high" };
const cross: TurnRuntimeChoice = { provider: "claude", model: CLAUDE_CHOSEN, reasoningEffort: "high" };

interface Trace {
  event: string;
  provider?: AgentProvider;
  client?: number;
  method?: string;
  params?: unknown;
  task?: string;
}
const trace: Trace[] = [];
const clients: StandIn[] = [];
const pending = new Map<string, () => void>();
const acknowledgements = new Map<string, { release: () => void; turnId: string; threadId: string; client: number }>();
let serial = 0;

interface ClientEvents {
  notification: [notification: AppServerNotification];
  request: [request: AppServerRequest];
  exit: [error: Error];
  diagnostic: [message: string, origin?: DiagnosticOrigin];
}

class StandIn extends EventEmitter<ClientEvents> implements AgentClient {
  readonly id = ++serial;
  readonly provider: AgentProvider;
  readonly contextCompaction = "unsupported";
  running = false;
  readonly #turns = new Map<string, string>();
  readonly #timers = new Set<ReturnType<typeof setTimeout>>();
  #threads = 0;
  #turnCount = 0;

  constructor(provider: AgentProvider) {
    super();
    this.provider = provider;
    trace.push({ event: "factory", provider, client: this.id });
    clients.push(this);
  }

  start(): void {
    this.running = true;
    trace.push({ event: "client-start", provider: this.provider, client: this.id });
  }

  stop() {
    return Effect.sync(() => {
      const wasRunning = this.running;
      this.running = false;
      for (const timer of this.#timers) clearTimeout(timer);
      this.#timers.clear();
      trace.push({ event: "client-stop", provider: this.provider, client: this.id });
      if (wasRunning) this.emit("exit", new Error("The synthetic provider stopped."));
    });
  }

  replaceForNextTurn = () =>
    Effect.sync(() => {
      trace.push({ event: "acquire-check", provider: this.provider, client: this.id });
      return false;
    });

  runsTurn(threadId: string, turnId: string): boolean {
    return this.#turns.get(turnId) === threadId;
  }

  complete(threadId: string, turnId: string, status = "completed"): void {
    if (!this.#turns.delete(turnId)) return;
    if (status === "completed") {
      this.emit("notification", {
        method: "item/completed",
        params: {
          threadId,
          turnId,
          item: { type: "agentMessage", id: `message-${turnId}`, text: "Done.", phase: "final_answer" },
        },
      });
    }
    this.emit("notification", { method: "turn/completed", params: { threadId, turn: { id: turnId, status } } });
  }

  request<T>(method: string, params: unknown, decoder: ResponseDecoder<T>) {
    if (method === "turn/start" && JSON.stringify(params).includes("ACK-DELAY"))
      return providerSync(() => {
        assert.ok(this.running, "A stopped external client cannot accept a delayed dispatch.");
        trace.push({ event: "request", provider: this.provider, client: this.id, method, params });
        const threadId = getString(params, "threadId");
        assert.ok(threadId);
        const turnId = `${this.provider}-${this.id}-turn-${++this.#turnCount}`;
        this.#turns.set(turnId, threadId);
        return { threadId, turnId };
      }).pipe(
        Effect.flatMap(({ threadId, turnId }) =>
          Effect.callback<T, ProviderClientOperationError>((resume) => {
            acknowledgements.set("ACK-DELAY", {
              turnId,
              threadId,
              client: this.id,
              release: () => {
                trace.push({ event: "dispatch-ack-released", provider: this.provider, client: this.id });
                this.emit("notification", { method: "turn/started", params: { threadId, turn: { id: turnId } } });
                resume(providerSync(() => decoder({ turn: { id: turnId, status: "inProgress", items: [] } })));
              },
            });
            return Effect.sync(() => {
              acknowledgements.delete("ACK-DELAY");
            });
          }),
        ),
      );
    return providerSync(() => {
      assert.ok(this.running, "A stopped external client cannot answer requests.");
      trace.push({ event: "request", provider: this.provider, client: this.id, method, params });
      switch (method) {
        case "initialize":
          return decoder({});
        case "account/read":
          return decoder({
            account: { type: this.provider === "codex" ? "chatgpt" : "claude", email: "synthetic@example.invalid" },
          });
        case "account/rateLimits/read":
          return decoder({ rateLimits: null, rateLimitsByLimitId: null });
        case "model/list":
          return decoder({
            data: (this.provider === "codex" ? [CODEX_BASE, CODEX_LOW] : [CLAUDE_CHOSEN]).map((model) => ({
              model,
              displayName: model,
              defaultReasoningEffort: "medium",
              supportedReasoningEfforts: ["low", "medium", "high"].map((reasoningEffort) => ({ reasoningEffort })),
            })),
          });
        case "plugin/list":
          return decoder({ marketplaces: [] });
        case "config/read":
          return decoder({ config: { mcp_servers: {} }, layers: [] });
        case "thread/start":
          return decoder({ thread: { id: `${this.provider}-${this.id}-thread-${++this.#threads}`, turns: [] } });
        case "thread/resume":
        case "thread/read":
          return decoder({ thread: { id: getString(params, "threadId"), turns: [] } });
        case "thread/turns/list":
        case "thread/items/list":
          return decoder({ data: [], nextCursor: null });
        case "thread/unsubscribe":
          return decoder({ status: "Unsubscribed" });
        case "turn/start": {
          const threadId = getString(params, "threadId");
          assert.ok(threadId, "The dispatch has a provider thread.");
          const turnId = `${this.provider}-${this.id}-turn-${++this.#turnCount}`;
          this.#turns.set(turnId, threadId);
          const timer = setTimeout(() => {
            this.#timers.delete(timer);
            this.emit("notification", { method: "turn/started", params: { threadId, turn: { id: turnId } } });
            if (!JSON.stringify(params).includes("CROSS-HOLD")) this.complete(threadId, turnId);
          }, 10);
          this.#timers.add(timer);
          return decoder({ turn: { id: turnId, status: "inProgress", items: [] } });
        }
        case "turn/interrupt": {
          const threadId = getString(params, "threadId");
          const turnId = getString(params, "turnId");
          assert.ok(threadId && turnId, "Stop identifies the exact provider turn.");
          this.complete(threadId, turnId, "interrupted");
          return decoder({ turnActive: true });
        }
        default:
          return decoder({});
      }
    });
  }

  notify(): void {}
  respond(_id: RequestId, _result: unknown): void {}
  respondError(_id: RequestId, _error: Parameters<AgentClient["respondError"]>[1]): void {}
}

const unused = () => Effect.die(new Error("Unexpected browser use in the routing check."));
const browser: AgentBrowserHost = {
  listTabs: () => [],
  toolCanUseTab: () => false,
  beginTakeover: unused,
  endTakeover: () => {},
  userControlTabFor: () => null,
  awaitUserControlRelease: unused,
  resolveUploadTarget: unused,
  handleDynamicTool: unused,
  onChanged: () => () => {},
  onControlChanged: () => () => {},
  onDocumentChanged: () => () => {},
  clearControls: () => {},
  endControl: () => {},
  close: () => Effect.void,
  clearAgentSession: () => Effect.void,
  shareTab: () => {},
  unshareThread: () => {},
  agentTab: () => null,
};
const memory: HostMemory = {
  level: () => "ok",
  turnLimit: () => 2,
  reserveTurn: () => () => {},
  subscribe: () => () => {},
  hostedPlan: false,
};

const prepare: PrepareTurnRuntime = (request) =>
  Effect.suspend(() => {
    assert.equal(request.binding.taskSha256, createHash("sha256").update(request.task).digest("hex"));
    assert.deepEqual(request.binding.deliveryIds, request.deliveryIds);
    trace.push({ event: "prepare-start", task: request.task });
    if (request.task.includes("LOW-CONFIDENCE")) return Effect.fail(new Error("synthetic low confidence"));
    if (request.task.includes("CLASSIFIER-THROWS")) throw new Error("synthetic classifier exception");
    if (["DELAY", "COLD-DELAY", "CANCEL", "STOP-PREPARE"].includes(request.task)) {
      return Effect.callback<TurnRuntimeChoice>((resume) => {
        const abort = () => trace.push({ event: "prepare-aborted", task: request.task });
        request.signal.addEventListener("abort", abort, { once: true });
        pending.set(request.task, () => {
          trace.push({ event: "prepare-resolved", task: request.task });
          resume(Effect.succeed(request.task.includes("COLD-DELAY") ? coldChoice : low));
        });
        return Effect.sync(() => {
          pending.delete(request.task);
          request.signal.removeEventListener("abort", abort);
        });
      });
    }
    const selected =
      request.task.includes("CROSS-HOLD") || request.task.includes("ACK-DELAY")
        ? cross
        : request.task.includes("SECOND")
          ? high
          : null;
    trace.push({ event: "prepare-resolved", task: request.task });
    return Effect.succeed(selected);
  });

const database = new OpenBotDatabase(userData);
const store = new AgentStore(userData, home, database);
const mailbox = new MailboxStore(userData, store.sharedRoot, store.database);
const service = new AgentService({
  store,
  mailbox,
  browser,
  hostMemory: memory,
  preferredProvider: "codex",
  offProviders: AGENT_PROVIDERS.filter((provider) => provider !== "codex" && provider !== "claude"),
  clientFactory: (provider) => new StandIn(provider),
  prepareTurnRuntime: prepare,
  busyMessageMode: () => "queue",
  finishCheck: false,
});
service.on("event", (event) => {
  if (event.type === "error" && event.code === "turn_runtime_preparation_failed")
    trace.push({ event: "prepare-refused" });
  if (event.type === "turn-started") trace.push({ event: "turn-started", params: { turnId: event.turnId } });
});

const report: { passed: boolean; checks: string[]; error?: string; trace?: Trace[] } = { passed: false, checks: [] };
const sleep = (ms: number) => new Promise((done) => setTimeout(done, ms));
async function waitFor<T>(name: string, read: () => T | false | null | undefined): Promise<T> {
  const deadline = Date.now() + 20_000;
  for (;;) {
    const value = read();
    if (value) return value;
    if (Date.now() >= deadline) throw new Error(`Timed out: ${name}.`);
    await sleep(10);
  }
}
const acquisition = (entry: Trace) =>
  ["factory", "client-start", "acquire-check"].includes(entry.event) ||
  ["thread/start", "thread/resume", "turn/start"].includes(entry.method ?? "");
const turns = () => trace.filter((entry) => entry.method === "turn/start");
const savedRuntime = (agent: AgentSummary) => ({
  provider: agent.provider,
  model: agent.model,
  reasoningEffort: agent.reasoningEffort,
  providerAccountId: agent.providerAccountId,
  backupModels: agent.backupModels,
  pendingRuntime: agent.pendingRuntime,
  usageLimitReturn: agent.usageLimitReturn,
  access: agent.access,
  computerUse: agent.computerUse,
});
const status = (deliveryId: string) => mailbox.getDelivery(deliveryId)?.delivery.status;
async function ended(deliveryId: string) {
  return waitFor("terminal delivery", () => {
    const value = status(deliveryId);
    return value === "completed" || value === "failed" || value === "cancelled" || value === "interrupted"
      ? value
      : null;
  });
}
async function send(agentId: string, text: string) {
  const receipt = await runCauseEffect(service.sendMessage({ agentId, text }));
  const deliveryId = receipt.deliveries[0]?.id;
  assert.ok(deliveryId, "A delivery was saved in SQLite.");
  return deliveryId;
}

try {
  await runCauseEffect(service.initialize());
  const created = await runCauseEffect(
    service.createAgent({
      name: "Routing check",
      description: "Synthetic routing verification.",
      avatarSeed: "routing-check",
      avatarHue: null,
      provider: "codex",
      model: CODEX_BASE,
      reasoningEffort: "medium",
      initialMessage: "INITIAL",
    }),
  );
  await waitFor("initial turn completion", () =>
    service
      .listQueue(created.id)
      .deliveries.every((delivery) => !["queued", "starting", "running"].includes(delivery.status)),
  );
  const original = store.get(created.id);
  assert.ok(original);
  const originalRuntime = savedRuntime(structuredClone(original));
  trace.length = 0;

  const delayed = await send(created.id, "DELAY");
  await waitFor("delayed preparation", () => pending.has("DELAY"));
  await sleep(30);
  assert.equal(
    trace.filter(acquisition).length,
    0,
    "No turn-specific acquisition or thread start precedes preparation.",
  );
  assert.equal(status(delayed), "queued", "The delivery stays cancellable during preparation.");
  pending.get("DELAY")?.();
  assert.equal(await ended(delayed), "completed");
  const firstDispatch = turns()[0];
  assert.ok(isDynamicRecord(firstDispatch?.params));
  assert.equal(firstDispatch.provider, "codex");
  assert.equal(firstDispatch.params.model, CODEX_LOW);
  assert.equal(firstDispatch.params.effort, "low");
  assert.deepEqual(savedRuntime(store.get(created.id) ?? original), originalRuntime);
  report.checks.push(
    "Delayed classification completes before client acquisition, then dispatches the selected model and effort without profile writes.",
  );

  const second = await send(created.id, "SECOND");
  assert.equal(await ended(second), "completed");
  const secondDispatch = turns()[1];
  assert.ok(isDynamicRecord(secondDispatch?.params));
  assert.equal(secondDispatch.params.model, CODEX_BASE);
  assert.equal(secondDispatch.params.effort, "high");
  assert.equal(trace.filter((entry) => entry.event === "prepare-start" && entry.task === "SECOND").length, 1);
  report.checks.push("A second delivery obtains a fresh decision.");

  const beforeCancel = trace.length;
  const cancelled = await send(created.id, "CANCEL");
  await waitFor("cancellable preparation", () => pending.has("CANCEL"));
  await runCauseEffect(service.cancelQueuedMessage(created.id, cancelled));
  assert.equal(await ended(cancelled), "cancelled");
  await waitFor("the cancellation signal", () =>
    trace.some((entry) => entry.event === "prepare-aborted" && entry.task === "CANCEL"),
  );
  await sleep(30);
  assert.equal(trace.slice(beforeCancel).filter(acquisition).length, 0);
  report.checks.push("Cancellation during classification aborts preparation and starts no provider turn.");

  for (const text of ["LOW-CONFIDENCE", "CLASSIFIER-THROWS"]) {
    const before = trace.length;
    const rejected = await send(created.id, text);
    await waitFor("the preparation refusal", () =>
      trace.slice(before).some((entry) => entry.event === "prepare-refused"),
    );
    assert.equal(status(rejected), "queued");
    assert.equal(trace.slice(before).filter(acquisition).length, 0);
    assert.deepEqual(savedRuntime(store.get(created.id) ?? original), originalRuntime);
    await runCauseEffect(service.cancelQueuedMessage(created.id, rejected));
    assert.equal(await ended(rejected), "cancelled");
  }
  report.checks.push("Low confidence and classifier exceptions refuse the delivery before provider acquisition.");

  const crossStart = trace.length;
  const crossDelivery = await send(created.id, "CROSS-HOLD");
  await waitFor("the cross-provider turn", () => status(crossDelivery) === "running");
  const crossTurn = mailbox.getDelivery(crossDelivery)?.delivery.turnId;
  assert.ok(crossTurn);
  await waitFor("the cross-provider start event", () =>
    trace.some((entry) => entry.event === "turn-started" && getString(entry.params, "turnId") === crossTurn),
  );
  const crossDispatch = trace.slice(crossStart).find((entry) => entry.method === "turn/start");
  assert.ok(crossDispatch && isDynamicRecord(crossDispatch.params));
  assert.equal(crossDispatch.provider, "claude");
  assert.equal(crossDispatch.params.model, CLAUDE_CHOSEN);
  assert.equal(crossDispatch.params.effort, "high");
  const crossThread = crossDispatch.params.threadId;
  assert.equal(typeof crossThread, "string");
  assert.ok(trace.slice(crossStart).some((entry) => entry.provider === "claude" && entry.method === "thread/start"));
  const steeredDelivery = await send(created.id, "STEER-CROSS-PROVIDER");
  assert.equal(status(steeredDelivery), "queued");
  await runCauseEffect(
    service.steerQueuedMessage({
      agentId: created.id,
      deliveryId: steeredDelivery,
      expectedTurnId: crossTurn,
    }),
  );
  const steer = trace.slice(crossStart).find((entry) => entry.method === "turn/steer");
  assert.equal(steer?.provider, "claude");
  assert.equal(steer?.client, crossDispatch.client);
  assert.ok(isDynamicRecord(steer?.params));
  assert.equal(steer.params.threadId, crossThread);
  assert.equal(steer.params.expectedTurnId, crossTurn);
  assert.equal(
    trace.filter((entry) => entry.event === "prepare-start" && entry.task === "STEER-CROSS-PROVIDER").length,
    0,
  );
  await runCauseEffect(service.interrupt(created.id, crossTurn));
  assert.equal(await ended(crossDelivery), "interrupted");
  assert.equal(await ended(steeredDelivery), "interrupted");
  const interrupt = trace.slice(crossStart).find((entry) => entry.method === "turn/interrupt");
  assert.equal(interrupt?.provider, "claude");
  assert.equal(interrupt?.client, crossDispatch.client);
  assert.ok(isDynamicRecord(interrupt?.params));
  assert.equal(interrupt.params.threadId, crossThread);
  const crossSession = database
    .listProviderSessions(original.threadId ?? "")
    .find((entry) => entry.externalSessionId === crossThread);
  assert.ok(crossSession);
  assert.equal(database.usage.turnModel(created.id, crossSession.id, crossTurn), CLAUDE_CHOSEN);
  assert.deepEqual(savedRuntime(store.get(created.id) ?? original), originalRuntime);
  report.checks.push(
    "A different provider gets its own compatible session; steering and Stop reach that exact client and turn, and usage records its selected model.",
  );

  const beforeStopPrepare = trace.length;
  const preparingDelivery = await send(created.id, "STOP-PREPARE");
  await waitFor("public Stop during preparation", () => pending.has("STOP-PREPARE"));
  await runCauseEffect(service.interrupt(created.id, crossTurn));
  assert.equal(pending.has("STOP-PREPARE"), true, "Stop for an old turn cannot cancel a new preparation.");
  assert.equal(status(preparingDelivery), "queued");
  await runCauseEffect(service.interrupt(created.id, preparingDelivery));
  assert.equal(await ended(preparingDelivery), "cancelled");
  await waitFor("preparation to abort", () => !pending.has("STOP-PREPARE"));
  await new Promise<void>((done) => setImmediate(done));
  assert.equal(trace.slice(beforeStopPrepare).filter(acquisition).length, 0);
  assert.equal(trace.filter((entry) => entry.event === "prepare-start" && entry.task === "STOP-PREPARE").length, 1);
  report.checks.push(
    "Public Stop cancels its bound preparing delivery without rerun; stale Stop leaves a newer preparation alone.",
  );

  const beforeAck = trace.length;
  const ackDelivery = await send(created.id, "ACK-DELAY");
  const acknowledgement = await waitFor("the delayed dispatch request", () => acknowledgements.get("ACK-DELAY"));
  let stopFinished = false;
  const stopping = runCauseEffect(service.interrupt(created.id, ackDelivery)).then(() => {
    stopFinished = true;
  });
  await new Promise<void>((done) => setImmediate(done));
  assert.equal(stopFinished, false, "Stop waits while the accepted dispatch has no actual turn ID.");
  assert.equal(
    trace.slice(beforeAck).some((entry) => entry.method === "turn/interrupt"),
    false,
  );
  acknowledgement.release();
  await stopping;
  assert.equal(await ended(ackDelivery), "interrupted");
  const pendingInterrupt = trace.slice(beforeAck).find((entry) => entry.method === "turn/interrupt");
  assert.equal(pendingInterrupt?.provider, "claude");
  assert.equal(pendingInterrupt?.client, acknowledgement.client);
  assert.ok(isDynamicRecord(pendingInterrupt?.params));
  assert.equal(pendingInterrupt.params.threadId, acknowledgement.threadId);
  assert.equal(pendingInterrupt.params.turnId, acknowledgement.turnId);
  assert.deepEqual(savedRuntime(store.get(created.id) ?? original), originalRuntime);
  report.checks.push(
    "Stop during unacknowledged dispatch waits for the actual turn ID, then interrupts its selected client.",
  );

  const baseClient = clients.find((client) => client.provider === "codex" && client.running);
  assert.ok(baseClient, "The saved provider has an initialized external client.");
  await Effect.runPromise(baseClient.stop());
  const beforeCold = trace.length;
  const coldDelivery = await send(created.id, "COLD-DELAY");
  await waitFor("cold-provider preparation", () => pending.has("COLD-DELAY"));
  await sleep(30);
  assert.equal(
    trace.slice(beforeCold).filter(acquisition).length,
    0,
    "A cold saved provider is not acquired before preparation selects a provider.",
  );
  assert.equal(status(coldDelivery), "queued");
  pending.get("COLD-DELAY")?.();
  assert.equal(await ended(coldDelivery), "completed");
  const coldDispatch = trace.slice(beforeCold).find((entry) => entry.method === "turn/start");
  assert.ok(coldDispatch && isDynamicRecord(coldDispatch.params));
  assert.equal(coldDispatch.provider, "claude");
  assert.equal(coldDispatch.params.model, CLAUDE_CHOSEN);
  assert.equal(coldDispatch.params.effort, "low");
  assert.deepEqual(savedRuntime(store.get(created.id) ?? original), originalRuntime);
  report.checks.push(
    "A stopped saved provider is not restarted before classification chooses a different available provider.",
  );

  const registry = new TurnRuntimeRouting(() => Effect.succeed(low));
  const deliveries = [{ id: "registry-delivery", text: "Registry binding check." }];
  await Effect.runPromise(registry.prepare(original, deliveries, () => true));
  assert.throws(() => registry.assertCurrent(original, ["replayed-other-delivery"]));
  const nativeNow = Date.now;
  const future = nativeNow() + 61_000;
  try {
    Date.now = () => future;
    assert.throws(() => registry.assertCurrent(original, ["registry-delivery"]));
  } finally {
    Date.now = nativeNow;
  }
  registry.release(original.id);
  report.checks.push("Registry replay and expired decisions cannot pass the dispatch guard.");
  report.passed = true;
} catch (error) {
  report.error = error instanceof Error ? (error.stack ?? error.message) : "The verification failed.";
  report.trace = trace;
  process.exitCode = 1;
} finally {
  await runCauseEffect(service.stop()).catch(() => {});
  database.close();
  for (const client of clients) await runCauseEffect(client.stop());
  if (originalPaths.codex === undefined) delete process.env.OPENBOT_CODEX_PATH;
  else process.env.OPENBOT_CODEX_PATH = originalPaths.codex;
  if (originalPaths.claude === undefined) delete process.env.OPENBOT_CLAUDE_PATH;
  else process.env.OPENBOT_CLAUDE_PATH = originalPaths.claude;
  await mkdir(OUT, { recursive: true });
  await writeFile(join(OUT, "report.json"), `${JSON.stringify(report, null, 2)}\n`);
  await rm(root, { recursive: true, force: true });
  process.stdout.write(`${report.passed ? "PASS" : "FAIL"} ${join(OUT, "report.json")}\n`);
  if (report.error) process.stdout.write(`${report.error}\n`);
}
