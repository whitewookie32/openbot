import { spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { dirname, isAbsolute } from "node:path";
import { createInterface } from "node:readline";
import { AGENT_PROVIDERS, AGENT_REASONING_EFFORTS, type AgentSummary } from "@openbot/contracts/ipc";
import { Effect, Schema } from "effect";
import type { AgentProvider } from "../agent-client";
import type { PrepareTurnRuntime, TurnRuntimeChoice } from "./turn-runtime-routing";

const Text = Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(16_384));
const Manifest = Schema.Struct({
  command: Text,
  args: Schema.optionalKey(Schema.Array(Text)),
  worker: Text,
  settings: Text,
  agentIds: Schema.Array(Text),
  refreshDirectory: Schema.optionalKey(Text),
});
const Binding = Schema.Struct({
  agentId: Text,
  deliveryIds: Schema.Array(Text),
  taskSha256: Text,
  configRevision: Text,
  expiresAt: Schema.Number,
});
const WorkerRequest = Schema.Struct({
  kind: Schema.Literal("request"),
  id: Text,
  name: Schema.Literals(["listModels", "composio", "modelMetadata"]),
  arguments: Schema.Unknown,
  binding: Binding,
  configSha256: Text,
});
const WorkerResult = Schema.Struct({
  kind: Schema.Literal("result"),
  id: Text,
  binding: Binding,
  configSha256: Text,
  report: Schema.Unknown,
});
const WorkerError = Schema.Struct({ kind: Schema.Literal("error"), id: Text, reason: Text });
const Message = Schema.Union([WorkerRequest, WorkerResult, WorkerError]);
const ListModelsArguments = Schema.Struct({
  provider: Schema.optionalKey(Schema.Literals(AGENT_PROVIDERS)),
  query: Schema.optionalKey(Text),
});
const JevEvaluationArguments = Schema.Struct({
  model: Text,
  state: Schema.Struct({ task: Schema.String }),
  questions: Schema.Struct({
    difficulty: Schema.Struct({
      type: Schema.Literal("choice"),
      criteria: Schema.Record(Schema.String, Text),
      instructions: Schema.optionalKey(Text),
    }),
  }),
});
export type JevEvaluationArguments = typeof JevEvaluationArguments.Type;
const ComposioArguments = Schema.Struct({
  toolSlug: Schema.Literal("JEV_EVALUATE_STATE"),
  arguments: JevEvaluationArguments,
});
const MetadataArguments = Schema.Struct({ url: Schema.Literal("https://models.dev/api.json") });
const Plan = Schema.Struct({
  apply: Schema.Literal(true),
  effort: Schema.Literals(AGENT_REASONING_EFFORTS),
  settings: Schema.Struct({
    provider: Schema.Literals(AGENT_PROVIDERS),
    model: Text,
    reasoningEffort: Schema.optionalKey(Schema.Literals(AGENT_REASONING_EFFORTS)),
  }),
});
const RoutedReport = Schema.Struct({ plan: Plan });
const SensitiveReport = Schema.Struct({ stage: Schema.Literal("gate"), reason: Schema.Literal("sensitive-task") });
const RoutingSettings = Schema.Struct({
  jevRouting: Schema.Struct({
    enabled: Schema.optionalKey(Schema.Boolean),
    jev: Schema.Struct({
      model: Schema.optionalKey(Text),
      levels: Schema.Record(Schema.String, Text),
      instructions: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(16_384))),
    }),
    provider: Schema.Struct({ accounts: Schema.optionalKey(Schema.Record(Schema.String, Text)) }),
  }),
});
const decodeManifest = Schema.decodeUnknownSync(Manifest);
const decodeMessage = Schema.decodeUnknownSync(Message);
const decodeListModels = Schema.decodeUnknownSync(ListModelsArguments);
const decodeComposio = Schema.decodeUnknownSync(ComposioArguments);
const decodeMetadata = Schema.decodeUnknownSync(MetadataArguments);
const decodeReport = Schema.decodeUnknownSync(RoutedReport);
const decodeSettings = Schema.decodeUnknownSync(RoutingSettings);
const decodeJson = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Unknown));
const hash = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
const MAX_PROTOCOL_BYTES = 32 * 1024 * 1024;
const MAX_REQUESTS = 200;
const MAX_ACCEPTED_CONFIGURATIONS = 256;

interface AcceptedConfiguration {
  manifestText: string;
  settingsPath: string;
  settingsSha256: string;
  expiresAt: number;
}

export interface JevTurnRuntimePorts {
  listModels(agentId: string, args: { provider?: AgentProvider; query?: string }): unknown;
  composio(agentId: string, args: JevEvaluationArguments): Effect.Effect<unknown, unknown>;
  metadata(): Effect.Effect<unknown, unknown>;
  validateChoice(agent: AgentSummary, choice: TurnRuntimeChoice): void;
  redact(text: string): string;
}

export class JevTurnRuntimeFailed extends Schema.TaggedError<JevTurnRuntimeFailed>()("JevTurnRuntimeFailed", {
  reason: Schema.String,
}) {}

export function jevTurnRuntime(manifestPath: string, ports: JevTurnRuntimePorts): PrepareTurnRuntime {
  const accepted = new Map<string, AcceptedConfiguration>();
  const allowedAgentIds = new Set<string>();
  let initialized = false;
  const initialize = () =>
    Effect.gen(function* () {
      if (initialized) return;
      if (!isAbsolute(manifestPath))
        return yield* new JevTurnRuntimeFailed({ reason: "turn-router-path-must-be-absolute" });
      const manifest = yield* Effect.tryPromise({
        try: async () => decodeManifest(decodeJson(await readFile(manifestPath, "utf8"))),
        catch: () => new JevTurnRuntimeFailed({ reason: "turn-router-manifest-invalid" }),
      });
      for (const agentId of manifest.agentIds) allowedAgentIds.add(agentId);
      initialized = true;
    });
  const appliesTo = (agentId: string) => initialized && allowedAgentIds.has(agentId);
  const prepare: PrepareTurnRuntime = (request) =>
    Effect.gen(function* () {
      accepted.delete(request.agent.id);
      if (ports.redact(request.task) !== request.task) return null;
      const rawManifest = yield* Effect.tryPromise({
        try: () => readFile(manifestPath, "utf8"),
        catch: () => new JevTurnRuntimeFailed({ reason: "turn-router-manifest-unreadable" }),
      });
      const manifest = yield* Effect.try({
        try: () => decodeManifest(JSON.parse(rawManifest)),
        catch: () => new JevTurnRuntimeFailed({ reason: "turn-router-manifest-invalid" }),
      });
      if (!manifest.agentIds.includes(request.agent.id)) return null;
      if (
        ![manifestPath, manifest.command, manifest.worker, manifest.settings].every(isAbsolute) ||
        (manifest.refreshDirectory !== undefined && !isAbsolute(manifest.refreshDirectory))
      )
        return yield* new JevTurnRuntimeFailed({ reason: "turn-router-path-must-be-absolute" });
      const config = yield* Effect.tryPromise({
        try: async () => decodeJson(await readFile(manifest.settings, "utf8")),
        catch: () => new JevTurnRuntimeFailed({ reason: "turn-router-settings-unreadable" }),
      });
      const configured = yield* Effect.try({
        try: () => decodeSettings(config),
        catch: () => new JevTurnRuntimeFailed({ reason: "turn-router-settings-invalid" }),
      });
      if (configured.jevRouting.enabled === false) return null;
      const expectedEvaluationArguments: JevEvaluationArguments = {
        model: configured.jevRouting.jev.model ?? "jev-latest",
        state: { task: request.task.slice(0, 6000) },
        questions: {
          difficulty: {
            type: "choice",
            criteria: configured.jevRouting.jev.levels,
            instructions:
              configured.jevRouting.jev.instructions ??
              "Choose the minimum difficulty level that the task needs. Judge difficulty only; never grant tools, permissions or credentials.",
          },
        },
      };
      const choice = yield* Effect.tryPromise({
        try: (effectSignal) =>
          new Promise<TurnRuntimeChoice | null>((resolve, reject) => {
            const lifetime = new AbortController();
            const signal = AbortSignal.any([request.signal, effectSignal, lifetime.signal]);
            if (signal.aborted || Date.now() >= request.binding.expiresAt) {
              reject(new JevTurnRuntimeFailed({ reason: "turn-router-preparation-cancelled-or-expired" }));
              return;
            }
            const invocationId = randomUUID();
            const configSha256 = hash(config);
            const bindingHash = hash(request.binding);
            let bytes = 0;
            let requests = 0;
            let classified = false;
            let catalogRead = false;
            let metadataRead = false;
            let responding = false;
            let settled = false;
            let received = false;
            let finalizing = false;
            let closeCode: number | null | undefined;
            let result: TurnRuntimeChoice | null = null;
            const usedIds = new Set<string>();
            const child = spawn(manifest.command, [...(manifest.args ?? []), manifest.worker], {
              cwd: dirname(manifest.worker),
              env: { PATH: process.env.PATH ?? "/usr/bin:/bin", LANG: "en_US.UTF-8" },
              stdio: ["pipe", "pipe", "pipe"],
              shell: false,
              signal,
            });
            const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
            const timer = setTimeout(
              () => fail("turn-router-preparation-expired"),
              request.binding.expiresAt - Date.now(),
            );
            const cleanup = () => {
              clearTimeout(timer);
              lifetime.abort();
              lines.close();
              child.stdin.end();
              if (child.exitCode === null && child.signalCode === null) child.kill("SIGTERM");
            };
            const fail = (reason: string) => {
              if (settled) return;
              settled = true;
              cleanup();
              reject(new JevTurnRuntimeFailed({ reason }));
            };
            const settleAfterClose = () => {
              if (settled || closeCode === undefined) return;
              if (closeCode !== 0) {
                fail("turn-router-worker-incomplete");
                return;
              }
              if (finalizing && responding) return;
              if (!received || responding) {
                fail("turn-router-worker-incomplete");
                return;
              }
              settled = true;
              cleanup();
              resolve(result);
            };
            child.on("error", () => fail("turn-router-worker-failed"));
            child.stdin.on("error", () => fail("turn-router-worker-closed-input"));
            child.stderr.on("data", (chunk: Buffer) => {
              bytes += chunk.byteLength;
              if (bytes > MAX_PROTOCOL_BYTES) fail("turn-router-output-limit");
            });
            child.stdout.on("data", (chunk: Buffer) => {
              bytes += chunk.byteLength;
              if (bytes > MAX_PROTOCOL_BYTES) fail("turn-router-output-limit");
            });
            child.once("close", (code) => {
              closeCode = code;
              settleAfterClose();
            });
            lines.on("line", (line) => {
              if (settled) return;
              if (responding || received) {
                fail("turn-router-protocol-order");
                return;
              }
              responding = true;
              void (async () => {
                const message = decodeMessage(JSON.parse(line));
                if (message.kind === "error") throw new Error("turn-router-worker-declined");
                if (hash(message.binding) !== bindingHash || message.configSha256 !== configSha256)
                  throw new Error("turn-router-binding-mismatch");
                if (signal.aborted || Date.now() >= request.binding.expiresAt)
                  throw new Error("turn-router-preparation-expired");
                if (message.kind === "result") {
                  finalizing = true;
                  if (message.id !== invocationId) throw new Error("turn-router-invocation-mismatch");
                  if (Schema.is(SensitiveReport)(message.report)) result = null;
                  else {
                    if (!classified || !catalogRead || !metadataRead)
                      throw new Error("turn-router-missing-fresh-inputs");
                    const report = decodeReport(message.report);
                    const provider = report.plan.settings.provider;
                    result = {
                      provider,
                      model: report.plan.settings.model,
                      reasoningEffort: report.plan.settings.reasoningEffort ?? report.plan.effort,
                      providerAccountId:
                        configured.jevRouting.provider.accounts?.[provider] ??
                        (provider === request.agent.provider ? request.agent.providerAccountId : undefined) ??
                        "default",
                    };
                    ports.validateChoice(request.agent, result);
                  }
                  const currentConfig = decodeJson(await readFile(manifest.settings, "utf8"));
                  if (hash(currentConfig) !== configSha256 || (await readFile(manifestPath, "utf8")) !== rawManifest)
                    throw new Error("turn-router-configuration-changed");
                  if (signal.aborted || Date.now() >= request.binding.expiresAt)
                    throw new Error("turn-router-preparation-expired");
                  received = true;
                  child.stdin.end();
                  return;
                }
                requests += 1;
                if (requests > MAX_REQUESTS || usedIds.has(message.id)) throw new Error("turn-router-request-replayed");
                usedIds.add(message.id);
                let answer: unknown;
                switch (message.name) {
                  case "listModels":
                    answer = ports.listModels(request.agent.id, decodeListModels(message.arguments));
                    catalogRead = true;
                    break;
                  case "composio": {
                    const args = decodeComposio(message.arguments);
                    if (
                      classified ||
                      !catalogRead ||
                      !metadataRead ||
                      hash(args.arguments) !== hash(expectedEvaluationArguments)
                    )
                      throw new Error("turn-router-classification-request-mismatch");
                    classified = true;
                    answer = await Effect.runPromise(ports.composio(request.agent.id, args.arguments), { signal });
                    break;
                  }
                  case "modelMetadata":
                    decodeMetadata(message.arguments);
                    answer = await Effect.runPromise(ports.metadata(), { signal });
                    metadataRead = true;
                    break;
                }
                if (signal.aborted || Date.now() >= request.binding.expiresAt)
                  throw new Error("turn-router-preparation-expired");
                const reply = JSON.stringify({ kind: "reply", id: message.id, result: answer });
                if (Buffer.byteLength(reply) > MAX_PROTOCOL_BYTES) throw new Error("turn-router-input-limit");
                child.stdin.write(`${reply}\n`);
              })()
                .catch(() => fail("turn-router-response-or-managed-tool-failed"))
                .finally(() => {
                  responding = false;
                  settleAfterClose();
                });
            });
            child.stdin.write(
              `${JSON.stringify({
                id: invocationId,
                task: request.task,
                config,
                current: request.agent,
                binding: request.binding,
                egressCheckedTaskSha256: request.binding.taskSha256,
                ...(manifest.refreshDirectory ? { refreshDirectory: manifest.refreshDirectory } : {}),
              })}\n`,
            );
          }),
        catch: () => new JevTurnRuntimeFailed({ reason: "turn-router-preparation-failed" }),
      });
      if (choice !== null) {
        for (const [agentId, snapshot] of accepted) if (Date.now() >= snapshot.expiresAt) accepted.delete(agentId);
        if (accepted.size >= MAX_ACCEPTED_CONFIGURATIONS)
          return yield* new JevTurnRuntimeFailed({ reason: "turn-router-configuration-capacity" });
        accepted.set(request.agent.id, {
          manifestText: rawManifest,
          settingsPath: manifest.settings,
          settingsSha256: hash(config),
          expiresAt: request.binding.expiresAt,
        });
      }
      return choice;
    });
  const validate = (agentId: string) =>
    Effect.gen(function* () {
      const snapshot = accepted.get(agentId);
      if (!snapshot) return;
      const unchanged = yield* Effect.tryPromise({
        try: async () =>
          Date.now() < snapshot.expiresAt &&
          (await readFile(manifestPath, "utf8")) === snapshot.manifestText &&
          hash(decodeJson(await readFile(snapshot.settingsPath, "utf8"))) === snapshot.settingsSha256,
        catch: () => new JevTurnRuntimeFailed({ reason: "turn-router-configuration-unreadable" }),
      });
      if (!unchanged) return yield* new JevTurnRuntimeFailed({ reason: "turn-router-configuration-changed" });
    });
  return Object.assign(prepare, { validate, initialize, appliesTo });
}
