import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { isAbsolute, join, resolve } from "node:path";
import type { AgentReasoningEffort, AgentSummary, McpServerConfig } from "@openbot/contracts/ipc";
import { Effect } from "effect";
import { jevTurnRuntime } from "../src/backend/agent/jev-turn-runtime";
import { evaluateManagedJev } from "../src/backend/agent/managed-jev";
import type { PrepareTurnRuntime, TurnRuntimeChoice } from "../src/backend/agent/turn-runtime-routing";
import { AgentStore } from "../src/backend/agent-store";
import { runCauseEffect } from "../src/backend/effect-boundary";
import { OpenBotDatabase } from "../src/backend/openbot-database";

const worker = process.argv[2];
const command = process.argv[3] ?? process.execPath;
assert.ok(worker && isAbsolute(worker), "Pass the absolute pre-turn-worker.mjs path.");
assert.ok(isAbsolute(command), "The worker command is an absolute executable path.");
const OUT = resolve(import.meta.dirname, "../.openbot-build/jev-turn-runtime-e2e");
const root = await mkdtemp(join(tmpdir(), "openbot-jev-turn-runtime-"));
const database = new OpenBotDatabase(join(root, "state"));
const store = new AgentStore(join(root, "state"), join(root, "home"), database);
const manifestPath = join(root, "manifest.json");
const settingsPath = join(root, "settings.json");
const hash = (value: string) => createHash("sha256").update(value).digest("hex");

interface Trace {
  event: string;
  operation?: string;
  agentId?: string;
}

interface Step {
  name: string;
  passed: boolean;
  trace: Trace[];
  error?: string;
}

interface CatalogModel {
  id: string;
  name: string;
  defaultReasoningEffort: AgentReasoningEffort;
  supportedReasoningEfforts: AgentReasoningEffort[];
}

const report: { passed: boolean; steps: Step[]; limitations: string[] } = {
  passed: false,
  steps: [],
  limitations: [
    "Catalog, metadata and managed MCP responses use synthetic data at external service boundaries.",
    "The host redaction boundary is simulated; its task hash attestation drives the real worker without reading Hermes or credentials.",
    "Provider startup and task dispatch are checked by the separate turn-runtime-routing E2E script.",
  ],
};
let trace: Trace[] = [];

async function step(name: string, run: () => Promise<void>): Promise<void> {
  trace = [];
  try {
    await run();
    report.steps.push({ name, passed: true, trace: [...trace] });
    process.stdout.write(`PASS ${name}\n`);
  } catch (error) {
    report.steps.push({
      name,
      passed: false,
      trace: [...trace],
      error: error instanceof Error ? error.message : String(error),
    });
    throw error;
  }
}

try {
  await runCauseEffect(store.initialize());
  const agent = await runCauseEffect(
    store.createAgent({
      name: "Synthetic routing fixture",
      description: "",
      avatarSeed: "jev-turn-fixture",
      avatarHue: null,
    }),
  );
  assert.equal(agent.provider, "codex");
  const original = structuredClone(store.get(agent.id));
  const config = {
    jevRouting: {
      enabled: true,
      jev: { model: "jev-latest", minConfidence: 0.75, levels: { low: "Synthetic simple task" } },
      provider: { choose: "agent-current", accounts: { codex: "default" } },
      tiers: { low: { model: { newest: { family: "synthetic-small" } }, effort: "low" } },
      metadata: { serviceFor: { codex: "synthetic" }, maxAgeMinutes: 10 },
    },
  };
  const manifest = { command, worker, settings: settingsPath, agentIds: [agent.id] };
  const originalManifestText = JSON.stringify(manifest);
  await writeFile(manifestPath, originalManifestText);
  await writeFile(settingsPath, JSON.stringify(config));
  const lowModel: CatalogModel = {
    id: "synthetic-small-current",
    name: "Synthetic small current",
    defaultReasoningEffort: "low",
    supportedReasoningEfforts: ["low", "medium", "high"],
  };
  const catalog = {
    preferredProvider: "codex",
    providers: [
      {
        provider: "codex",
        defaultModel: agent.model,
        models: [lowModel],
        accounts: [
          { id: "default", state: "connected" },
          { id: "work", state: "connected" },
        ],
      },
    ],
  };
  const lowRelease = {
    release_date: "2026-01-02",
    family: "synthetic-small",
    tool_call: true,
    modalities: { output: ["text"] },
  };
  const metadata = {
    synthetic: {
      models: {
        [lowModel.id]: lowRelease,
      },
    },
  };
  const server: McpServerConfig = {
    id: "synthetic-composio",
    name: "Composio fixture",
    transport: "http",
    enabled: true,
    command: "",
    args: [],
    env: [],
    envPassthrough: [],
    workingDirectory: "",
    url: "https://connect.composio.dev/mcp",
    headers: [],
  };
  let confidence = 0.99;
  let evaluationError = false;
  let rootRedacts = false;
  let providerAvailable = true;
  const allowedAccounts = new Set(["default"]);
  const assertChoice = (_owner: AgentSummary, choice: TurnRuntimeChoice) => {
    trace.push({ event: "validate-choice" });
    assert.ok(providerAvailable && choice.provider === "codex", "The selected provider remains available.");
    assert.ok(allowedAccounts.has(choice.providerAccountId ?? "default"), "The chosen account remains authorized.");
    assert.ok(
      lowModel.supportedReasoningEfforts.includes(choice.reasoningEffort),
      "The model supports the chosen effort.",
    );
  };
  const prepare = jevTurnRuntime(manifestPath, {
    redact: (text) => {
      trace.push({ event: "private-gate" });
      return rootRedacts ? "[redacted]" : text.replace("SENSITIVE-FIXTURE", "[redacted]");
    },
    listModels: (agentId) => {
      trace.push({ event: "catalog", agentId });
      return structuredClone(catalog);
    },
    metadata: () =>
      Effect.sync(() => {
        trace.push({ event: "metadata" });
        return structuredClone(metadata);
      }),
    composio: (agentId, args) =>
      evaluateManagedJev(agentId, args, {
        servers: () => [server],
        call: (_config, name, parameters) =>
          Effect.sync(() => {
            trace.push({ event: "managed-mcp", operation: name, agentId });
            if (name === "COMPOSIO_SEARCH_TOOLS")
              return {
                result: {
                  content: [
                    {
                      type: "text",
                      text: JSON.stringify({
                        successful: true,
                        data: {
                          results: [{ primary_tool_slugs: ["JEV_EVALUATE_STATE"] }],
                          toolkit_connection_statuses: [
                            {
                              toolkit: "jev",
                              has_active_connection: true,
                              accounts: [{ id: "synthetic-managed-account", status: "ACTIVE", is_default: true }],
                            },
                          ],
                          tool_schemas: {
                            JEV_EVALUATE_STATE: { hasFullSchema: true, input_schema: { type: "object" } },
                          },
                          session: { id: "synthetic-session" },
                        },
                        error: null,
                      }),
                    },
                  ],
                },
              };
            assert.equal(name, "COMPOSIO_MULTI_EXECUTE_TOOL", "Only the managed Jev execution tool follows search.");
            assert.equal(parameters.session_id, "synthetic-session");
            assert.equal(parameters.sync_response_to_workbench, false);
            assert.deepEqual(parameters.tools, [
              { tool_slug: "JEV_EVALUATE_STATE", arguments: args, account: "synthetic-managed-account" },
            ]);
            const response = evaluationError
              ? { successful: false, error: "synthetic managed evaluation failure" }
              : {
                  successful: true,
                  data: {
                    answers: { difficulty: { type: "choice", choice: "low", confidence } },
                    model: "jev-synthetic",
                  },
                };
            return {
              result: {
                content: [
                  {
                    type: "text",
                    text: JSON.stringify({
                      successful: true,
                      data: {
                        results: [{ response, tool_slug: "JEV_EVALUATE_STATE", index: 0 }],
                        total_count: 1,
                        success_count: evaluationError ? 0 : 1,
                        error_count: evaluationError ? 1 : 0,
                        session: { id: "synthetic-session", instructions: "Synthetic envelope fixture" },
                      },
                      error: null,
                    }),
                  },
                ],
              },
            };
          }),
      }),
    validateChoice: assertChoice,
  });
  const request = (task: string): Parameters<PrepareTurnRuntime>[0] => ({
    agent,
    deliveryIds: ["synthetic-delivery"],
    task,
    binding: {
      agentId: agent.id,
      deliveryIds: ["synthetic-delivery"],
      taskSha256: hash(task),
      configRevision: hash(JSON.stringify(agent)),
      expiresAt: Date.now() + 60_000,
    },
    signal: new AbortController().signal,
  });
  const run = (task: string) => Effect.runPromise(prepare(request(task)));
  const assertProfile = () => assert.deepEqual(store.get(agent.id), original, "The saved agent profile is unchanged.");

  await step("Manifest scope is false before initialization and excludes unlisted agents", async () => {
    assert.ok(prepare.appliesTo);
    assert.equal(prepare.appliesTo(agent.id), false);
    assert.equal(prepare.appliesTo("unlisted-synthetic-agent"), false);
    assert.ok(prepare.initialize);
    await Effect.runPromise(prepare.initialize());
    assert.equal(prepare.appliesTo(agent.id), true);
    assert.equal(prepare.appliesTo("unlisted-synthetic-agent"), false);
    assert.deepEqual(trace, []);
    assertProfile();
  });

  await step("Real worker selects a model and effort through the managed Jev envelope", async () => {
    const choice = await run("Synthetic fixture: rename a temporary variable.");
    assert.deepEqual(choice, {
      provider: "codex",
      model: lowModel.id,
      reasoningEffort: "low",
      providerAccountId: "default",
    });
    assert.equal(trace[0]?.event, "private-gate");
    assert.ok(
      trace.findIndex((entry) => entry.event === "catalog") < trace.findIndex((entry) => entry.event === "managed-mcp"),
    );
    assert.deepEqual(
      trace.filter((entry) => entry.event === "managed-mcp").map((entry) => entry.operation),
      ["COMPOSIO_SEARCH_TOOLS", "COMPOSIO_MULTI_EXECUTE_TOOL"],
    );
    assert.equal(trace.filter((entry) => entry.event === "validate-choice").length, 1);
    assertProfile();
  });

  await step("The accepted settings and manifest are revalidated before acquisition or dispatch", async () => {
    assert.ok(prepare.validate);
    await Effect.runPromise(prepare.validate(agent.id));
    config.jevRouting.jev.minConfidence = 0.8;
    await writeFile(settingsPath, JSON.stringify(config));
    await assert.rejects(Effect.runPromise(prepare.validate(agent.id)));
    config.jevRouting.jev.minConfidence = 0.75;
    await writeFile(settingsPath, JSON.stringify(config));
    await writeFile(manifestPath, `${originalManifestText}\n`);
    await assert.rejects(Effect.runPromise(prepare.validate(agent.id)));
    await writeFile(manifestPath, originalManifestText);
    await Effect.runPromise(prepare.validate(agent.id));
    assertProfile();
  });

  await step("Host redaction stops all child and managed tool requests", async () => {
    rootRedacts = true;
    try {
      assert.equal(await run("Synthetic fixture requiring host redaction."), null);
    } finally {
      rootRedacts = false;
    }
    assert.deepEqual(
      trace.map((entry) => entry.event),
      ["private-gate"],
    );
    assertProfile();
  });

  await step("Sensitive task input is stopped before worker catalog or classifier requests", async () => {
    assert.equal(await run("Synthetic SENSITIVE-FIXTURE text."), null);
    assert.deepEqual(
      trace.map((entry) => entry.event),
      ["private-gate"],
    );
    assertProfile();
  });

  await step("Low confidence and managed evaluation errors refuse routing", async () => {
    confidence = 0.2;
    await assert.rejects(run("Synthetic low-confidence fixture."));
    confidence = 0.99;
    evaluationError = true;
    try {
      await assert.rejects(run("Synthetic managed-error fixture."));
    } finally {
      evaluationError = false;
    }
    assert.equal(trace.filter((entry) => entry.operation === "COMPOSIO_MULTI_EXECUTE_TOOL").length, 2);
    assert.equal(trace.filter((entry) => entry.event === "validate-choice").length, 0);
    assertProfile();
  });

  await step("A provider that loses access before acceptance is refused", async () => {
    providerAvailable = false;
    try {
      await assert.rejects(run("Synthetic provider access change."));
    } finally {
      providerAvailable = true;
    }
    assert.equal(trace.filter((entry) => entry.event === "validate-choice").length, 1);
    assertProfile();
  });

  await step("A selected account outside current authorization is refused", async () => {
    config.jevRouting.provider.accounts.codex = "work";
    await writeFile(settingsPath, JSON.stringify(config));
    try {
      await assert.rejects(run("Synthetic account authorization fixture."));
    } finally {
      config.jevRouting.provider.accounts.codex = "default";
      await writeFile(settingsPath, JSON.stringify(config));
    }
    assert.equal(trace.filter((entry) => entry.event === "validate-choice").length, 1);
    assertProfile();
  });

  await step("Unsupported effort excludes the model without selecting a fallback", async () => {
    lowModel.supportedReasoningEfforts = ["high"];
    try {
      await assert.rejects(run("Synthetic unsupported-effort fixture."));
    } finally {
      lowModel.supportedReasoningEfforts = ["low", "medium", "high"];
    }
    assert.equal(trace.filter((entry) => entry.event === "validate-choice").length, 0);
    assertProfile();
  });

  await step("Fresh capabilities remain mandatory for model selection", async () => {
    lowRelease.tool_call = false;
    try {
      await assert.rejects(run("Synthetic missing-capability fixture."));
    } finally {
      lowRelease.tool_call = true;
    }
    assert.equal(trace.filter((entry) => entry.event === "metadata").length, 1);
    assert.equal(trace.filter((entry) => entry.event === "validate-choice").length, 0);
    assertProfile();
  });

  await step("No request mutates the saved profile or invokes an agent turn", async () => {
    assertProfile();
    assert.equal(await readFile(manifestPath, "utf8"), originalManifestText);
    assert.ok(
      report.steps
        .flatMap((entry) => entry.trace)
        .every(
          (entry) =>
            entry.event !== "managed-mcp" ||
            ["COMPOSIO_SEARCH_TOOLS", "COMPOSIO_MULTI_EXECUTE_TOOL"].includes(entry.operation ?? ""),
        ),
    );
  });
  report.passed = true;
} finally {
  database.close();
  await rm(root, { recursive: true, force: true });
  await mkdir(OUT, { recursive: true });
  await writeFile(join(OUT, "report.json"), `${JSON.stringify(report, null, 2)}\n`);
  process.stdout.write(`Report: ${join(OUT, "report.json")}\n`);
}
