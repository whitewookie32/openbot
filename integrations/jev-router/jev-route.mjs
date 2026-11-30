#!/usr/bin/env node
// OpenBot port of pi-jev-router: classify a task with the JEV router, then run it on an OpenBot agent
// with the tier's model AND reasoning effort, restoring the agent's settings afterwards.
// No supported per-turn hook (like Pi's before_agent_start) was found in OpenBot's local scripts
// API, so this wraps one turn from outside with that API (the one openbot-cli uses):
// POST /v1/agents/:id/settings, POST .../messages, GET .../deliveries/:id, GET .../pending.
// Dry run unless --apply.
import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { chooseProvider, parseCatalog, routeTable, selectModel } from "./catalog.mjs";
import { parseReleases } from "./releases.mjs";

const here = dirname(fileURLToPath(import.meta.url));
const expand = (p) => (p === "~" ? homedir() : p.startsWith("~/") ? join(homedir(), p.slice(2)) : p);

/** Router settings: Jev levels (the tiers), provider policy, and per-tier model/effort selectors. */
export function parseConfig(raw) {
  const r = raw?.jevRouting;
  if (!r || r.enabled === false) return undefined;
  const levels = r.jev?.levels;
  if (!levels || typeof levels !== "object" || Object.keys(levels).length === 0) return undefined;
  const min = r.jev.minConfidence ?? 0.75;
  const maxAge = r.metadata?.maxAgeMinutes ?? 10;
  if (!Number.isFinite(min) || min < 0 || min > 1 || !Number.isFinite(maxAge) || maxAge <= 0) return undefined;
  for (const name of Object.keys(levels)) if (!r.tiers?.[name]) return undefined; // every level needs a tier rule
  if (!r.provider?.choose) return undefined;
  return {
    jev: { model: r.jev.model ?? "jev-latest", levels, minConfidence: min, instructions: r.jev.instructions },
    provider: r.provider,
    tiers: r.tiers,
    metadata: { serviceFor: r.metadata?.serviceFor ?? {}, maxAgeMinutes: maxAge },
    hermesSource: expand(r.hermesSource ?? process.env.HERMES_AGENT_SOURCE ?? "~/.hermes/hermes-agent"),
  };
}

/** Decision (from Jev) + live catalog + provider policy -> settings to apply, or why not. */
export function plan(config, catalog, decision, current, meta) {
  if (!decision || decision.status !== "routed") return { apply: false, reason: decision?.reason ?? "no-decision" };
  const tier = config.tiers[decision.tier];
  if (!tier) return { apply: false, reason: "unknown-tier" };
  const { provider, accountId, tried } = chooseProvider(catalog, config.provider, current);
  if (!provider) return { apply: false, reason: "no-available-provider", tried };
  const pick = selectModel(catalog, provider, tier, meta, accountId);
  if (!pick.ok) {
    const { ok, ...why } = pick;
    return { apply: false, provider, tier: decision.tier, ...why };
  }
  return { apply: true, tier: decision.tier, settings: pick.settings, effort: pick.effort, ...(pick.release ? { release: pick.release } : {}), ...(tried.length ? { skippedProviders: tried } : {}) };
}

function run(cmd, args, input, env, ms, signal) {
  return new Promise((resolve, reject) => {
    const c = spawn(cmd, args, { env, stdio: ["pipe", "pipe", "ignore"], signal });
    let out = "";
    const fail = (error) => { clearTimeout(timer); c.kill(); reject(error); };
    const timer = setTimeout(() => fail(new Error("timeout")), ms);
    c.stdout.on("data", (d) => (out += d));
    c.on("error", fail);
    c.stdin.on("error", fail);
    c.on("close", (code) => { clearTimeout(timer); code === 0 ? resolve(out) : reject(new Error(`exit ${code}`)); });
    c.stdin.end(input);
  });
}

/** True unless Hermes's redactor clears the task (fails safe: any error counts as sensitive). */
export async function sensitive(config, task, signal) {
  try {
    const out = await run(process.env.JEV_PYTHON ?? "python3", ["-I", join(here, "jev_standalone_bridge.py")], JSON.stringify({ message: task }),
      { ...process.env, HERMES_AGENT_SOURCE: config.hermesSource }, 30000, signal);
    return JSON.parse(out).sensitive !== false;
  } catch {
    return true;
  }
}

const ENDED = new Set(["completed", "failed", "interrupted", "cancelled"]);

/**
 * OpenBot's automation API has no read of an agent's model: GET /v1/agents returns id, name and
 * routines only, and POST /settings refuses a body without provider, model, reasoningEffort or
 * providerAccountId. So the settings to restore must be supplied, and are checked before any change.
 */
export function restoreSnapshot(value) {
  const str = (v) => typeof v === "string" && v.length > 0;
  if (!(value && str(value.provider) && str(value.model) && str(value.reasoningEffort)))
    throw new Error("restore settings need provider, model and reasoningEffort");
  return { provider: value.provider, model: value.model, reasoningEffort: value.reasoningEffort };
}

async function connection() {
  const dir = process.env.OPENBOT_AUTOMATION_DIR ?? join(homedir(), "Library", "Application Support", "OpenBot", "automation");
  const [url, token] = await Promise.all(["url", "token"].map((f) => readFile(join(dir, f), "utf8")));
  return { url: url.trim(), token: token.trim() };
}

async function api(target, method, path, body) {
  const r = await fetch(target.url + path, {
    method,
    headers: { authorization: `Bearer ${target.token}`, ...(body ? { "content-type": "application/json" } : {}) },
    ...(body ? { body: JSON.stringify(body) } : {}),
    signal: AbortSignal.timeout(30000),
  });
  const v = await r.json().catch(() => null);
  if (!r.ok) throw new Error(v?.error ?? `HTTP ${r.status}`);
  return v;
}

async function findAgent(target, ref) {
  const agents = await api(target, "GET", "/v1/agents");
  const agent = agents.find((a) => a.id === ref) ?? agents.find((a) => a.name?.toLowerCase() === ref.toLowerCase());
  if (!agent) throw new Error("agent not found or Local scripts off");
  return agent;
}

export async function restore(target, agentId, snapshot) {
  const back = await api(target, "POST", `/v1/agents/${encodeURIComponent(agentId)}/settings`, snapshot);
  return back.provider === snapshot.provider && back.model === snapshot.model && back.reasoningEffort === snapshot.reasoningEffort;
}

/**
 * Apply the tier, send the task, wait (bounded) for it to end, then restore. Restores only when the
 * delivery has ended; while a person must answer, or after the wait limit, the tier stays and the
 * result carries the restore settings for `jev-route.mjs restore`.
 */
export async function routedRun(target, agentRef, task, settings, restoreTo, { pollMs = 2000, maxWaitMs = 30 * 60000, now = Date.now } = {}) {
  const snapshot = restoreSnapshot(restoreTo); // before any change
  const agent = await findAgent(target, agentRef);
  const base = `/v1/agents/${encodeURIComponent(agent.id)}`;
  const applied = await api(target, "POST", `${base}/settings`, settings);
  let delivery;
  try {
    const receipt = await api(target, "POST", `${base}/messages`, { text: task, clientMessageId: `jev-${randomUUID()}` });
    delivery = receipt.deliveries.find((x) => x.recipientAgentId === agent.id);
    if (!delivery) throw new Error("OpenBot did not queue the message");
  } catch (error) {
    await restore(target, agent.id, snapshot); // nothing was queued: put it back at once
    throw error;
  }
  const deadline = now() + maxWaitMs;
  for (;;) {
    const d = await api(target, "GET", `${base}/deliveries/${encodeURIComponent(delivery.id)}`);
    if (ENDED.has(d.status)) return { state: "ended", applied, delivery: d, restored: await restore(target, agent.id, snapshot) };
    const pending = await api(target, "GET", `${base}/pending`);
    if (pending.prompts.length + pending.approvals.length + pending.browserTakeovers.length > 0)
      return { state: "needs-person", applied, delivery: d, restored: false, restore: snapshot };
    if (now() >= deadline) return { state: "timed-out", applied, delivery: d, restored: false, restore: snapshot };
    await new Promise((r) => setTimeout(r, Math.min(pollMs, Math.max(0, deadline - now()))));
  }
}

function flag(args, name) {
  const i = args.indexOf(name);
  return i >= 0 ? args.splice(i, 2)[1] : undefined;
}

/** "provider/model/effort"; the model may itself contain "/" (e.g. opencode/beam-free). */
export function parseTriple(v) {
  const parts = (v ?? "").split("/");
  return restoreSnapshot({ provider: parts[0], model: parts.slice(1, -1).join("/"), reasoningEffort: parts.length > 2 ? parts.at(-1) : "" });
}

const readJson = async (f) => JSON.parse(await readFile(f, "utf8"));

const USAGE = `usage:
  jev-route.mjs table <config.json> --catalog list_models.json[,…] [--metadata models-dev.json]   review only
  jev-route.mjs restore <agent> provider/model/effort
Routing itself runs through orchestrate.mjs (routeTask) with a host adapter: no saved catalog or Jev files.`;

async function main() {
  const args = process.argv.slice(2);
  const cmd = args.shift();
  const out = (v) => console.log(JSON.stringify(v));
  if (cmd === "restore") {
    const target = await connection();
    const agent = await findAgent(target, args[0] ?? "");
    return out({ restored: await restore(target, agent.id, parseTriple(args[1])) });
  }
  const catalogFiles = flag(args, "--catalog");
  const metadataFile = flag(args, "--metadata");
  if (cmd !== "table" || !args[0] || !catalogFiles) { console.error(USAGE); process.exit(2); }
  const config = parseConfig(await readJson(args[0]));
  if (!config) return out({ reason: "invalid-or-disabled-settings" });
  const catalog = parseCatalog((await Promise.all(catalogFiles.split(",").map(readJson))).flatMap((j) => j.results ?? j));
  const meta = metadataFile ? { releases: parseReleases(await readJson(metadataFile)), serviceFor: config.metadata.serviceFor } : undefined;
  out(routeTable(catalog, config.tiers, meta));
}

if (process.argv[1] === fileURLToPath(import.meta.url)) main();
