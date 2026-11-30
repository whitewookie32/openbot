// One routed task, end to end, with no saved files: fresh OpenBot catalog, fresh release metadata,
// fresh Jev answer for this exact task, then plan (and, only when asked, run and restore).
//
// OpenBot gives a standalone process no documented way to call agent tools (openbot.list_models) or
// the agent's Composio MCP tools, so those come in through a host adapter that the caller injects:
//
//   host.listModels(args)            -> result of openbot.list_models(args)               (required)
//   host.composio(toolSlug, args)    -> per-tool result of COMPOSIO_MULTI_EXECUTE_TOOL     (required)
//                                        ({ successful, data, error }), Composio's managed Jev connection
//   host.modelMetadata()             -> models.dev JSON (default: fetch MODELS_DEV_URL)     (optional)
//   host.openbot                     -> { url, token } of OpenBot's local scripts server   (apply only)
//   host.now()                       -> ms clock (default Date.now)                         (optional)
//
// An OpenBot agent session can satisfy listModels and composio with its own tool calls; wiring that
// into a running agent (a plugin, an MCP server or an OpenBot feature that exposes them to a
// process) is the live integration still required.

import { createHash } from "node:crypto";
import { parseCatalog } from "./catalog.mjs";
import { evaluateArgs, parseEvaluation } from "./jev-composio.mjs";
import { plan, routedRun, sensitive } from "./jev-route.mjs";
import { MODELS_DEV_URL, parseReleases } from "./releases.mjs";

const sha256 = (v) => createHash("sha256").update(typeof v === "string" ? v : JSON.stringify(v)).digest("hex");
// Query words that list_models matches in model ids; tried until each provider's list is complete.
const QUERIES = ["-", "/", ".", ..."abcdefghijklmnopqrstuvwxyz0123456789"];

/**
 * The complete catalog: one call for providers and unavailableProviders, then per provider, query
 * calls until the union reaches the count the provider reported (listed + omittedModels). A provider
 * that never completes keeps omittedModels > 0, so selectors that need the full list refuse it.
 */
export async function fetchCatalog(host, { maxCallsPerProvider = QUERIES.length + 1 } = {}) {
  const base = await host.listModels({});
  const results = [base];
  const complete = {};
  for (const p of base.providers ?? []) {
    const total = p.models.length + (p.omittedModels ?? 0);
    const seen = new Set(p.models.map((m) => m.id));
    let calls = 0;
    let countGrew = false;
    for (const query of [p.provider, ...QUERIES]) {
      if (seen.size >= total || calls >= maxCallsPerProvider) break;
      calls += 1;
      const r = await host.listModels({ provider: p.provider, query });
      if (r.unavailableProviders?.length) results.push({ providers: [], unavailableProviders: r.unavailableProviders });
      const entry = r.providers?.find((x) => x.provider === p.provider);
      if (!entry) continue;
      if (entry.models.length + (entry.omittedModels ?? 0) > total) countGrew = true;
      for (const m of entry.models) seen.add(m.id);
      results.push({ providers: [{ ...entry, omittedModels: 0 }] });
    }
    complete[p.provider] = seen.size === total && !countGrew;
    if (!complete[p.provider]) results.push({ providers: [{ provider: p.provider, models: [], omittedModels: total - seen.size }] });
  }
  const catalog = parseCatalog(results);
  // parseCatalog keeps the smallest omittedModels; put back the gap for incomplete providers.
  for (const [provider, ok] of Object.entries(complete)) if (!ok) catalog.providers.get(provider).omittedModels = 1;
  return { catalog, complete };
}

/** A Jev answer bound to the task it was asked about. */
export function stampEvaluation(task, args, result, at) {
  return { kind: "jev-evaluation", taskSha256: sha256(task), argsSha256: sha256(args), at, result };
}

/** Refuses a Jev answer for another task or older than maxAgeMs, and a stale catalog. */
export function checkFresh({ task, evaluation, catalogAt, now, maxAgeMs }) {
  if (!evaluation || evaluation.kind !== "jev-evaluation") return "evaluation-unstamped";
  if (evaluation.taskSha256 !== sha256(task)) return "evaluation-for-another-task";
  if (!(now - evaluation.at <= maxAgeMs) || evaluation.at > now) return "evaluation-stale";
  if (!(now - catalogAt <= maxAgeMs) || catalogAt > now) return "catalog-stale";
  return null;
}

/**
 * Route one task. Dry run unless opts.apply; apply also needs opts.agent and opts.restore and the
 * host's openbot target. opts.evaluation lets a caller pass a stamped answer obtained earlier; it is
 * checked for task and age like a fresh one.
 */
export async function routeTask(host, config, task, opts = {}) {
  const now = host.now ?? Date.now;
  const maxAgeMs = (config.metadata?.maxAgeMinutes ?? 10) * 60000;
  if (await (opts.sensitiveCheck ?? sensitive)(config, task, opts.signal)) return { stage: "gate", apply: false, reason: "sensitive-task" };

  const catalogAt = now();
  const { catalog, complete } = await fetchCatalog(host);

  let meta;
  let metadataError;
  try {
    const raw = host.modelMetadata ? await host.modelMetadata() : await (await fetch(MODELS_DEV_URL, { signal: AbortSignal.timeout(30000) })).json();
    meta = { releases: parseReleases(raw), serviceFor: config.metadata?.serviceFor ?? {} };
  } catch (e) {
    metadataError = String(e?.message ?? e).slice(0, 200);
  }

  let evaluation = opts.evaluation;
  if (!evaluation) {
    const args = evaluateArgs(task, config.jev);
    let result;
    try {
      result = await host.composio("JEV_EVALUATE_STATE", args);
    } catch (e) {
      if (e?.nativeToolRequest === true) throw e;
      result = { successful: false, error: String(e?.message ?? e) };
    }
    evaluation = stampEvaluation(task, args, result, now());
  }
  const stale = checkFresh({ task, evaluation, catalogAt, now: now(), maxAgeMs });
  if (stale) return { stage: "freshness", apply: false, reason: stale };
  if (evaluation.argsSha256 !== sha256(evaluateArgs(task, config.jev)))
    return { stage: "freshness", apply: false, reason: "evaluation-request-mismatch" };

  const decision = parseEvaluation(evaluation.result, config.jev);
  const current = opts.restore;
  const p = plan(config, catalog, decision, current, meta);
  const report = { stage: "plan", decision, plan: p, catalogComplete: complete,
    customEndpoints: [...catalog.customEndpoints.values()].map(({ id, provider, message }) => ({ id, provider, ...(message ? { message } : {}) })),
    ...(metadataError ? { metadataError } : {}) };
  if (!opts.apply || !p.apply) return report;
  if (!host.openbot || !opts.agent || !opts.restore) return { ...report, stage: "apply", apply: false, reason: "apply-needs-openbot-agent-and-restore" };
  return { ...report, stage: "run", run: await routedRun(host.openbot, opts.agent, task, p.settings, opts.restore, opts.runOptions) };
}
