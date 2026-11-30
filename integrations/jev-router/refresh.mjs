import { createHash, randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile, rename, rmdir } from "node:fs/promises";
import { join } from "node:path";
import { fetchCatalog } from "./orchestrate.mjs";
import { providerAvailable, selectModel } from "./catalog.mjs";
import { MODELS_DEV_URL, parseReleases, releaseFor } from "./releases.mjs";

const hash = (v) => createHash("sha256").update(JSON.stringify(v)).digest("hex");
export const policyHash = (config) => hash({ provider: config.provider, tiers: config.tiers, metadata: config.metadata });
const validAdvisory = (r) => r && r.schema === "openbot-jev-candidates/v1" && r.mode === "advisory-only" &&
  r.providerPolicy && typeof r.providerPolicy === "object" && Array.isArray(r.candidates) && r.candidates.every((c) =>
    c && typeof c.provider === "string" && typeof c.accountId === "string" && typeof c.tier === "string" &&
    c.settings && c.settings.provider === c.provider && typeof c.settings.model === "string" && c.settings.model.length > 0);

/** No task, classifier, provider preference decision or profile mutation occurs during a refresh. */
export async function refreshCandidates(host, config) {
  const now = host.now ?? Date.now;
  const startedAt = now();
  const calls = [];
  const { catalog, complete } = await fetchCatalog({ listModels: async (args) => {
    const requestedAt = now();
    const result = await host.listModels(args);
    calls.push({ arguments: args, requestedAt, receivedAt: now(), result });
    return result;
  } });
  const catalogCompletedAt = now();
  const metadataRequestedAt = now();
  const raw = await host.modelMetadata();
  const metadataReceivedAt = now();
  if (!raw || typeof raw !== "object" || Array.isArray(raw) || !Object.values(raw).some((s) => s?.models && typeof s.models === "object"))
    throw new Error("invalid-release-metadata");
  const releases = parseReleases(raw);
  const meta = { releases, serviceFor: config.metadata?.serviceFor ?? {} };
  const candidates = [], exclusions = [], unrankableModels = [];
  for (const [provider, entry] of catalog.providers) {
    const accounts = entry.accounts ?? [{ id: "default" }];
    for (const account of accounts) {
      const accountId = account.id;
      const available = providerAvailable(catalog, provider, accountId);
      for (const [tier, rule] of Object.entries(config.tiers)) {
        const row = { provider, accountId, tier };
        const selected = available.ok ? selectModel(catalog, provider, rule, meta, accountId) : available;
        (selected.ok ? candidates : exclusions).push({ ...row, ...selected });
      }
      for (const model of new Map([...entry.models, ...(account.models ?? [])].map((m) => [m.id, m])).values()) {
        const r = releaseFor(releases, meta.serviceFor, provider, model.id);
        if (!r?.releaseDate || !r.agentReady) unrankableModels.push({ provider, accountId, model: model.id,
          reason: !r?.releaseDate ? "release-date-unavailable" : "tool-or-text-support-missing-or-deprecated" });
      }
    }
  }
  for (const [provider, reason] of catalog.unavailable) exclusions.push({ provider, tier: "*", reason, ok: false });
  const generatedAt = now();
  const expiresAt = startedAt + (config.metadata?.maxAgeMinutes ?? 10) * 60000;
  const fresh = generatedAt >= startedAt && generatedAt < expiresAt;
  return {
    schema: "openbot-jev-candidates/v1", id: randomUUID(), mode: "advisory-only", startedAt, generatedAt, expiresAt,
    policySha256: policyHash(config), providerPolicy: config.provider, providerSelection: "deferred-until-target-context",
    status: !fresh || !candidates.length ? "failed" : exclusions.length ? "partial" : "ready",
    ...(!fresh ? { reason: "refresh-sources-stale" } : !candidates.length ? { reason: "no-compatible-candidates" } : {}),
    candidates, exclusions, unrankableModels, catalogComplete: complete,
    customEndpoints: [...catalog.customEndpoints.values()].map(({ id, provider, message }) => ({ id, provider, ...(message ? { message } : {}) })),
    sources: {
      catalog: { requestedAt: startedAt, receivedAt: catalogCompletedAt, sha256: hash(calls), calls },
      metadata: { url: MODELS_DEV_URL, requestedAt: metadataRequestedAt, receivedAt: metadataReceivedAt, sha256: hash(raw) },
    },
  };
}

async function atomic(file, value) {
  const temp = `${file}.${randomUUID()}.tmp`;
  await writeFile(temp, JSON.stringify(value, null, 2) + "\n", { mode: 0o600 });
  await rename(temp, file);
}

/** Failed attempts never replace the latest or previous valid snapshot. Concurrent writers refuse. */
export async function publishRefresh(directory, report) {
  await mkdir(directory, { recursive: true, mode: 0o700 });
  const lock = join(directory, ".publish.lock");
  await mkdir(lock).catch(() => { throw new Error("refresh-publish-busy-or-stale-lock"); });
  try {
    const file = `${new Date(report.generatedAt).toISOString().replaceAll(":", "-")}-${report.id}.json`;
    let latest;
    try { latest = JSON.parse(await readFile(join(directory, "latest.json"), "utf8")); }
    catch (error) { if (error.code !== "ENOENT") throw error; }
    if (latest && latest.startedAt >= report.startedAt) throw new Error("refresh-older-than-latest");
    await atomic(join(directory, file), report);
    await atomic(join(directory, "last-attempt.json"), report);
    const published = report.status === "ready" || report.status === "partial";
    if (published) {
      if (latest) await atomic(join(directory, "previous.json"), latest);
      await atomic(join(directory, "latest.json"), report);
    }
    return { published, file: join(directory, file), latest: join(directory, "latest.json"), status: report.status,
      candidateCount: report.candidates?.length ?? 0, exclusionCount: report.exclusions?.length ?? 0,
      ...(report.reason ? { reason: report.reason } : {}) };
  } finally { await rmdir(lock); }
}

export async function readRefresh(directory, config, now = Date.now()) {
  let report;
  try { report = JSON.parse(await readFile(join(directory, "latest.json"), "utf8")); }
  catch (error) { return { status: error.code === "ENOENT" ? "missing" : "invalid" }; }
  if (!validAdvisory(report) || !["ready", "partial"].includes(report.status) ||
      !Number.isFinite(report.startedAt) || !Number.isFinite(report.generatedAt) || !Number.isFinite(report.expiresAt)) return { status: "invalid" };
  if (report.policySha256 !== policyHash(config)) return { status: "policy-changed" };
  const maxAge = (config.metadata?.maxAgeMinutes ?? 10) * 60000;
  if (report.startedAt > now || report.generatedAt < report.startedAt || report.generatedAt > now ||
      report.expiresAt > report.startedAt + maxAge || now >= report.expiresAt) return { status: "stale" };
  return { status: "fresh", report };
}

/** Compare with a fully recomputed route; never feed cached settings into the selection path. */
export function advisoryForPlan(advisory, plan, original) {
  if (advisory?.status !== "fresh") return { mode: "advisory-only", status: advisory?.status ?? "missing" };
  const r = advisory.report;
  if (!validAdvisory(r)) return { mode: "advisory-only", status: "invalid" };
  const accountId = plan.settings?.providerAccountId ??
    r.providerPolicy.accounts?.[plan.settings?.provider] ??
    (plan.settings?.provider === original?.provider ? original?.providerAccountId : undefined) ?? "default";
  const candidate = r.candidates.find((c) => c.provider === plan.settings?.provider && c.accountId === accountId && c.tier === plan.tier);
  return { mode: "advisory-only", refreshId: r.id, generatedAt: r.generatedAt,
    status: !plan.apply ? "live-route-refused" : !candidate ? "no-cached-candidate" :
      candidate.settings.model === plan.settings.model && candidate.settings.reasoningEffort === plan.settings.reasoningEffort &&
      candidate.effort === plan.effort ? "agrees-with-live" : "changed-since-refresh" };
}
