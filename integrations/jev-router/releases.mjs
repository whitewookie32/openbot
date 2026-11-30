// Release metadata for OpenBot catalog models, from models.dev (https://models.dev/api.json).
//
// OpenBot reads the same data itself (src/main/model-visibility.ts, ModelReleaseCatalog: opencode's
// cached models.json, which is the models.dev catalog) for release_date, family, tool_call, status,
// modalities and limits. models.dev has no capability rank, so these selectors use only facts:
// release date, family, tool use, deprecation, text output and listed reasoning efforts.
//
// Each OpenBot provider is matched to its first-party models.dev service only (config
// metadata.serviceFor, e.g. claude → anthropic). Resellers list the same ids with their own dates,
// so cross-service name matching would give wrong recency; unmatched models get no metadata.

export const MODELS_DEV_URL = "https://models.dev/api.json";

export function parseReleases(value) {
  const services = new Map();
  if (!value || typeof value !== "object") return services;
  for (const [service, entry] of Object.entries(value)) {
    if (!entry || typeof entry.models !== "object") continue;
    const models = new Map();
    for (const [id, d] of Object.entries(entry.models)) {
      if (!d || typeof d !== "object") continue;
      models.set(id, {
        releaseDate: typeof d.release_date === "string" ? d.release_date : undefined,
        family: typeof d.family === "string" ? d.family : undefined,
        agentReady: d.status !== "deprecated" && d.tool_call === true && d.modalities?.output?.includes("text") === true,
        status: d.status,
      });
    }
    services.set(service, models);
  }
  return services;
}

/** The first-party models.dev entry for one OpenBot model, or undefined. */
export function releaseFor(releases, serviceFor, provider, modelId) {
  const slash = modelId.indexOf("/");
  // Prefixed ids (opencode/beam-free, abliteration/…) name their own service, as in OpenBot's matchCatalog.
  const [service, id] = slash > 0 ? [modelId.slice(0, slash), modelId.slice(slash + 1)] : [serviceFor?.[provider], modelId];
  return service ? releases.get(service)?.get(id) : undefined;
}

/**
 * Newest agent-ready model of one provider by release date, optionally limited to families and to
 * models that list `effort`. Refuses (no guess) when nothing qualifies or two candidates share the
 * newest date.
 */
export function newestModel(providerEntry, releases, serviceFor, { family, effort } = {}) {
  if (providerEntry.omittedModels > 0) return { ok: false, reason: "catalog-incomplete" };
  const families = family === undefined ? undefined : [family].flat();
  const unmatched = [];
  const candidates = [];
  for (const m of providerEntry.models) {
    const r = releaseFor(releases, serviceFor, providerEntry.provider, m.id);
    if (!r?.releaseDate) { unmatched.push(m.id); continue; }
    if (!r.agentReady) continue;
    if (families && !families.includes(r.family)) continue;
    if (effort && effort !== "model-default" && !m.supportedReasoningEfforts?.includes(effort)) continue;
    candidates.push({ model: m, release: r });
  }
  if (candidates.length === 0) return { ok: false, reason: "no-matching-model", unmatched };
  candidates.sort((a, b) => (a.release.releaseDate < b.release.releaseDate ? 1 : a.release.releaseDate > b.release.releaseDate ? -1 : 0));
  const [top, next] = candidates;
  if (next && next.release.releaseDate === top.release.releaseDate)
    return { ok: false, reason: "ambiguous-newest", candidates: candidates.filter((c) => c.release.releaseDate === top.release.releaseDate).map((c) => c.model.id) };
  return { ok: true, model: top.model, release: top.release, unmatched };
}
