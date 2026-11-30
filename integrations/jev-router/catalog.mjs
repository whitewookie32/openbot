import { newestModel } from "./releases.mjs";

// Live model selection from OpenBot's own catalog (openbot.list_models results), optionally with
// release metadata from models.dev (see releases.mjs).
//
// The catalog gives, per provider: defaultModel, models (id, name, defaultReasoningEffort,
// supportedReasoningEfforts) and accounts (id, state); providers that cannot run are listed in
// unavailableProviders. It has no release dates, ranks or capability scores, so nothing here guesses
// which model is "newest" or "strongest": a tier names a selector, and every selector reads only
// catalog fields. Provider choice (where it can run) is separate from the tier (how hard the task is).

/** Merge one or more list_models results (e.g. one per provider with a query, for complete lists). */
export function parseCatalog(results) {
  const list = Array.isArray(results) ? results : [results];
  const providers = new Map();
  const unavailable = new Map();
  const customEndpoints = new Map();
  let preferredProvider;
  for (const r of list) {
    if (!r || !Array.isArray(r.providers)) throw new Error("not a list_models result");
    preferredProvider ??= r.preferredProvider;
    for (const u of r.unavailableProviders ?? []) unavailable.set(u.provider, u.state ?? "unavailable");
    for (const e of r.customProviders?.endpoints ?? []) customEndpoints.set(e.id, e);
    for (const p of r.providers) {
      if (typeof p.provider !== "string" || !Array.isArray(p.models)) throw new Error("invalid provider entry");
      const prev = providers.get(p.provider);
      const models = new Map((prev?.models ?? []).map((m) => [m.id, m]));
      for (const m of p.models) if (typeof m.id === "string" && m.id) models.set(m.id, m);
      const accounts = new Map((prev?.accounts ?? []).map((a) => [a.id, a]));
      for (const a of p.accounts ?? []) {
        const before = accounts.get(a.id);
        const extra = new Map((before?.models ?? []).map((m) => [m.id, m]));
        for (const m of a.models ?? []) extra.set(m.id, m);
        accounts.set(a.id, { ...before, ...a, models: [...extra.values()] });
      }
      providers.set(p.provider, {
        provider: p.provider,
        defaultModel: p.defaultModel ?? prev?.defaultModel,
        accounts: accounts.size ? [...accounts.values()] : undefined,
        omittedModels: Math.min(prev?.omittedModels ?? Infinity, p.omittedModels ?? 0),
        models: [...models.values()],
      });
    }
  }
  return { preferredProvider, providers, unavailable, customEndpoints };
}

/**
 * Runnable here: listed under providers, not under unavailableProviders, and — when the catalog lists
 * accounts — the chosen account (default: the provider's own sign-in) is "connected".
 */
export function providerAvailable(catalog, provider, accountId = "default") {
  const p = catalog.providers.get(provider);
  if (!p || catalog.unavailable.has(provider)) return { ok: false, reason: catalog.unavailable.get(provider) ?? "not-in-catalog" };
  if (!Array.isArray(p.accounts) && accountId !== "default") return { ok: false, reason: "account-not-listed" };
  if (Array.isArray(p.accounts)) {
    const a = p.accounts.find((x) => x.id === accountId);
    if (!a) return { ok: false, reason: "account-not-listed" };
    if (a.state !== "connected") return { ok: false, reason: `account-${a.state}` };
  }
  return { ok: true };
}

/** Provider choice, independent of the tier. */
export function chooseProvider(catalog, policy, current) {
  const tried = [];
  const candidates =
    policy.choose === "agent-current" ? [current?.provider]
    : policy.choose === "catalog-preferred" ? [catalog.preferredProvider]
    : policy.choose === "first-available" ? (policy.order === "*" ? [...catalog.providers.keys()] : policy.order ?? [])
    : null;
  if (!candidates) throw new Error(`unknown provider policy "${policy.choose}"`);
  for (const provider of candidates) {
    if (!provider) continue;
    const accountId = policy.accounts?.[provider] ?? (provider === current?.provider ? current?.providerAccountId : undefined) ?? "default";
    const ok = providerAvailable(catalog, provider, accountId);
    if (ok.ok) return { provider, accountId, tried };
    tried.push({ provider, reason: ok.reason });
  }
  return { provider: undefined, tried };
}

function selectorFor(tier, provider) {
  const s = tier.model ?? "provider-default";
  return typeof s === "object" && s.byProvider ? (s.byProvider[provider] ?? s.otherwise ?? "provider-default") : s;
}

/**
 * The model and effort for one tier on one provider. Selectors:
 *  "provider-default": the provider's defaultModel (OpenBot keeps it current);
 *  "first-listed": the first model in OpenBot's catalog order (OpenBot's order, not a recency claim);
 *  { id }: a pinned id, which must be in the live catalog;
 *  { newest: { family? } }: newest agent-ready model by models.dev release date (first-party service),
 *    limited to the given family names when set, and to models that list the tier's effort.
 * Effort: a named effort the model must list, or "model-default" (omit; OpenBot keeps/uses its default).
 * No fallback: an unsupported effort or missing model refuses the route.
 */
export function selectModel(catalog, provider, tier, meta, accountId = "default") {
  let p = catalog.providers.get(provider);
  if (!p) return { ok: false, reason: "provider-not-in-catalog" };
  const accountModels = p.accounts?.find((a) => a.id === accountId)?.models ?? [];
  p = { ...p, models: [...new Map([...p.models, ...accountModels].map((m) => [m.id, m])).values()] };
  const sel = selectorFor(tier, provider);
  let model;
  let release;
  if (sel && typeof sel === "object" && sel.newest) {
    if (!meta?.releases) return { ok: false, reason: "release-metadata-unavailable" };
    const n = newestModel(p, meta.releases, meta.serviceFor, { family: sel.newest.family, effort: tier.effort });
    if (!n.ok) return { ok: false, ...n };
    model = n.model;
    release = n.release;
  } else if (sel === "provider-default") model = p.models.find((m) => m.id === p.defaultModel);
  else if (sel === "first-listed") {
    if (p.omittedModels > 0) return { ok: false, reason: "catalog-incomplete" };
    model = p.models[0];
  } else if (sel && typeof sel.id === "string") model = p.models.find((m) => m.id === sel.id);
  else return { ok: false, reason: "invalid-model-selector" };
  if (!model) return { ok: false, reason: "model-not-in-catalog" };
  const effort = tier.effort ?? "model-default";
  const extra = release ? { release: { date: release.releaseDate, family: release.family } } : {};
  if (effort === "model-default") return { ok: true, settings: { provider, model: model.id }, effort: model.defaultReasoningEffort ?? null, ...extra };
  const supported = model.supportedReasoningEfforts;
  if (!Array.isArray(supported)) return { ok: false, reason: "effort-not-configurable", model: model.id };
  if (!supported.includes(effort)) return { ok: false, reason: "unsupported-effort", model: model.id, supported };
  return { ok: true, settings: { provider, model: model.id, reasoningEffort: effort }, effort, ...extra };
}

/** Every available provider × tier, for review of what the live catalog would do. */
export function routeTable(catalog, tiers, meta) {
  const rows = [];
  for (const provider of catalog.providers.keys()) {
    const avail = providerAvailable(catalog, provider);
    for (const [name, tier] of Object.entries(tiers)) {
      rows.push({ provider, tier: name, ...(avail.ok ? selectModel(catalog, provider, tier, meta) : { ok: false, reason: avail.reason }) });
    }
  }
  for (const [provider, state] of catalog.unavailable) rows.push({ provider, tier: "*", ok: false, reason: state });
  return rows;
}
