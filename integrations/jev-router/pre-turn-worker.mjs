#!/usr/bin/env node
import { createHash, randomUUID } from "node:crypto";
import { isAbsolute } from "node:path";
import { fileURLToPath } from "node:url";
import { evaluateArgs } from "./jev-composio.mjs";
import { parseConfig } from "./jev-route.mjs";
import { routeTask } from "./orchestrate.mjs";
import { MODELS_DEV_URL } from "./releases.mjs";
import { advisoryForPlan, readRefresh } from "./refresh.mjs";

export const MAX_WORKER_LIFETIME_MS = 120_000;
const MAX_LINE_BYTES = 16 * 1024 * 1024;
const MAX_REQUESTS = 200;
const identifier = (v) => typeof v === "string" && /^[A-Za-z0-9_.:-]{1,128}$/u.test(v);
const record = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const text = (v) => typeof v === "string" && v.length > 0;
const hash = (v) => createHash("sha256").update(typeof v === "string" ? v : JSON.stringify(v)).digest("hex");
const digest = (v) => typeof v === "string" && /^[a-f0-9]{64}$/u.test(v);
const exactKeys = (v, keys) => record(v) && Object.keys(v).length === keys.length && keys.every((k) => Object.hasOwn(v, k));

class WorkerError extends Error {
  constructor(reason) { super(reason); this.reason = reason; this.nativeToolRequest = true; }
}

function initialFrame(value, now) {
  const keys = ["id", "task", "config", "current", "binding"];
  if (record(value) && Object.hasOwn(value, "refreshDirectory")) keys.push("refreshDirectory");
  if (record(value) && Object.hasOwn(value, "egressCheckedTaskSha256")) keys.push("egressCheckedTaskSha256");
  if (!exactKeys(value, keys) || !identifier(value.id)
    || !text(value.task) || !value.task.trim() || Buffer.byteLength(value.task) > 1024 * 1024)
    throw new WorkerError("invalid-initial-request");
  if (value.refreshDirectory !== undefined && (typeof value.refreshDirectory !== "string" || !isAbsolute(value.refreshDirectory)))
    throw new WorkerError("invalid-initial-request");
  const { current, binding } = value;
  let config;
  try { config = parseConfig(Object.hasOwn(value.config ?? {}, "jevRouting") ? value.config : { jevRouting: value.config }); }
  catch { throw new WorkerError("invalid-initial-request"); }
  if (!record(config) || !record(config.jev) || !record(config.jev.levels)
    || Object.keys(config.jev.levels).length === 0 || !Object.values(config.jev.levels).every(text)
    || (config.jev.model !== undefined && !text(config.jev.model))
    || (config.jev.instructions !== undefined && typeof config.jev.instructions !== "string")
    || (config.jev.minConfidence !== undefined && !(Number.isFinite(config.jev.minConfidence) && config.jev.minConfidence >= 0 && config.jev.minConfidence <= 1))
    || !record(config.provider) || !["agent-current", "catalog-preferred", "first-available"].includes(config.provider.choose)
    || (config.provider.choose === "first-available" && config.provider.order !== "*" && !(Array.isArray(config.provider.order) && config.provider.order.every(text)))
    || !record(config.tiers) || !Object.keys(config.jev.levels).every((level) => record(config.tiers[level]))
    || (config.metadata !== undefined && !record(config.metadata))
    || (config.metadata?.maxAgeMinutes !== undefined && !(Number.isFinite(config.metadata.maxAgeMinutes) && config.metadata.maxAgeMinutes > 0 && config.metadata.maxAgeMinutes <= 10))
    || (config.metadata?.serviceFor !== undefined && (!record(config.metadata.serviceFor) || !Object.values(config.metadata.serviceFor).every(text)))
    || (config.hermesSource !== undefined && !text(config.hermesSource))
    || !record(current) || !["provider", "model", "reasoningEffort"].every((key) => text(current[key]))
    || (current.providerAccountId !== undefined && current.providerAccountId !== null && !text(current.providerAccountId)))
    throw new WorkerError("invalid-initial-request");
  if (!exactKeys(binding, ["agentId", "deliveryIds", "taskSha256", "configRevision", "expiresAt"])
    || !identifier(binding.agentId) || !Array.isArray(binding.deliveryIds) || binding.deliveryIds.length === 0
    || binding.deliveryIds.length > 100 || !binding.deliveryIds.every(identifier)
    || new Set(binding.deliveryIds).size !== binding.deliveryIds.length
    || !digest(binding.taskSha256) || binding.taskSha256 !== hash(value.task)
    || !digest(binding.configRevision) || !Number.isSafeInteger(binding.expiresAt))
    throw new WorkerError("invalid-binding");
  if (Object.hasOwn(value, "egressCheckedTaskSha256")
    && (!digest(value.egressCheckedTaskSha256) || value.egressCheckedTaskSha256 !== binding.taskSha256))
    throw new WorkerError("invalid-binding");
  if (binding.expiresAt <= now) throw new WorkerError("worker-expired");
  return { ...value, config, configSha256: hash(value.config) };
}

/**
 * One initial JSON line: {id, task, config, current, binding, refreshDirectory?, egressCheckedTaskSha256?}. config is normalized
 * or wrapped in {jevRouting}; binding carries agentId, deliveryIds, raw-task SHA256,
 * configRevision (host SHA256), and expiresAt (epoch milliseconds).
 *
 * Requests: {kind:'request', id, name, arguments, binding, configSha256}.
 * listModels arguments pass straight to openbot.list_models; composio arguments are
 * {toolSlug:'JEV_EVALUATE_STATE', arguments:<tool arguments>}; modelMetadata arguments
 * are {url:'https://models.dev/api.json'} and the host returns the fetched JSON itself.
 * Replies: {kind:'reply', id:<request id>, result:<actual tool JSON>}.
 * Cancel: {kind:'cancel', id:<initial id>}. EOF/cancel produce no terminal frame.
 * Terminal: {kind:'result', id, binding, configSha256, report} or {kind:'error', id, reason}.
 * There is one outstanding request and one turn per process; all IDs are single-use.
 * Optional refreshDirectory is absolute; cached data is compared only after live selection.
 * Optional egressCheckedTaskSha256 must equal the raw task hash and attests that the
 * trusted native host already checked the complete task with its egress redactor.
 * It skips only the duplicate Python gate. This is a host attestation, not authentication.
 * Without it, the existing Python sensitive-text gate remains fail-closed.
 */
export function runWorker({ input = process.stdin, output = process.stdout, now = Date.now, maxLifetimeMs = MAX_WORKER_LIFETIME_MS } = {}) {
  if (!Number.isSafeInteger(maxLifetimeMs) || maxLifetimeMs <= 0 || maxLifetimeMs > MAX_WORKER_LIFETIME_MS)
    throw new Error("invalid worker lifetime");
  return new Promise((resolve) => {
    let state = "initial";
    let initial;
    let initialId = null;
    let pending;
    let count = 0;
    let buffer = Buffer.alloc(0);
    let timer;
    let finished = false;
    const controller = new AbortController();
    const startedAt = now();
    let deadline = startedAt + maxLifetimeMs;
    const decoder = new TextDecoder("utf-8", { fatal: true });

    const write = (value) => new Promise((accept, reject) => {
      try { output.write(`${JSON.stringify(value)}\n`, (error) => error ? reject(error) : accept()); }
      catch (error) { reject(error); }
    });
    const complete = (code) => {
      if (finished) return;
      finished = true;
      clearTimeout(timer);
      input.off("data", onData);
      input.off("end", onEnd);
      input.off("error", onInputError);
      output.off("error", onOutputError);
      input.pause();
      resolve(code);
    };
    const finish = (frame, code = 0) => {
      if (state === "closed") return;
      state = "closed";
      controller.abort();
      pending?.reject(new WorkerError("worker-cancelled"));
      pending = undefined;
      if (frame) void write(frame).then(() => complete(code), () => complete(1));
      else complete(code);
    };
    const fail = (reason) => finish({ kind: "error", id: initialId, reason }, 1);
    const expire = () => {
      if (state === "closed") return complete(1);
      fail("worker-expired");
      // A blocked stdout cannot keep this child alive beyond its deadline.
      timer = setTimeout(() => complete(1), 10);
    };
    const active = () => {
      if (state !== "active") throw new WorkerError("worker-cancelled");
      if (now() >= deadline) throw new WorkerError("worker-expired");
    };
    const request = (name, args) => {
      active();
      if (pending || ++count > MAX_REQUESTS) throw new WorkerError("request-limit");
      const id = randomUUID();
      return new Promise((accept, reject) => {
        pending = { id, accept, reject };
        void write({ kind: "request", id, name, arguments: args, binding: initial.binding, configSha256: initial.configSha256 })
          .catch(() => fail("worker-transport-failed"));
      });
    };
    const route = async () => {
      try {
        const expected = evaluateArgs(initial.task, initial.config.jev);
        const host = {
          now,
          listModels(args) {
            if (!record(args) || !Object.keys(args).every((k) => ["provider", "query"].includes(k))
              || !Object.values(args).every(text)) throw new WorkerError("invalid-host-request");
            return request("listModels", args);
          },
          composio(toolSlug, args) {
            if (toolSlug !== "JEV_EVALUATE_STATE" || hash(args) !== hash(expected)) throw new WorkerError("invalid-host-request");
            return request("composio", { toolSlug, arguments: args });
          },
          modelMetadata() { return request("modelMetadata", { url: MODELS_DEV_URL }); },
        };
        const report = await routeTask(host, initial.config, initial.task, {
          restore: initial.current,
          signal: controller.signal,
          ...(initial.egressCheckedTaskSha256 ? { sensitiveCheck: async () => false } : {}),
        });
        if (report.decision?.error !== undefined) report.decision.error = "managed-classification-failed";
        if (report.metadataError !== undefined) report.metadataError = "model-metadata-unavailable";
        if (initial.refreshDirectory && report.plan && state === "active") {
          try { report.refresh = advisoryForPlan(await readRefresh(initial.refreshDirectory, initial.config, now()), report.plan, initial.current); }
          catch { report.refresh = { mode: "advisory-only", status: "invalid" }; }
        }
        if (state !== "active") return;
        active();
        finish({ kind: "result", id: initial.id, binding: initial.binding, configSha256: initial.configSha256, report });
      } catch (error) {
        if (state === "active") fail(error instanceof WorkerError ? error.reason : "worker-failed");
      }
    };
    const frame = (value) => {
      if (state === "closed") return;
      if (state === "initial") {
        initialId = identifier(value?.id) ? value.id : null;
        try { initial = initialFrame(value, now()); }
        catch (error) { fail(error.reason ?? "invalid-initial-request"); return; }
        deadline = Math.min(deadline, initial.binding.expiresAt);
        clearTimeout(timer);
        timer = setTimeout(expire, Math.max(1, deadline - now()));
        state = "active";
        void route();
        return;
      }
      if (exactKeys(value, ["kind", "id"]) && value.kind === "cancel" && value.id === initial.id) return finish();
      if (!exactKeys(value, ["kind", "id", "result"]) || value.kind !== "reply"
        || !pending || value.id !== pending.id) return fail("invalid-protocol");
      if (now() >= deadline) return fail("worker-expired");
      const reply = pending;
      pending = undefined;
      reply.accept(value.result);
    };
    function onData(chunk) {
      if (state === "closed") return;
      const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      let offset = 0;
      while (offset < bytes.length && state !== "closed") {
        const end = bytes.indexOf(10, offset);
        const part = bytes.subarray(offset, end < 0 ? bytes.length : end);
        if (buffer.length + part.length > MAX_LINE_BYTES) return fail("invalid-protocol");
        buffer = Buffer.concat([buffer, part]);
        if (end < 0) return;
        try { frame(JSON.parse(decoder.decode(buffer))); }
        catch { fail("invalid-protocol"); }
        buffer = Buffer.alloc(0);
        offset = end + 1;
      }
    }
    function onEnd() { finish(); }
    function onInputError() { finish(undefined, 1); }
    function onOutputError() { finish(undefined, 1); }
    input.on("data", onData);
    input.on("end", onEnd);
    input.on("error", onInputError);
    output.on("error", onOutputError);
    timer = setTimeout(expire, maxLifetimeMs);
  });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const code = await runWorker();
  process.exit(code);
}
