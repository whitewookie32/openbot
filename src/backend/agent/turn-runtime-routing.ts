import { createHash } from "node:crypto";
import type { AgentSummary } from "@openbot/contracts/ipc";
import { Deferred, Effect, Schema } from "effect";
import type { AgentClient } from "../agent-client";

export type TurnRuntimeChoice = Pick<AgentSummary, "provider" | "model" | "reasoningEffort" | "providerAccountId">;

interface TurnRuntimeBinding {
  readonly agentId: string;
  readonly deliveryIds: readonly string[];
  readonly taskSha256: string;
  readonly configRevision: string;
  readonly expiresAt: number;
}

export type PrepareTurnRuntime = ((request: {
  agent: AgentSummary;
  deliveryIds: readonly string[];
  task: string;
  binding: TurnRuntimeBinding;
  signal: AbortSignal;
}) => Effect.Effect<TurnRuntimeChoice | null, unknown>) & {
  validate?(agentId: string): Effect.Effect<void, unknown>;
  initialize?(): Effect.Effect<void, unknown>;
  appliesTo?(agentId: string): boolean;
};

export class TurnRuntimeRoutingFailed extends Schema.TaggedError<TurnRuntimeRoutingFailed>()(
  "TurnRuntimeRoutingFailed",
  { reason: Schema.String },
) {}

interface PreparingRuntime {
  readonly kind: "preparing";
  readonly agent: AgentSummary;
  readonly binding: TurnRuntimeBinding;
  readonly controller: AbortController;
}

interface ReadyRuntime {
  readonly kind: "ready";
  readonly agent: AgentSummary;
  readonly choice: Readonly<TurnRuntimeChoice>;
  readonly binding: TurnRuntimeBinding;
  readonly controller: AbortController;
  sessionId?: string;
  client?: AgentClient;
  turnId?: string;
  dispatched: boolean;
  readonly started: Deferred.Deferred<void, TurnRuntimeRoutingFailed>;
}

type Runtime = PreparingRuntime | ReadyRuntime;

const PREPARE_TIMEOUT_MS = 60_000;
const RUNTIME_HISTORY_LIMIT = 256;
const hash = (value: string): string => createHash("sha256").update(value).digest("hex");

function revision(agent: AgentSummary): string {
  return hash(
    JSON.stringify({
      provider: agent.provider,
      model: agent.model,
      reasoningEffort: agent.reasoningEffort,
      providerAccountId: agent.providerAccountId ?? "default",
      pendingRuntime: agent.pendingRuntime ?? null,
      backupModels: agent.backupModels ?? null,
      usageLimitReturn: agent.usageLimitReturn ?? null,
      pinnedAccountId: agent.pinnedAccountId ?? null,
      access: agent.access,
      computerUse: agent.computerUse,
      workspacePath: agent.workspacePath,
      additionalFolders: agent.additionalFolders,
      excludedFolders: agent.excludedFolders,
      sessionSettingOverrides: agent.sessionSettingOverrides,
      sessionSettingResets: agent.sessionSettingResets,
      fastMode: agent.fastMode,
      ultrafast: agent.ultrafast,
    }),
  );
}

function failed(reason: string): TurnRuntimeRoutingFailed {
  return new TurnRuntimeRoutingFailed({ reason });
}

function choiceOf(agent: TurnRuntimeChoice): Readonly<TurnRuntimeChoice> {
  return Object.freeze({
    provider: agent.provider,
    model: agent.model,
    reasoningEffort: agent.reasoningEffort,
    providerAccountId: agent.providerAccountId,
  });
}

export class TurnRuntimeRouting {
  readonly #prepare: PrepareTurnRuntime | undefined;
  readonly #runtimes = new Map<string, Runtime>();
  readonly #history = new Map<string, ReadyRuntime>();

  constructor(prepare?: PrepareTurnRuntime) {
    this.#prepare = prepare;
  }

  get enabled(): boolean {
    return this.#prepare !== undefined;
  }

  enabledFor(agentId: string): boolean {
    return this.#prepare !== undefined && (this.#prepare.appliesTo?.(agentId) ?? true);
  }

  readonly initialize = Effect.fn("TurnRuntimeRouting.initialize")(function* (this: TurnRuntimeRouting) {
    yield* (this.#prepare?.initialize?.() ?? Effect.void).pipe(
      Effect.mapError(() => failed("routing-initialization-failed")),
    );
  }).bind(this);

  has(agentId: string): boolean {
    return this.#runtimes.has(agentId);
  }

  owns(agentId: string, deliveryIds: readonly string[]): boolean {
    const bound = this.#runtimes.get(agentId)?.binding.deliveryIds;
    return (
      bound !== undefined &&
      bound.length === deliveryIds.length &&
      bound.every((id, index) => id === deliveryIds[index])
    );
  }

  readonly validate = Effect.fn("TurnRuntimeRouting.validate")(function* (this: TurnRuntimeRouting, agentId: string) {
    yield* (this.#prepare?.validate?.(agentId) ?? Effect.void).pipe(
      Effect.mapError(() => failed("routing-configuration-changed")),
    );
  }).bind(this);

  readonly prepare = Effect.fn("TurnRuntimeRouting.prepare")(
    function* (
      this: TurnRuntimeRouting,
      agent: AgentSummary,
      deliveries: readonly { id: string; text: string }[],
      isCurrent: () => boolean,
    ) {
      const prepare = this.#prepare;
      if (prepare === undefined || !this.enabledFor(agent.id)) return agent;
      if (this.#runtimes.has(agent.id)) return yield* Effect.fail(failed("routing-agent-busy"));
      if (deliveries.length === 0) return yield* Effect.fail(failed("routing-empty-delivery-batch"));
      if (!isCurrent()) return yield* Effect.fail(failed("routing-delivery-changed"));
      const original = structuredClone(agent);
      const task = deliveries.map((delivery) => delivery.text).join("\n\n");
      const deliveryIds = Object.freeze(deliveries.map((delivery) => delivery.id));
      const binding = Object.freeze({
        agentId: agent.id,
        deliveryIds,
        taskSha256: hash(task),
        configRevision: revision(original),
        expiresAt: Date.now() + PREPARE_TIMEOUT_MS,
      });
      const controller = new AbortController();
      const preparing: PreparingRuntime = { kind: "preparing", agent: original, binding, controller };
      this.#runtimes.set(agent.id, preparing);
      let retained = false;
      const cancelled = Effect.callback<never, TurnRuntimeRoutingFailed>((resume) => {
        const abort = () => resume(Effect.fail(failed("routing-cancelled")));
        controller.signal.addEventListener("abort", abort, { once: true });
        if (controller.signal.aborted) abort();
        return Effect.sync(() => controller.signal.removeEventListener("abort", abort));
      });
      return yield* Effect.gen({ self: this }, function* () {
        const selected = yield* Effect.raceFirst(
          Effect.suspend(() =>
            prepare({ agent: structuredClone(original), deliveryIds, task, binding, signal: controller.signal }),
          ),
          cancelled,
        ).pipe(
          Effect.timeoutOrElse({
            duration: PREPARE_TIMEOUT_MS,
            orElse: () => Effect.fail(failed("routing-prepare-timeout")),
          }),
          Effect.mapError((error) =>
            error instanceof TurnRuntimeRoutingFailed ? error : failed("routing-prepare-failed"),
          ),
        );
        if (controller.signal.aborted || this.#runtimes.get(agent.id) !== preparing)
          return yield* Effect.fail(failed("routing-cancelled"));
        if (Date.now() >= binding.expiresAt) return yield* Effect.fail(failed("routing-decision-expired"));
        if (!isCurrent()) return yield* Effect.fail(failed("routing-delivery-changed"));
        const choice = choiceOf(selected ?? original);
        const ready: ReadyRuntime = {
          kind: "ready",
          agent: original,
          choice,
          binding,
          controller,
          dispatched: false,
          started: Deferred.makeUnsafe<void, TurnRuntimeRoutingFailed>(),
        };
        this.#runtimes.set(agent.id, ready);
        retained = true;
        return { ...agent, ...choice };
      }).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            if (retained) return;
            controller.abort();
            if (this.#runtimes.get(agent.id) === preparing) this.#runtimes.delete(agent.id);
          }),
        ),
      );
    },
    Effect.catchDefect(() => Effect.fail(failed("routing-prepare-failed"))),
    Effect.interruptible,
  ).bind(this);

  runtimeAgent(agent: AgentSummary, context?: { sessionId?: string; turnId?: string }): AgentSummary {
    const active = this.#runtimes.get(agent.id);
    let runtime = active?.kind === "ready" ? active : undefined;
    if (context?.turnId !== undefined) {
      runtime = this.#history.get(`${agent.id}\u0000${context.turnId}`) ?? runtime;
      if (runtime?.turnId !== undefined && runtime.turnId !== context.turnId) return agent;
    } else if (context?.sessionId !== undefined && runtime?.sessionId !== context.sessionId) {
      runtime = [...this.#history.values()].findLast(
        (entry) => entry.binding.agentId === agent.id && entry.sessionId === context.sessionId,
      );
    }
    if (runtime === undefined) return agent;
    if (context?.sessionId !== undefined && runtime.sessionId !== context.sessionId) return agent;
    return { ...agent, ...runtime.choice };
  }

  assertCurrent(agent: AgentSummary, deliveryIds: readonly string[]): void {
    if (!this.enabledFor(agent.id)) return;
    const runtime = this.#runtimes.get(agent.id);
    if (runtime?.kind !== "ready") throw failed("routing-not-prepared");
    if (runtime.controller.signal.aborted && runtime.turnId === undefined) throw failed("routing-cancelled");
    if (runtime.turnId === undefined && Date.now() >= runtime.binding.expiresAt)
      throw failed("routing-decision-expired");
    if (revision(agent) !== runtime.binding.configRevision) throw failed("routing-profile-changed");
    if (
      deliveryIds.length !== runtime.binding.deliveryIds.length ||
      deliveryIds.some((id, index) => id !== runtime.binding.deliveryIds[index])
    )
      throw failed("routing-delivery-changed");
  }

  bindSession(agentId: string, sessionId: string, client: AgentClient): void {
    const runtime = this.#runtimes.get(agentId);
    if (runtime?.kind !== "ready") throw failed("routing-not-prepared");
    if (runtime.choice.provider !== client.provider) throw failed("routing-provider-mismatch");
    if (runtime.turnId !== undefined && runtime.sessionId !== sessionId) throw failed("routing-session-changed");
    runtime.sessionId = sessionId;
    runtime.client = client;
  }

  bindTurn(agentId: string, turnId: string): void {
    const runtime = this.#runtimes.get(agentId);
    if (runtime?.kind !== "ready" || runtime.sessionId === undefined) throw failed("routing-session-not-bound");
    if (runtime.turnId !== undefined && runtime.turnId !== turnId) throw failed("routing-turn-changed");
    runtime.turnId = turnId;
    Deferred.doneUnsafe(runtime.started, Effect.void);
  }

  markDispatch(agentId: string): void {
    const runtime = this.#runtimes.get(agentId);
    if (runtime?.kind !== "ready" || runtime.controller.signal.aborted) throw failed("routing-cancelled");
    runtime.dispatched = true;
  }

  dispatching(agentId: string): boolean {
    const runtime = this.#runtimes.get(agentId);
    return runtime?.kind === "ready" && runtime.dispatched && runtime.turnId === undefined;
  }

  deliveryIds(agentId: string): readonly string[] {
    return this.#runtimes.get(agentId)?.binding.deliveryIds ?? [];
  }

  readonly waitForTurn = Effect.fn("TurnRuntimeRouting.waitForTurn")(function* (
    this: TurnRuntimeRouting,
    agentId: string,
  ) {
    const runtime = this.#runtimes.get(agentId);
    if (runtime?.kind !== "ready" || !runtime.dispatched) return yield* failed("routing-not-dispatched");
    yield* Deferred.await(runtime.started).pipe(
      Effect.timeoutOrElse({
        duration: PREPARE_TIMEOUT_MS,
        orElse: () => Effect.fail(failed("routing-dispatch-unconfirmed")),
      }),
    );
    if (!runtime.turnId) return yield* failed("routing-dispatch-unconfirmed");
    return runtime.turnId;
  }).bind(this);

  current(
    agentId: string,
  ): { agent: AgentSummary; sessionId?: string; client?: AgentClient; turnId?: string } | undefined {
    const runtime = this.#runtimes.get(agentId);
    if (runtime?.kind !== "ready") return undefined;
    return {
      agent: { ...runtime.agent, ...runtime.choice },
      ...(runtime.sessionId !== undefined ? { sessionId: runtime.sessionId } : {}),
      ...(runtime.client !== undefined ? { client: runtime.client } : {}),
      ...(runtime.turnId !== undefined ? { turnId: runtime.turnId } : {}),
    };
  }

  cancel(agentId: string, deliveryId?: string, beforeAbort?: (deliveryIds: readonly string[]) => void): boolean {
    const runtime = this.#runtimes.get(agentId);
    if (
      runtime === undefined ||
      (deliveryId !== undefined && !runtime.binding.deliveryIds.includes(deliveryId)) ||
      (runtime.kind === "ready" && (runtime.turnId !== undefined || runtime.dispatched))
    )
      return false;
    beforeAbort?.(runtime.binding.deliveryIds);
    runtime.controller.abort();
    return true;
  }

  release(agentId: string, turnId?: string): void {
    const runtime = this.#runtimes.get(agentId);
    if (
      runtime === undefined ||
      (runtime.kind === "ready" && runtime.turnId !== undefined && runtime.turnId !== turnId) ||
      (turnId !== undefined && (runtime.kind !== "ready" || runtime.turnId !== turnId))
    )
      return;
    this.#runtimes.delete(agentId);
    if (runtime.kind === "ready" && runtime.turnId === undefined)
      Deferred.doneUnsafe(runtime.started, Effect.fail(failed("routing-turn-not-started")));
    if (runtime.kind === "ready" && runtime.turnId !== undefined) {
      this.#history.set(`${agentId}\u0000${runtime.turnId}`, { ...runtime });
      for (const key of this.#history.keys()) {
        if (this.#history.size <= RUNTIME_HISTORY_LIMIT) break;
        this.#history.delete(key);
      }
    }
    runtime.controller.abort();
  }
}
