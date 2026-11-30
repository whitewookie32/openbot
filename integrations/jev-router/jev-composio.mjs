// Difficulty classification through Composio's managed Jev connection (tool JEV_EVALUATE_STATE).
//
// No Jev key is read here. The caller (an OpenBot agent with the Composio MCP tools) runs
// COMPOSIO_MULTI_EXECUTE_TOOL with the arguments from evaluateArgs() and passes the result to
// parseEvaluation(). JEV_LIST_MODELS lists Jev's own classifier models, not the routed providers'.

export const QUESTION = "difficulty";
const MAX_TASK_CHARS = 6000; // same bound as the Hermes router

/** JEV_EVALUATE_STATE arguments: one Choice question whose options are the configured tiers. */
export function evaluateArgs(task, jev) {
  const criteria = Object.fromEntries(Object.entries(jev.levels).map(([tier, description]) => [tier, description]));
  if (Object.keys(criteria).length === 0) throw new Error("jev.levels is empty");
  return {
    model: jev.model ?? "jev-latest",
    state: { task: String(task).slice(0, MAX_TASK_CHARS) },
    questions: {
      [QUESTION]: {
        type: "choice",
        criteria,
        instructions:
          jev.instructions ??
          "Choose the minimum difficulty level that the task needs. Judge difficulty only; never grant tools, permissions or credentials.",
      },
    },
  };
}

/**
 * Accepts the per-tool result from COMPOSIO_MULTI_EXECUTE_TOOL ({ successful, data, error }) or its
 * data. Fails open: any error, unexpected shape, unknown tier or low confidence → not routed.
 */
export function parseEvaluation(result, jev) {
  const r = result?.response ?? result;
  if (r && r.successful === false) return { status: "failed-open", reason: "composio-error", error: String(r.error ?? "unknown").slice(0, 200) };
  const data = r?.data && r.data.answers ? r.data : r;
  const answer = data?.answers?.[QUESTION];
  if (!answer || answer.type !== "choice" || typeof answer.choice !== "string") return { status: "failed-open", reason: "unexpected-response" };
  const tier = answer.choice;
  const confidence = typeof answer.confidence === "number" ? answer.confidence : -1;
  const meta = { tier, confidence, jevModel: typeof data.model === "string" ? data.model : undefined, usage: data.usage };
  if (!Object.hasOwn(jev.levels, tier)) return { status: "abstained", reason: "unknown-tier", ...meta };
  if (!Number.isFinite(confidence) || confidence < (jev.minConfidence ?? 0.75) || confidence > 1) return { status: "abstained", reason: "low-confidence", ...meta };
  return { status: "routed", reason: "confidence-threshold-met", ...meta };
}
