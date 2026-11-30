import type { McpServerConfig } from "@openbot/contracts/ipc";
import { Effect, Schema } from "effect";
import type { McpToolArguments, McpToolCallResult } from "../mcp-probe";
import type { JevEvaluationArguments } from "./jev-turn-runtime";

const Text = Schema.String.check(Schema.isMinLength(1));
const Envelope = Schema.Struct({ successful: Schema.Boolean, data: Schema.Unknown });
const JevAccount = Schema.Struct({
  id: Text,
  status: Schema.String,
  is_default: Schema.optionalKey(Schema.Boolean),
});
const SearchData = Schema.Struct({
  results: Schema.Array(Schema.Struct({ primary_tool_slugs: Schema.Array(Schema.String) })),
  toolkit_connection_statuses: Schema.Array(
    Schema.Struct({
      toolkit: Schema.String,
      has_active_connection: Schema.Boolean,
      accounts: Schema.Array(JevAccount),
    }),
  ),
  tool_schemas: Schema.Struct({
    JEV_EVALUATE_STATE: Schema.Struct({
      hasFullSchema: Schema.Literal(true),
      input_schema: Schema.Record(Schema.String, Schema.Unknown),
    }),
  }),
  session: Schema.Struct({ id: Text }),
});
const EvaluatedData = Schema.Struct({
  results: Schema.Array(
    Schema.Struct({
      response: Schema.Struct({
        successful: Schema.Boolean,
        data: Schema.optionalKey(Schema.Unknown),
        error: Schema.optionalKey(Schema.Unknown),
      }),
      tool_slug: Schema.Literal("JEV_EVALUATE_STATE"),
      index: Schema.Literal(0),
    }),
  ),
  total_count: Schema.Literal(1),
});
const decodeEnvelope = Schema.decodeUnknownSync(Envelope);
const decodeSearch = Schema.decodeUnknownSync(SearchData);
const decodeEvaluated = Schema.decodeUnknownSync(EvaluatedData);
const decodeJson = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Unknown));
const decodeContent = Schema.decodeUnknownSync(
  Schema.Array(Schema.Struct({ type: Schema.String, text: Schema.optionalKey(Schema.String) })),
);

interface ManagedToolOutcome {
  result?: McpToolCallResult;
  error?: string;
}

export interface ManagedJevPorts {
  servers(agentId: string): McpServerConfig[];
  call(config: McpServerConfig, name: string, args: McpToolArguments): Effect.Effect<ManagedToolOutcome, unknown>;
}

export class ManagedJevFailed extends Schema.TaggedError<ManagedJevFailed>()("ManagedJevFailed", {
  reason: Schema.String,
}) {}

function composioServer(config: McpServerConfig): boolean {
  if (!config.enabled || config.transport !== "http") return false;
  try {
    const url = new URL(config.url);
    return url.protocol === "https:" && url.hostname === "connect.composio.dev" && !url.username && !url.password;
  } catch {
    return false;
  }
}

function payload(result: McpToolCallResult): typeof Envelope.Type {
  if (result.isError) throw new ManagedJevFailed({ reason: "managed-jev-mcp-error" });
  if (result.structuredContent !== undefined) return decodeEnvelope(result.structuredContent);
  const texts = decodeContent(result.content).filter((block) => block.type === "text");
  if (texts.length !== 1) throw new ManagedJevFailed({ reason: "managed-jev-mcp-payload-ambiguous" });
  const text = texts[0];
  if (text?.text === undefined) throw new ManagedJevFailed({ reason: "managed-jev-mcp-payload-missing" });
  return decodeEnvelope(decodeJson(text.text));
}

function decodedOutcome(outcome: ManagedToolOutcome): typeof Envelope.Type {
  if (!outcome.result || outcome.error) throw new ManagedJevFailed({ reason: "managed-jev-connection-failed" });
  const value = payload(outcome.result);
  if (!value.successful) throw new ManagedJevFailed({ reason: "managed-jev-request-failed" });
  return value;
}

export const evaluateManagedJev = Effect.fn("evaluateManagedJev")(function* (
  agentId: string,
  args: JevEvaluationArguments,
  ports: ManagedJevPorts,
) {
  const matches = ports.servers(agentId).filter(composioServer);
  const config = matches[0];
  if (matches.length !== 1 || !config)
    return yield* new ManagedJevFailed({ reason: "managed-jev-composio-server-not-unique" });
  const searched = yield* ports.call(config, "COMPOSIO_SEARCH_TOOLS", {
    queries: [{ use_case: "Evaluate task difficulty with Jev choice questions" }],
    session: { generate_id: true },
  });
  const search = yield* Effect.try({
    try: () => decodeSearch(decodedOutcome(searched).data),
    catch: () => new ManagedJevFailed({ reason: "managed-jev-search-response-invalid" }),
  });
  if (!search.results.some((row) => row.primary_tool_slugs.includes("JEV_EVALUATE_STATE")))
    return yield* new ManagedJevFailed({ reason: "managed-jev-evaluate-tool-unavailable" });
  const accounts = search.toolkit_connection_statuses
    .filter((row) => row.toolkit === "jev" && row.has_active_connection)
    .flatMap((row) => row.accounts.filter((account) => account.status === "ACTIVE"));
  const uniqueAccounts = [...new Map(accounts.map((account) => [account.id, account])).values()];
  const defaults = uniqueAccounts.filter((account) => account.is_default);
  const account = uniqueAccounts.length === 1 ? uniqueAccounts[0] : defaults.length === 1 ? defaults[0] : undefined;
  if (!account) return yield* new ManagedJevFailed({ reason: "managed-jev-active-account-not-unique" });
  const executed = yield* ports.call(config, "COMPOSIO_MULTI_EXECUTE_TOOL", {
    session_id: search.session.id,
    tools: [{ tool_slug: "JEV_EVALUATE_STATE", arguments: args, account: account.id }],
    sync_response_to_workbench: false,
    current_step: "EVALUATING_TASK_DIFFICULTY",
  });
  return yield* Effect.try({
    try: () => {
      const data = decodeEvaluated(decodedOutcome(executed).data);
      const result = data.results[0];
      if (data.results.length !== 1 || !result)
        throw new ManagedJevFailed({ reason: "managed-jev-evaluation-not-unique" });
      return result.response;
    },
    catch: () => new ManagedJevFailed({ reason: "managed-jev-evaluation-response-invalid" }),
  });
});
