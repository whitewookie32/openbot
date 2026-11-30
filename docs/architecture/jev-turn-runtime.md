# Jev turn runtime

The optional host hook selects a model before task-specific provider acquisition. It does not update the saved agent profile.

`OPENBOT_TURN_ROUTER_MANIFEST` names an absolute JSON file on the host. Without this variable, the host keeps its existing behavior. The manifest selects a fixed set of agent IDs when the service starts. Other agents keep their existing scheduling, provider checks, and backup behavior.

The manifest has these fields:

```json
{
	"command": "/absolute/path/to/node",
	"worker": "/absolute/path/to/pre-turn-worker.mjs",
	"settings": "/absolute/path/to/settings.example.json",
	"agentIds": ["selected-agent-id"],
	"refreshDirectory": "/absolute/path/to/refresh"
}
```

The worker is the existing Jev router adapter. Its location is explicit. The host does not load code from a web page or a model response. It starts the worker with no shell and a small environment that has no provider credentials.

## Runtime ownership

`TurnRuntimeRouting` owns one preparation or running runtime per selected agent. Routed turns for that agent run in sequence. A turn cannot replace a dedicated client that another lane still uses. Background work can hold a new routed delivery.

The scheduler verifies attachments and applies pending user settings before preparation. Deliveries stay queued while the classifier runs. The decision binds the ordered delivery IDs, complete task text digest, profile revision, and a 60-second deadline. Settings and manifest content are checked again before acquisition and dispatch. Each final guard also checks the current mailbox contents and cancellation state.

The host checks the complete task text with its native secret redactor before it starts the worker. Changed text keeps the saved runtime and reaches no classifier. A task hash records that trusted host check. The worker verifies the hash before it skips its legacy Python gate. The hash is a protocol binding, not proof of a human approval.

The worker requests fresh native model listings, fresh models.dev metadata, and one managed Composio Jev evaluation. The host accepts only those operations. It checks the exact configured classifier model, criteria, instructions, and task prefix. No agent message or turn is started to classify a task. The existing classifier limit is 6,000 characters. Binding covers the complete delivery text, but classification uses that prefix. Attachment bytes and conversation history are not added to the Jev request.

Composio access uses the enabled server that the agent can use. The host discovers the Jev tool and active account through that managed connection. It does not pass authentication material to the worker. The newest compatible model remains limited by the configured provider policy and tier families. A two-hour refresh result is advisory. It cannot replace fresh inputs.

The selected provider, account, model, and reasoning effort remain in memory. Sessions, capacity checks, thread reuse, Stop, steering, compaction, and usage receive that runtime. Profile reads still show the saved profile. Completion releases the active runtime. Bounded session and turn history supports late usage events.

## Cancellation and failure

A stop before dispatch aborts preparation and interrupts its bound deliveries. A stop after dispatch waits for the actual turn ID, then interrupts the selected client and session. An unknown acknowledgment returns an error rather than claiming that the provider stopped.

An uncertain `turn/start` retains the runtime lease. The host does not classify or dispatch that delivery again. A later start notification binds the actual turn so Stop can address it. Automatic backup and account-pool moves are disabled for selected agents. A routed refusal cannot use those paths to change a saved profile.

Classifier errors, low confidence, expired decisions, stale settings, or changed deliveries refuse or hold the start. They do not select a fixed fallback model. A local sensitive-text gate deliberately keeps the saved runtime.

## Verification

The real service check uses temporary SQLite state and external provider stand-ins:

```sh
node --import tsx scripts/turn-runtime-routing-e2e.ts
```

The worker check uses the actual adapter process and managed-tool parsers. Its external service responses are synthetic:

```sh
node --import tsx scripts/jev-turn-runtime-e2e.ts /absolute/path/to/pre-turn-worker.mjs /absolute/path/to/node
```

Both checks write reports under `.openbot-build/`. Neither check reads a real account credential or sends a paid classifier request. The second check needs the separately supplied router adapter, so it is a local integration check. CI runs the service check.

Activation requires a host build that contains this change and a launch with the manifest variable. Changing an agent instruction or registering an MCP tool cannot activate this host hook. An existing signed installation is not modified by this source change.
