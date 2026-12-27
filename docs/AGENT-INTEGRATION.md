# Agent integration

The gateway provides model inference over HTTP on Windows. Run a complete
portable kit before connecting a client. A Git checkout is not a running server.

## Endpoints

Use the gateway port (default 8090), not the engine's internal port.

| Method | Path | Use |
| --- | --- | --- |
| GET | /health | Gateway health |
| GET | /v1/models | Model discovery |
| POST | /v1/chat/completions | Chat and function tools |
| POST | /v1/responses | Responses dialect |
| POST | /v1/messages | Anthropic Messages dialect |
| POST | /v1/messages/count_tokens | Messages token count |
| POST | /v1/responses/input_tokens | Responses input token count |

The implementation is a subset of these APIs, not full vendor compatibility.
Choose the single-call model ID `Qwen4-35B-A3B-Single` unless you explicitly
want a different gateway workflow. Set a finite output budget, start with
one request at a time on an 8 GiB GPU, and use a generous client timeout for
loading or long prompts.

## First request

From the repository root:

~~~powershell
curl.exe -fsS http://127.0.0.1:8090/health
curl.exe -fsS http://127.0.0.1:8090/v1/models
curl.exe -fsS http://127.0.0.1:8090/v1/chat/completions -H "Content-Type: application/json" --data-binary "@examples/chat.json"
~~~

Read `choices[0].message.content` and `choices[0].finish_reason` from a
non-streaming chat response. For streaming, send `stream: true` and consume
the SSE events until the terminal event, not just the first text fragment.
A disconnected or failed request should not be assumed to have completed.

An OpenAI-compatible SDK can use the same base URL and model ID. If the SDK
requires an API key at construction, pass a non-secret local placeholder;
do not send a real provider key to this local service.

## Function tools and MCP

The runtime generates tool calls. The calling agent owns tool discovery,
argument validation, permissions, execution and side effects. To try the
same simple function call used in the native verification code:

~~~powershell
curl.exe -fsS http://127.0.0.1:8090/v1/chat/completions -H "Content-Type: application/json" --data-binary "@examples/tool-call.json"
~~~

The expected finish reason is `tool_calls`; the assistant message contains
one call to `calculate_add` with JSON arguments. Check the tool name and
validate the arguments against your schema before executing anything.

For this example, the local tool returns 42. Append the complete assistant
message to the original messages, followed by a message with
`role: "tool"`, `tool_call_id` copied from the returned call and
`content: "42"`. Send the request again with `tool_choice: "none"` to get
the final answer.

The same flow works conceptually for an MCP-enabled agent: the host
discovers MCP tools, translates their schemas into function definitions,
validates the generated call, executes the authorized tool through its MCP
client, and returns the result to the model. There is **no public MCP
server or direct MCP transport** in this source snapshot. The native
`strata_mcp` option is not supported. Connect the API as a model provider,
not as an MCP endpoint.

## Compatibility limits

- Native function tools are supported; hosted web-search tools and
  external JSON-schema references are rejected.
- Do not assume vendor-managed conversations, background jobs or
  `previous_response_id` work: the native runtime rejects active values
  for those options.
- Keep the API on loopback. The default native gateway is not authenticated;
  remote access needs its own reviewed authentication and network boundary.

The request shapes above follow the actual verification path in
[runtime/src/launcher.rs](../runtime/src/launcher.rs). Supported and rejected
native options are in [runtime/src/native_options.rs](../runtime/src/native_options.rs).
The published project currently has historical inference evidence, not a
fresh test of the pinned SM86 binary.
