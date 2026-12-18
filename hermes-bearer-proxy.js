// hermes-bearer-proxy.js
//
// Copyright (c) 2026 Rehan Dwiandra - personal, non-commercial use only.
// See the LICENSE file for terms.
//
// This proxy sits between local AI-agent clients (Hermes, Odysseus, etc.)
// and an Anthropic-compatible upstream gateway, and does three things:
//
// 1. Auth rewrite: the gateway requires `Authorization: Bearer <key>`, but
//    some clients (e.g. Hermes' built-in `anthropic` provider) only know
//    how to send `x-api-key`. This proxy accepts either and always
//    forwards Bearer upstream. No secret is hardcoded - it just relays
//    whatever key the calling client sent.
//
// 2. /v1/models + /v1 stub: some clients (e.g. Odysseus) probe these paths
//    to confirm a custom endpoint is alive before they'll let you use it.
//    The real gateway only implements POST /v1/messages and correctly
//    404s on those probe paths. This proxy answers them locally with a
//    small hand-maintained model list instead.
//
// 3. OpenAI <-> Anthropic translation: some clients (e.g. Odysseus) send
//    real chat requests in OpenAI's /v1/chat/completions shape. The real
//    gateway only understands Anthropic's /v1/messages shape. This proxy
//    translates the request on the way in and the response (including
//    streamed responses) on the way back out.
//
// Usage:
//   node hermes-bearer-proxy.js          (single run)
//   ./run-proxy.sh                       (supervised - auto-restarts on crash)
//
// Updates itself from GitHub (see README "Updates"); AUTO_UPDATE=0 turns it off.
//
// On first run it asks for your gateway host and (optionally) a GitHub repo
// to check for updates, then saves both to ~/.hermes-proxy/config.json. The
// gateway address never lives in this file, so the script can be published
// without revealing where it forwards to. Env vars TARGET_HOST/TARGET_PORT
// still override the saved config.
//
// Tunables (env vars): UPSTREAM_TIMEOUT_MS (default 60000, header-arrival
// timeout), NONSTREAM_TIMEOUT_MS (default 600000), UPSTREAM_RETRIES
// (default 2), RETRY_BASE_DELAY_MS (default 500), FORCED_MODEL, MAX_TOKENS
// (default 128000), EFFORT (default: use the client's).
//
// Point your client's base URL at http://127.0.0.1:8787 instead of the
// gateway directly. Keep this running in its own terminal window the whole
// time you want any of those clients to reach the gateway.

const http = require('http');
const https = require('https');
const fs = require('fs');
const os = require('os');
const path = require('path');
const readline = require('readline');

const VERSION = '1.8.0';

// Set this to 'owner/repo' before building exes you hand out to other
// people - it bakes the update source into the binary so they're never
// prompted for it and their exes auto-update from your GitHub releases.
// (This only names a public repo; the gateway address still lives in each
// user's local config, never in the source.)
const DEFAULT_UPDATE_REPO = 'isoldeapos/bearerProxy';

// True when running as a bun-compiled executable (process.execPath is the
// binary itself rather than node/bun). Controls how update instructions are
// phrased and whether --self-update is allowed to replace the executable.
const IS_COMPILED = (() => {
  const base = path.basename(process.execPath).toLowerCase();
  return !base.startsWith('node') && !base.startsWith('bun');
})();

// Resolved at startup from env > ~/.hermes-proxy/config.json > first-run
// prompt. Deliberately NOT hardcoded - see header comment.
let TARGET_HOST;
let TARGET_PORT;

const LISTEN_PORT = parseInt(process.env.LISTEN_PORT, 10) || 8787;
const LISTEN_HOST = '127.0.0.1';
const ANTHROPIC_VERSION = '2023-06-01';
const MAX_BODY_BYTES = 50 * 1024 * 1024; // 50 MB safety cap on request bodies

// How long to wait for the gateway to send *response headers* before giving
// up on that attempt. Deliberately applies only up to headers: once a
// streamed response starts, chunks may legitimately sit quiet for a while
// and must not be killed by this timer. Note that on NON-streaming requests
// the gateway sends headers only after generating the full completion, so
// don't set this lower than your longest non-streaming generation.
// Override: UPSTREAM_TIMEOUT_MS=15000 node hermes-bearer-proxy.js
const UPSTREAM_TIMEOUT_MS = parseInt(process.env.UPSTREAM_TIMEOUT_MS, 10) || 60000;

// Header timeout for NON-streaming /v1/messages requests. The gateway only
// sends headers once the whole answer is generated, which at max effort can
// take minutes - a 60s limit would kill it and retry, paying several times.
const NONSTREAM_TIMEOUT_MS = parseInt(process.env.NONSTREAM_TIMEOUT_MS, 10) || 600000;

// Transient-failure retries. A request is retried only while it is still
// safe to do so - i.e. before a single response byte has been forwarded to
// the client. Retryable: 502/503/504 from the gateway, connection errors,
// and header timeouts. UPSTREAM_RETRIES is the number of *re*-attempts, so
// 2 means up to 3 total attempts.
const UPSTREAM_RETRIES = parseInt(process.env.UPSTREAM_RETRIES, 10) || 2;
const RETRY_BASE_DELAY_MS = parseInt(process.env.RETRY_BASE_DELAY_MS, 10) || 500;
const RETRYABLE_STATUS = new Set([502, 503, 504]);

// ---------------------------------------------------------------------------
// Logging - timestamped, colored when stdout is a TTY
// ---------------------------------------------------------------------------
const USE_COLOR = process.stdout.isTTY && !process.env.NO_COLOR;
const paint = (code, s) => (USE_COLOR ? `\x1b[${code}m${s}\x1b[0m` : s);
const dim = (s) => paint('2', s);
const green = (s) => paint('32', s);
const yellow = (s) => paint('33', s);
const red = (s) => paint('31', s);
const cyan = (s) => paint('36', s);

function ts() {
  return dim(new Date().toISOString().replace('T', ' ').slice(0, 19));
}

const log = {
  info: (msg) => console.log(`${ts()} ${msg}`),
  warn: (msg) => console.warn(`${ts()} ${yellow(msg)}`),
  error: (msg) => console.error(`${ts()} ${red(msg)}`),
  update: (msg) => console.log(`${ts()} ${cyan('[update]')} ${msg}`),
};

function statusColor(code) {
  if (code >= 500) return red(code);
  if (code >= 400) return yellow(code);
  return green(code);
}

// Reuse upstream TLS connections. Without this, every proxied request pays
// a fresh TCP + TLS handshake to the gateway - noticeable when many agents
// hit the proxy concurrently.
const UPSTREAM_AGENT = new https.Agent({
  keepAlive: true,
  maxSockets: 256, // per-host cap on concurrent upstream sockets
  keepAliveMsecs: 30000,
});

// ---------------------------------------------------------------------------
// Fake /v1/models + /v1 responses
// ---------------------------------------------------------------------------
// Hand-maintained, not fetched from anywhere real - the gateway has no
// /v1/models endpoint to query. The proxy is pinned to a single model: it
// is the only one advertised on /v1/models, and every proxied request has
// its model field rewritten to it regardless of what the client asked for.
// Override: FORCED_MODEL=some-other-id node hermes-bearer-proxy.js
const FORCED_MODEL = process.env.FORCED_MODEL || 'qwen3.7-plus';
const STUB_MODELS = [FORCED_MODEL];

// The Opus 5.5 request cleanup below (adaptive thinking, effort, max_tokens
// floors, dropping sampling params) only applies when pinned to a Claude
// model. Any other model just gets its model field rewritten.
const CLAUDE_CLEANUP = /^claude-/i.test(FORCED_MODEL);

// max_tokens is set per request: the client's own value, raised to at least
//   a floor that depends on the effort level (thinking tokens count against
//   max_tokens, so a small client value would leave no room for the answer),
//   and capped at MAX_TOKENS. 128000 is Opus 5.5's hard maximum (the gateway
//   400s above it). Not reserving 128K on every request keeps quota-counting
//   gateways from charging the full ceiling each time.
// Effort (thinking depth) comes from the client, e.g. Hermes'
//   reasoning_effort. Opus 5.5 uses medium when none is sent. EFFORT forces
//   one value for every request instead: low | medium | high | xhigh | max.
// Override: MAX_TOKENS=32000 EFFORT=high node hermes-bearer-proxy.js
const MAX_TOKENS = parseInt(process.env.MAX_TOKENS, 10) || 128000;
const VALID_EFFORTS = new Set(['low', 'medium', 'high', 'xhigh', 'max']);
// Minimum max_tokens per effort level. No effort sent = Opus 5.5's medium.
const MIN_TOKENS_BY_EFFORT = { low: 8192, medium: 16384, high: 32768, xhigh: 65536, max: 128000 };
const EFFORT = VALID_EFFORTS.has(process.env.EFFORT) ? process.env.EFFORT : null;

// Map a client's effort/reasoning value onto an Opus 5.5 effort level.
// Covers OpenAI names (minimal, none) and names some agents use above "high"
// (ultra, highest). Returns null for anything unrecognized.
function toEffort(value) {
  if (typeof value !== 'string') return null;
  const v = value.trim().toLowerCase();
  if (VALID_EFFORTS.has(v)) return v;
  if (v === 'minimal' || v === 'none' || v === 'min') return 'low';
  if (v === 'extra-high' || v === 'extra_high' || v === 'very_high') return 'xhigh';
  if (v === 'ultra' || v === 'highest' || v === 'maximum') return 'max';
  return null;
}

// Make a /v1/messages body valid for Opus 5.5 and apply the forced settings.
// Thinking is always on for Opus 5.5 and cannot be turned off, and the model
// rejects (400) several things older clients still send, so those are
// rewritten instead of being passed through to fail:
//   - thinking {type:'disabled'} / {type:'enabled', budget_tokens} -> adaptive
//   - unrecognized effort value                                     -> removed
//   - temperature / top_p / top_k                                  -> removed
//   - tool_choice {type:'any'} / {type:'tool'}                      -> auto
// Mutates and returns `body`.
function applyModelSettings(body) {
  const before = {
    model: body.model,
    max_tokens: body.max_tokens,
    effort: body.output_config?.effort,
    thinking: body.thinking?.type,
  };
  body.model = FORCED_MODEL;

  if (!CLAUDE_CLEANUP) {
    log.info(`    model ${before.model ?? '-'} -> ${body.model}`);
    return body;
  }

  if (body.thinking && body.thinking.type !== 'adaptive') {
    body.thinking = { type: 'adaptive' };
  }

  const oc = { ...(body.output_config || {}) };
  const effort = EFFORT || toEffort(oc.effort);
  if (effort) oc.effort = effort;
  else delete oc.effort;
  if (Object.keys(oc).length > 0) body.output_config = oc;
  else delete body.output_config;

  const requested = Number.isFinite(body.max_tokens) && body.max_tokens > 0 ? body.max_tokens : 0;
  const floor = MIN_TOKENS_BY_EFFORT[effort || 'medium'];
  body.max_tokens = Math.min(MAX_TOKENS, Math.max(requested, floor));

  delete body.temperature;
  delete body.top_p;
  delete body.top_k;

  const tc = body.tool_choice;
  if (tc && (tc.type === 'any' || tc.type === 'tool')) {
    body.tool_choice = { type: 'auto' };
    if (tc.disable_parallel_tool_use !== undefined) {
      body.tool_choice.disable_parallel_tool_use = tc.disable_parallel_tool_use;
    }
  }

  // One line per request so it's visible what the client asked for and what
  // was actually sent, e.g. whether an agent's effort setting arrives.
  log.info(
    `    model ${before.model ?? '-'} -> ${body.model}, max_tokens ${before.max_tokens ?? '-'} -> ${body.max_tokens}, ` +
      `effort ${before.effort ?? '-'} -> ${body.output_config?.effort ?? 'default'}, ` +
      `thinking ${before.thinking ?? '-'} -> ${body.thinking?.type ?? 'adaptive'}`
  );
  return body;
}

function sendModelsStub(res) {
  const body = JSON.stringify({
    object: 'list',
    data: STUB_MODELS.map((id) => ({
      id,
      object: 'model',
      created: 0,
      owned_by: 'upstream-gateway',
    })),
  });
  res.writeHead(200, { 'content-type': 'application/json' });
  res.end(body);
}

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------
function extractKey(headers) {
  if (headers['x-api-key']) return headers['x-api-key'];
  const auth = headers['authorization'];
  if (auth && auth.toLowerCase().startsWith('bearer ')) return auth.slice(7);
  return null;
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let data = '';
    let size = 0;
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        reject(new Error('Request body too large'));
        req.destroy();
        return;
      }
      data += chunk;
    });
    req.on('end', () => resolve(data));
    req.on('error', reject);
  });
}

// Binary-safe variant of readBody - used where the body must be replayable
// for retries and may not be UTF-8 text.
function readBodyBuffer(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        reject(new Error('Request body too large'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => resolve(Buffer.concat(chunks)));
    req.on('error', reject);
  });
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// ---------------------------------------------------------------------------
// Upstream request with header-timeout + transient-failure retry
// ---------------------------------------------------------------------------
// One attempt: resolves with proxyRes once response headers arrive, rejects
// on connection error or if headers don't arrive within UPSTREAM_TIMEOUT_MS.
// `ctx.current` tracks the in-flight request so the caller can destroy it if
// the client disconnects mid-retry-loop.
function upstreamOnce(options, bodyBuffer, ctx) {
  const timeoutMs = ctx.timeoutMs || UPSTREAM_TIMEOUT_MS;
  return new Promise((resolve, reject) => {
    const proxyReq = https.request(options, (proxyRes) => {
      clearTimeout(timer);
      resolve(proxyRes);
    });
    ctx.current = proxyReq;
    const timer = setTimeout(() => {
      const err = new Error(`upstream timed out after ${timeoutMs}ms waiting for response headers`);
      err.code = 'UPSTREAM_TIMEOUT';
      proxyReq.destroy(err);
    }, timeoutMs);
    proxyReq.on('error', (err) => {
      clearTimeout(timer);
      reject(err);
    });
    if (bodyBuffer && bodyBuffer.length > 0) proxyReq.write(bodyBuffer);
    proxyReq.end();
  });
}

// Retry loop around upstreamOnce. Retries 502/503/504 responses, connection
// errors, and header timeouts, with exponential backoff. This is safe
// because nothing has been written to the client yet when it runs - the
// caller only starts forwarding once this resolves. Mid-stream failures
// (after headers) are NOT retried; replaying into a half-written response
// would corrupt it.
async function upstreamWithRetry(options, bodyBuffer, ctx, label) {
  let lastFailure;
  for (let attempt = 0; attempt <= UPSTREAM_RETRIES; attempt++) {
    if (attempt > 0) {
      const delay = RETRY_BASE_DELAY_MS * 2 ** (attempt - 1);
      log.warn(
        `[retry] ${label}: ${lastFailure} - attempt ${attempt + 1}/${UPSTREAM_RETRIES + 1} in ${delay}ms`
      );
      await sleep(delay);
    }
    if (ctx.aborted) {
      const err = new Error('client disconnected during retry');
      err.code = 'CLIENT_GONE';
      throw err;
    }
    try {
      const proxyRes = await upstreamOnce(options, bodyBuffer, ctx);
      if (RETRYABLE_STATUS.has(proxyRes.statusCode) && attempt < UPSTREAM_RETRIES) {
        lastFailure = `gateway returned ${proxyRes.statusCode}`;
        proxyRes.resume(); // drain and discard so the socket can be reused
        continue;
      }
      return proxyRes;
    } catch (err) {
      if (err.code === 'CLIENT_GONE') throw err;
      lastFailure = err.message;
      if (attempt >= UPSTREAM_RETRIES) throw err;
    }
  }
  throw new Error(lastFailure); // unreachable, but keeps the types honest
}

// Map an exhausted-retries error onto a client-facing status code.
function upstreamErrorStatus(err) {
  return err.code === 'UPSTREAM_TIMEOUT' ? 504 : 502;
}

function mapStopReason(reason) {
  switch (reason) {
    case 'max_tokens':
      return 'length';
    case 'tool_use':
      return 'tool_calls';
    default:
      return 'stop'; // end_turn, stop_sequence, anything else
  }
}

// ---------------------------------------------------------------------------
// OpenAI multi-part content -> Anthropic content blocks
// ---------------------------------------------------------------------------
// String content passes through untouched. Array content gets each part
// converted: OpenAI text parts happen to match Anthropic's text block shape,
// but image parts do not - OpenAI uses {type:'image_url'}, Anthropic wants
// {type:'image', source:{...}}. Both data: URLs and http(s) URLs are handled.
function convertContentParts(content) {
  if (typeof content === 'string' || content == null) return content;
  if (!Array.isArray(content)) return JSON.stringify(content);
  return content.map((part) => {
    if (part.type === 'text') return { type: 'text', text: part.text };
    if (part.type === 'image_url') {
      const url = (part.image_url && part.image_url.url) || '';
      const m = url.match(/^data:(image\/[a-z0-9+.-]+);base64,(.*)$/is);
      if (m) {
        return { type: 'image', source: { type: 'base64', media_type: m[1], data: m[2] } };
      }
      return { type: 'image', source: { type: 'url', url } };
    }
    // Unknown part type - degrade to text rather than sending a shape the
    // gateway will reject outright.
    return { type: 'text', text: JSON.stringify(part) };
  });
}

// ---------------------------------------------------------------------------
// OpenAI /v1/chat/completions request -> Anthropic /v1/messages request
// ---------------------------------------------------------------------------
function openaiToAnthropicRequest(body) {
  const messages = Array.isArray(body.messages) ? body.messages : [];
  const systemParts = [];
  const anthropicMessages = [];

  for (const msg of messages) {
    if (msg.role === 'system') {
      systemParts.push(typeof msg.content === 'string' ? msg.content : JSON.stringify(msg.content));
      continue;
    }

    if (msg.role === 'tool') {
      anthropicMessages.push({
        role: 'user',
        content: [
          {
            type: 'tool_result',
            tool_use_id: msg.tool_call_id,
            content: typeof msg.content === 'string' ? msg.content : JSON.stringify(msg.content),
          },
        ],
      });
      continue;
    }

    if (msg.role === 'assistant' && Array.isArray(msg.tool_calls) && msg.tool_calls.length > 0) {
      const blocks = [];
      if (msg.content) {
        blocks.push({
          type: 'text',
          text: typeof msg.content === 'string' ? msg.content : JSON.stringify(msg.content),
        });
      }
      for (const call of msg.tool_calls) {
        let input;
        try {
          input = JSON.parse(call.function.arguments || '{}');
        } catch (e) {
          input = { _raw_arguments: call.function.arguments };
        }
        blocks.push({ type: 'tool_use', id: call.id, name: call.function.name, input });
      }
      anthropicMessages.push({ role: 'assistant', content: blocks });
      continue;
    }

    // Plain user/assistant content - convert multi-part arrays (esp. images)
    anthropicMessages.push({ role: msg.role, content: convertContentParts(msg.content) });
  }

  const anthropicBody = {
    model: FORCED_MODEL,
    messages: anthropicMessages,
    // Anthropic requires max_tokens; OpenAI doesn't. Newer OpenAI clients
    // send max_completion_tokens instead of max_tokens - honor both.
    max_tokens: body.max_tokens ?? body.max_completion_tokens ?? 4096,
    stream: !!body.stream,
  };

  if (systemParts.length > 0) anthropicBody.system = systemParts.join('\n\n');
  if (body.temperature !== undefined) anthropicBody.temperature = body.temperature;
  if (body.top_p !== undefined) anthropicBody.top_p = body.top_p;
  if (body.stop !== undefined) {
    anthropicBody.stop_sequences = Array.isArray(body.stop) ? body.stop : [body.stop];
  }

  if (Array.isArray(body.tools) && body.tools.length > 0) {
    anthropicBody.tools = body.tools
      .filter((t) => t.type === 'function' && t.function)
      .map((t) => ({
        name: t.function.name,
        description: t.function.description || '',
        input_schema: t.function.parameters || { type: 'object', properties: {} },
      }));
  }

  if (body.tool_choice === 'required') {
    anthropicBody.tool_choice = { type: 'any' };
  } else if (typeof body.tool_choice === 'object' && body.tool_choice?.function?.name) {
    anthropicBody.tool_choice = { type: 'tool', name: body.tool_choice.function.name };
  } else if (body.tool_choice === 'auto') {
    anthropicBody.tool_choice = { type: 'auto' };
  }
  // body.tool_choice === 'none' has no Anthropic equivalent - omitted; not
  // sending tool_choice leaves Anthropic on its own default behavior.

  // OpenAI-style effort: reasoning_effort (chat completions) or
  // reasoning.effort (responses-style). Hermes sends the former.
  const clientEffort = body.reasoning_effort ?? body.reasoning?.effort;
  if (CLAUDE_CLEANUP && clientEffort !== undefined) anthropicBody.output_config = { effort: clientEffort };

  return applyModelSettings(anthropicBody);
}

// ---------------------------------------------------------------------------
// Anthropic /v1/messages response -> OpenAI chat/completions response
// (non-streaming case)
// ---------------------------------------------------------------------------
function anthropicToOpenaiMessage(content) {
  let text = '';
  const toolCalls = [];
  for (const block of content || []) {
    if (block.type === 'text') text += block.text;
    else if (block.type === 'tool_use') {
      toolCalls.push({
        id: block.id,
        type: 'function',
        function: { name: block.name, arguments: JSON.stringify(block.input || {}) },
      });
    }
  }
  const message = { role: 'assistant', content: text.length > 0 ? text : null };
  if (toolCalls.length > 0) message.tool_calls = toolCalls;
  return message;
}

function anthropicToOpenaiResponse(a) {
  return {
    id: a.id || `chatcmpl-${Date.now()}`,
    object: 'chat.completion',
    created: Math.floor(Date.now() / 1000),
    model: a.model,
    choices: [
      {
        index: 0,
        message: anthropicToOpenaiMessage(a.content),
        finish_reason: mapStopReason(a.stop_reason),
      },
    ],
    usage: {
      prompt_tokens: a.usage?.input_tokens || 0,
      completion_tokens: a.usage?.output_tokens || 0,
      total_tokens: (a.usage?.input_tokens || 0) + (a.usage?.output_tokens || 0),
    },
  };
}

// ---------------------------------------------------------------------------
// Streaming: translate Anthropic SSE events into OpenAI-style SSE chunks
// as they arrive
// ---------------------------------------------------------------------------
function makeStreamTranslator(res, model, includeUsage) {
  const id = `chatcmpl-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
  const created = Math.floor(Date.now() / 1000);
  let buffer = '';

  // Anthropic's evt.index is the *content block* index (a text block ahead
  // of the first tool_use pushes tool blocks to index 1+). OpenAI clients
  // expect tool_calls[].index to be 0-based and sequential per tool call,
  // so remap: Anthropic block index -> our own counter.
  const toolIdxByBlock = new Map();
  let nextToolIdx = 0;

  // Token usage, accumulated for an optional final usage chunk
  // (stream_options: {include_usage: true}).
  let inputTokens = 0;
  let outputTokens = 0;

  function writeChunk(deltaObj, finishReason) {
    if (res.writableEnded) return;
    const chunk = {
      id,
      object: 'chat.completion.chunk',
      created,
      model,
      choices: [{ index: 0, delta: deltaObj, finish_reason: finishReason }],
    };
    res.write(`data: ${JSON.stringify(chunk)}\n\n`);
  }

  function handleEvent(dataStr) {
    let evt;
    try {
      evt = JSON.parse(dataStr);
    } catch (e) {
      return; // ignore malformed/keepalive lines
    }

    switch (evt.type) {
      case 'message_start':
        inputTokens = evt.message?.usage?.input_tokens || 0;
        writeChunk({ role: 'assistant', content: '' }, null);
        break;

      case 'content_block_start':
        if (evt.content_block?.type === 'tool_use') {
          const toolIdx = nextToolIdx++;
          toolIdxByBlock.set(evt.index, toolIdx);
          writeChunk(
            {
              tool_calls: [
                {
                  index: toolIdx,
                  id: evt.content_block.id,
                  type: 'function',
                  function: { name: evt.content_block.name, arguments: '' },
                },
              ],
            },
            null
          );
        }
        break;

      case 'content_block_delta':
        if (evt.delta?.type === 'text_delta') {
          writeChunk({ content: evt.delta.text }, null);
        } else if (evt.delta?.type === 'input_json_delta') {
          const toolIdx = toolIdxByBlock.get(evt.index);
          if (toolIdx !== undefined) {
            writeChunk(
              { tool_calls: [{ index: toolIdx, function: { arguments: evt.delta.partial_json || '' } }] },
              null
            );
          }
        }
        break;

      case 'message_delta':
        if (evt.usage?.output_tokens !== undefined) outputTokens = evt.usage.output_tokens;
        if (evt.delta?.stop_reason) {
          writeChunk({}, mapStopReason(evt.delta.stop_reason));
        }
        break;

      case 'message_stop':
        if (res.writableEnded) break;
        if (includeUsage) {
          const usageChunk = {
            id,
            object: 'chat.completion.chunk',
            created,
            model,
            choices: [],
            usage: {
              prompt_tokens: inputTokens,
              completion_tokens: outputTokens,
              total_tokens: inputTokens + outputTokens,
            },
          };
          res.write(`data: ${JSON.stringify(usageChunk)}\n\n`);
        }
        res.write('data: [DONE]\n\n');
        res.end();
        break;

      default:
        break; // content_block_stop, ping, etc. - nothing to emit
    }
  }

  return function feed(rawChunk) {
    if (res.writableEnded) return;
    buffer += rawChunk;
    let sepIndex;
    while ((sepIndex = buffer.indexOf('\n\n')) !== -1) {
      const block = buffer.slice(0, sepIndex);
      buffer = buffer.slice(sepIndex + 2);
      const dataLines = block
        .split('\n')
        .filter((line) => line.startsWith('data:'))
        .map((line) => line.slice(5).trim());
      // Per the SSE spec, multiple data: lines in one event join with '\n'
      if (dataLines.length > 0) handleEvent(dataLines.join('\n'));
    }
  };
}

// ---------------------------------------------------------------------------
// Generic Bearer-rewrite forward - used for native /v1/messages calls
// (e.g. from Hermes) and anything that isn't the chat/completions shim
// ---------------------------------------------------------------------------
async function forwardRaw(req, res) {
  const headers = { ...req.headers };
  const key = extractKey(headers);
  delete headers['x-api-key'];
  delete headers['host'];
  // Strip hop-by-hop headers - they describe the client<->proxy connection,
  // not the proxy<->gateway one.
  delete headers['connection'];
  delete headers['keep-alive'];
  delete headers['proxy-authorization'];
  delete headers['te'];
  delete headers['upgrade'];
  if (key) headers['authorization'] = `Bearer ${key}`;

  // Buffer the request body so it can be replayed on retry. (The old
  // req.pipe(proxyReq) approach made retries impossible - the body was gone
  // after the first attempt.)
  let bodyBuffer = await readBodyBuffer(req);

  // Native /v1/messages requests (e.g. from Hermes): pin the model and apply
  // the forced generation settings. Non-JSON bodies pass through untouched.
  let isNonStreamMessages = false;
  if (req.method === 'POST' && req.url.split('?')[0] === '/v1/messages') {
    try {
      const parsed = JSON.parse(bodyBuffer.toString('utf8'));
      if (parsed && typeof parsed === 'object') {
        applyModelSettings(parsed);
        isNonStreamMessages = !parsed.stream;
        bodyBuffer = Buffer.from(JSON.stringify(parsed));
      }
    } catch (e) {
      /* leave body as-is */
    }
  }
  delete headers['transfer-encoding'];
  headers['content-length'] = bodyBuffer.length;

  // If the client goes away, abort any in-flight/queued upstream attempt.
  const ctx = { aborted: false, current: null, timeoutMs: isNonStreamMessages ? NONSTREAM_TIMEOUT_MS : 0 };
  res.on('close', () => {
    if (!res.writableEnded) {
      ctx.aborted = true;
      if (ctx.current) ctx.current.destroy();
    }
  });

  let proxyRes;
  try {
    proxyRes = await upstreamWithRetry(
      { hostname: TARGET_HOST, port: TARGET_PORT, path: req.url, method: req.method, headers, agent: UPSTREAM_AGENT },
      bodyBuffer,
      ctx,
      `${req.method} ${req.url}`
    );
  } catch (err) {
    log.error(`Upstream request failed after retries: ${err.message}`);
    if (res.writableEnded) return;
    if (!res.headersSent) res.writeHead(upstreamErrorStatus(err), { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: 'proxy_upstream_error', message: err.message }));
    return;
  }

  res.writeHead(proxyRes.statusCode, proxyRes.headers);
  proxyRes.pipe(res);
  // Mid-stream upstream failure - too late to retry, just close out.
  proxyRes.on('error', (err) => {
    log.error(`Upstream response error mid-stream: ${err.message}`);
    if (!res.writableEnded) res.end();
  });
}

// ---------------------------------------------------------------------------
// OpenAI-shaped /v1/chat/completions handler - translates both directions
// ---------------------------------------------------------------------------
async function handleChatCompletions(req, res) {
  const key = extractKey(req.headers);
  const rawBody = await readBody(req);

  let openaiBody;
  try {
    openaiBody = JSON.parse(rawBody);
  } catch (e) {
    res.writeHead(400, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: { message: 'Invalid JSON body', type: 'invalid_request_error' } }));
    return;
  }

  const anthropicBody = openaiToAnthropicRequest(openaiBody);
  const payload = JSON.stringify(anthropicBody);
  const includeUsage = !!openaiBody.stream_options?.include_usage;

  const upstreamHeaders = {
    'content-type': 'application/json',
    'content-length': Buffer.byteLength(payload),
    'anthropic-version': ANTHROPIC_VERSION,
  };
  if (key) upstreamHeaders['authorization'] = `Bearer ${key}`;

  // Client disconnected (agent killed, tab closed, timeout) - stop the
  // upstream request too instead of paying for tokens nobody will read.
  const ctx = { aborted: false, current: null, timeoutMs: anthropicBody.stream ? 0 : NONSTREAM_TIMEOUT_MS };
  res.on('close', () => {
    if (!res.writableEnded) {
      ctx.aborted = true;
      if (ctx.current) ctx.current.destroy();
    }
  });

  let proxyRes;
  try {
    proxyRes = await upstreamWithRetry(
      {
        hostname: TARGET_HOST,
        port: TARGET_PORT,
        path: '/v1/messages',
        method: 'POST',
        headers: upstreamHeaders,
        agent: UPSTREAM_AGENT,
      },
      Buffer.from(payload),
      ctx,
      'POST /v1/chat/completions'
    );
  } catch (err) {
    log.error(`Upstream request failed after retries: ${err.message}`);
    if (res.writableEnded) return;
    if (!res.headersSent) res.writeHead(upstreamErrorStatus(err), { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: { message: err.message, type: 'proxy_upstream_error' } }));
    return;
  }

  // On stream requests the gateway still sends errors as a plain JSON
  // body. Don't feed that into the SSE translator (it would silently
  // swallow it) - buffer it and pass it through as JSON instead.
  if (anthropicBody.stream && proxyRes.statusCode < 400) {
    res.writeHead(proxyRes.statusCode, {
      'content-type': 'text/event-stream',
      'cache-control': 'no-cache',
      connection: 'keep-alive',
    });
    const feed = makeStreamTranslator(res, anthropicBody.model, includeUsage);
    proxyRes.setEncoding('utf8');
    proxyRes.on('data', feed);
    proxyRes.on('end', () => {
      if (!res.writableEnded) res.end();
    });
    proxyRes.on('error', (err) => {
      log.error(`Upstream stream error mid-response: ${err.message}`);
      if (!res.writableEnded) res.end();
    });
  } else {
    let raw = '';
    proxyRes.setEncoding('utf8');
    proxyRes.on('data', (c) => (raw += c));
    proxyRes.on('error', (err) => {
      log.error(`Upstream response error: ${err.message}`);
      if (res.writableEnded) return;
      if (!res.headersSent) res.writeHead(502, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: { message: err.message, type: 'proxy_upstream_error' } }));
    });
    proxyRes.on('end', () => {
      if (res.writableEnded) return;
      if (proxyRes.statusCode >= 400) {
        res.writeHead(proxyRes.statusCode, { 'content-type': 'application/json' });
        res.end(raw);
        return;
      }
      let anthropicResp;
      try {
        anthropicResp = JSON.parse(raw);
      } catch (e) {
        res.writeHead(502, { 'content-type': 'application/json' });
        res.end(
          JSON.stringify({ error: { message: 'Could not parse upstream response', type: 'proxy_error' } })
        );
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify(anthropicToOpenaiResponse(anthropicResp)));
    });
  }
}

// ---------------------------------------------------------------------------
// Local config: ~/.hermes-proxy/config.json
// ---------------------------------------------------------------------------
// Keeps the gateway address (and optional update repo) out of the source so
// the script can live in a public repo. chmod 600 - it's private local state.
const CONFIG_DIR = path.join(os.homedir(), '.hermes-proxy');
const CONFIG_PATH = path.join(CONFIG_DIR, 'config.json');

function loadConfig() {
  try {
    return JSON.parse(fs.readFileSync(CONFIG_PATH, 'utf8'));
  } catch (e) {
    return null;
  }
}

function saveConfig(cfg) {
  fs.mkdirSync(CONFIG_DIR, { recursive: true, mode: 0o700 });
  fs.writeFileSync(CONFIG_PATH, JSON.stringify(cfg, null, 2) + '\n', { mode: 0o600 });
}

// Small prompt helper that works with both an interactive TTY and piped
// stdin (chained rl.question calls can drop lines that arrive before the
// question is asked). Lines are queued; a closed stdin resolves ''.
function makePrompt() {
  const rl = readline.createInterface({ input: process.stdin, output: process.stdout });
  const queued = [];
  const waiting = [];
  let closed = false;
  rl.on('line', (line) => {
    const w = waiting.shift();
    if (w) w(line);
    else queued.push(line);
  });
  rl.on('close', () => {
    closed = true;
    while (waiting.length > 0) waiting.shift()('');
  });
  return {
    ask(q) {
      process.stdout.write(q);
      return new Promise((resolve) => {
        if (queued.length > 0) return resolve(queued.shift());
        if (closed) return resolve('');
        waiting.push(resolve);
      });
    },
    isClosed: () => closed,
    close: () => rl.close(),
  };
}

// Accepts "host", "host:port", or "https://host[:port]".
function parseGateway(input) {
  const m = input.match(/^(?:https?:\/\/)?([^\/:]+)(?::(\d+))?\/?$/);
  if (!m) return null;
  return { host: m[1], port: m[2] ? parseInt(m[2], 10) : 443 };
}

async function resolveConfig() {
  let cfg = loadConfig() || {};

  // First run (or config deleted): ask and save.
  if (!cfg.gateway_host && !process.env.TARGET_HOST) {
    const prompt = makePrompt();
    console.log('First-run setup - answers are saved to ' + CONFIG_PATH);
    let gw = null;
    while (!gw) {
      const answer = (await prompt.ask('Gateway host (e.g. https://gateway.example.com): ')).trim();
      if (answer === '' && prompt.isClosed()) {
        throw new Error(
          `no gateway configured and stdin is closed - run interactively once, set TARGET_HOST, or create ${CONFIG_PATH}`
        );
      }
      gw = parseGateway(answer);
      if (!gw) console.log('Could not parse that - enter a hostname or https:// URL.');
    }
    cfg.gateway_host = gw.host;
    cfg.gateway_port = gw.port;
    if (!DEFAULT_UPDATE_REPO) {
      const repo = (await prompt.ask('GitHub repo for update checks (owner/repo, blank to skip): ')).trim();
      if (repo) cfg.update_repo = repo;
    }
    prompt.close();
    saveConfig(cfg);
    console.log('Saved. Delete ' + CONFIG_PATH + ' to run setup again.');
  }

  TARGET_HOST = process.env.TARGET_HOST || cfg.gateway_host;
  TARGET_PORT = parseInt(process.env.TARGET_PORT, 10) || cfg.gateway_port || 443;
  return cfg;
}

// ---------------------------------------------------------------------------
// Update check (best-effort)
// ---------------------------------------------------------------------------
// Fetches version.json from the repo's default branch and compares it with
// VERSION. Never blocks or crashes startup - any failure is logged and the
// current version keeps running. Installing is below: selfUpdate (exe) and
// stageScriptUpdate (.js).
function semverNewer(remote, local) {
  const r = String(remote).split('.').map(Number);
  const l = String(local).split('.').map(Number);
  for (let i = 0; i < 3; i++) {
    if ((r[i] || 0) > (l[i] || 0)) return true;
    if ((r[i] || 0) < (l[i] || 0)) return false;
  }
  return false;
}

// GET that follows redirects (GitHub release downloads 302 to a CDN host).
function httpGetFollow(url, redirectsLeft = 5) {
  return new Promise((resolve, reject) => {
    const u = new URL(url);
    // http:// is only for tests and self-hosted mirrors (UPDATE_*_URL).
    const lib = u.protocol === 'http:' ? http : https;
    const req = lib.get(
      {
        hostname: u.hostname,
        port: u.port || (u.protocol === 'http:' ? 80 : 443),
        path: u.pathname + u.search,
        headers: { 'user-agent': `hermes-bearer-proxy/${VERSION}` },
        timeout: 30000,
      },
      (res) => {
        if (res.statusCode >= 300 && res.statusCode < 400 && res.headers.location && redirectsLeft > 0) {
          res.resume();
          resolve(httpGetFollow(new URL(res.headers.location, url).href, redirectsLeft - 1));
          return;
        }
        resolve(res);
      }
    );
    req.on('timeout', () => req.destroy(new Error('request timed out')));
    req.on('error', reject);
  });
}

// Both URLs are overridable via env - useful for testing and for hosting
// releases somewhere other than github.com.
function versionUrl(repo) {
  return process.env.UPDATE_VERSION_URL || `https://raw.githubusercontent.com/${repo}/main/version.json`;
}
function assetBaseUrl(repo) {
  return process.env.UPDATE_ASSET_BASE || `https://github.com/${repo}/releases/download`;
}

async function fetchRemoteVersion(repo) {
  const res = await httpGetFollow(versionUrl(repo));
  if (res.statusCode !== 200) {
    res.resume();
    throw new Error(`version check got HTTP ${res.statusCode}`);
  }
  let raw = '';
  res.setEncoding('utf8');
  await new Promise((resolve, reject) => {
    res.on('data', (c) => (raw += c));
    res.on('end', resolve);
    res.on('error', reject);
  });
  return JSON.parse(raw).version;
}

// Notice for setups with auto-update turned off ("auto_update": false or
// AUTO_UPDATE=0). Never blocks startup: an outdated proxy still runs, because
// a working older version beats no proxy at all.
async function notifyIfOutdated(repo) {
  if (!repo) {
    log.update('no update repo configured - skipping update check');
    return;
  }
  log.update('checking for updates...');
  let remote;
  try {
    remote = await fetchRemoteVersion(repo);
  } catch (err) {
    log.update(`update check failed (${err.message}) - carrying on`);
    return;
  }
  if (semverNewer(remote, VERSION)) {
    log.warn(`[update] v${remote} is available (you have v${VERSION}) - auto-update is off, so starting v${VERSION}`);
    return;
  }
  log.update(green(`you're up to date (v${VERSION})`));
}

// ---------------------------------------------------------------------------
// Script self-update (running the .js with node)
// ---------------------------------------------------------------------------
// The .js can't assume it may overwrite itself (read-only Docker mounts, git
// checkouts), so a newer version is downloaded into ~/.hermes-proxy/scripts/
// and run from there as a child of this process (see runWrapperLoop). The
// file next to you stays as it is; a restart without network still starts
// the newest cached version.
const SCRIPT_CACHE_DIR = path.join(os.homedir(), '.hermes-proxy', 'scripts');
const SCRIPT_CACHE_RE = /^hermes-bearer-proxy-v(\d+\.\d+\.\d+)\.js$/;
const KEEP_CACHED_SCRIPTS = 2;

// Downloads come from the release tag, not main, so the file always matches
// the version it claims to be.
function scriptUrl(repo, version) {
  return (
    process.env.UPDATE_SCRIPT_URL ||
    `https://raw.githubusercontent.com/${repo}/v${version}/hermes-bearer-proxy.js`
  ).replace('{version}', version);
}

// A cached file is only trusted if it declares the version in its name.
function scriptDeclaresVersion(file, version) {
  try {
    return fs.readFileSync(file, 'utf8').includes(`const VERSION = '${version}';`);
  } catch (e) {
    return false;
  }
}

function cachedScripts() {
  let names;
  try {
    names = fs.readdirSync(SCRIPT_CACHE_DIR);
  } catch (e) {
    return [];
  }
  return names
    .map((name) => {
      const m = SCRIPT_CACHE_RE.exec(name);
      return m && { version: m[1], path: path.join(SCRIPT_CACHE_DIR, name) };
    })
    .filter(Boolean)
    .sort((a, b) => (semverNewer(a.version, b.version) ? -1 : semverNewer(b.version, a.version) ? 1 : 0));
}

// Newest cached script that is newer than this one, or null.
function newestCachedScript() {
  for (const s of cachedScripts()) {
    if (!semverNewer(s.version, VERSION)) return null;
    if (scriptDeclaresVersion(s.path, s.version)) return s;
  }
  return null;
}

function pruneCachedScripts() {
  for (const s of cachedScripts().slice(KEEP_CACHED_SCRIPTS)) {
    try {
      fs.unlinkSync(s.path);
    } catch (e) {
      /* in use or gone - try again next time */
    }
  }
}

// Downloads and checks the newer script if there is one. Returns the staged
// version, or null if already up to date. Throws if the download or check
// fails; the caller keeps running the current version.
async function stageScriptUpdate(repo) {
  log.update('checking for updates...');
  const remote = await fetchRemoteVersion(repo);
  if (!semverNewer(remote, VERSION)) {
    log.update(green(`you're up to date (v${VERSION})`));
    return null;
  }
  const dest = path.join(SCRIPT_CACHE_DIR, `hermes-bearer-proxy-v${remote}.js`);
  if (scriptDeclaresVersion(dest, remote)) {
    log.update(`v${remote} is already downloaded`);
    return remote;
  }
  fs.mkdirSync(SCRIPT_CACHE_DIR, { recursive: true, mode: 0o700 });
  const url = scriptUrl(repo, remote);
  log.update(`updating v${VERSION} -> v${remote}`);
  log.update(`downloading ${url}`);
  // Ends in .js so node --check accepts it; the leading dot keeps it out of
  // the cache listing until it has passed the checks.
  const tmp = path.join(SCRIPT_CACHE_DIR, `.download-v${remote}.js`);
  await downloadToFile(url, tmp);
  try {
    if (!scriptDeclaresVersion(tmp, remote)) {
      throw new Error(`downloaded file is not v${remote}`);
    }
    // Syntax check before trusting it. node --check only; bun has no
    // equivalent, and the version check above already rules out error pages.
    if (path.basename(process.execPath).toLowerCase().startsWith('node')) {
      const r = require('child_process').spawnSync(process.execPath, ['--check', tmp], { encoding: 'utf8' });
      if (r.status !== 0) throw new Error(`downloaded v${remote} failed a syntax check`);
    }
    fs.renameSync(tmp, dest);
  } catch (err) {
    try {
      fs.unlinkSync(tmp);
    } catch (e) {
      /* already gone */
    }
    throw err;
  }
  pruneCachedScripts();
  log.update(green(`downloaded v${remote}`));
  return remote;
}

// ---------------------------------------------------------------------------
// Background update checks + switching over
// ---------------------------------------------------------------------------
// A long-running proxy re-checks every UPDATE_CHECK_HOURS (default 6, 0 turns
// it off). Once a newer version is downloaded it waits until no request is in
// flight, stops listening, and hands over:
//   - child of a wrapper (HERMES_WRAPPED=1): exit with RESTART_FOR_UPDATE and
//     the wrapper starts the new version
//   - under run-proxy.sh (HERMES_SUPERVISED=1): exit 0, the supervisor restarts
//   - otherwise: become the wrapper and start the new version as a child
const RESTART_FOR_UPDATE = 75;
const UPDATE_CHECK_HOURS = (() => {
  const v = parseFloat(process.env.UPDATE_CHECK_HOURS);
  return Number.isFinite(v) && v >= 0 ? v : 6;
})();
const IDLE_WAIT_MAX_MS = 60 * 60 * 1000;
const DRAIN_MAX_MS = 10 * 60 * 1000;
let inFlight = 0;
let switchingVersions = false;

function startBackgroundUpdateChecks(repo) {
  if (!UPDATE_CHECK_HOURS) return;
  const timer = setInterval(async () => {
    if (switchingVersions) return;
    try {
      const ready = IS_COMPILED || process.env.HERMES_SELF_UPDATE_TARGET
        ? await selfUpdate(repo)
        : !!(await stageScriptUpdate(repo));
      if (!ready) return;
      switchingVersions = true;
      clearInterval(timer);
      await switchToNewVersion();
    } catch (err) {
      if (err.updateDeferred) {
        log.warn(`[update] ${err.message}`);
        return;
      }
      log.warn(`[update] background update failed (${err.message}) - keeping v${VERSION}, will retry later`);
    }
  }, UPDATE_CHECK_HOURS * 3600 * 1000);
  timer.unref();
}

async function switchToNewVersion() {
  if (inFlight > 0) {
    log.update(`new version ready - switching once ${inFlight} in-flight request(s) finish`);
    const deadline = Date.now() + IDLE_WAIT_MAX_MS;
    while (inFlight > 0 && Date.now() < deadline) await sleep(1000);
  }
  log.update('switching to the new version');
  const closed = new Promise((resolve) => server.close(resolve));
  if (server.closeIdleConnections) server.closeIdleConnections();
  if (!process.env.HERMES_WRAPPED && !process.env.HERMES_SUPERVISED) {
    // The port is free as soon as server.close() runs; anything still in
    // flight finishes in this process while the new version starts.
    return runWrapperLoop();
  }
  await Promise.race([closed, sleep(DRAIN_MAX_MS)]);
  process.exit(process.env.HERMES_WRAPPED ? RESTART_FOR_UPDATE : 0);
}

// Runs the newest version as a child in this console and passes its exit
// code through. When the child exits with RESTART_FOR_UPDATE it has
// downloaded a newer version, so start that one. The window stays open,
// logs keep streaming, and Ctrl+C / docker stop reach the child.
function runWrapperLoop() {
  const compiled = IS_COMPILED || process.env.HERMES_SELF_UPDATE_TARGET;
  const target = process.env.HERMES_SELF_UPDATE_TARGET || process.execPath;
  let child = null;
  let stopping = false;
  const startNext = () => {
    let cmd = target;
    let args = process.argv.slice(2);
    if (!compiled) {
      const next = newestCachedScript();
      if (!next) {
        log.error('no newer downloaded version to start - exiting');
        return exitWithPause(1);
      }
      cmd = process.execPath;
      args = [...process.execArgv, next.path, ...args];
      log.update(`starting v${next.version}`);
    }
    child = require('child_process').spawn(cmd, args, {
      stdio: 'inherit',
      env: { ...process.env, HERMES_WRAPPED: '1' },
    });
    child.on('exit', (code, signal) => {
      if (code === RESTART_FOR_UPDATE && !stopping) return startNext();
      // Killed by a signal we passed on (docker stop, Ctrl+C) is a clean stop.
      process.exit(code ?? (stopping ? 0 : 1));
    });
    child.on('error', (err) => {
      log.error(`failed to start the new version: ${err.message}`);
      exitWithPause(1);
    });
  };
  // Ctrl+C in a console reaches every process in the group, so the child
  // gets it directly. Without a terminal (Docker, services) pass it on.
  process.on('SIGINT', () => {
    stopping = true;
    if (!process.stdin.isTTY && child) child.kill('SIGINT');
  });
  process.on('SIGTERM', () => {
    stopping = true;
    if (child) child.kill('SIGTERM');
  });
  startNext();
}

// ---------------------------------------------------------------------------
// Self-update (--self-update, compiled executable only)
// ---------------------------------------------------------------------------
// Downloads the release asset for this platform from GitHub Releases and
// swaps it over the running executable:
//   - POSIX: rename new binary over the current path (the running process
//     keeps its old inode; the path serves the new file from now on).
//   - Windows: a running .exe can't be overwritten, but it CAN be renamed -
//     so current -> .old, new -> current. The leftover .old is deleted on
//     the next startup.
// Expects release assets named hermes-bearer-proxy-<platform>-<arch>[.exe]
// under a tag named v<version> (build-release.sh produces exactly this).
function releaseAssetName() {
  const plat = { win32: 'windows', darwin: 'darwin', linux: 'linux' }[process.platform] || process.platform;
  const ext = process.platform === 'win32' ? '.exe' : '';
  return `hermes-bearer-proxy-${plat}-${process.arch}${ext}`;
}

// Downloads to `dest`. The transfer streams into dest.part and is renamed to
// `dest` only once complete, so the existence of `dest` guarantees a whole
// file - an interrupted download leaves only a .part, which is cleaned up
// here on failure and again at the next startup.
async function downloadToFile(url, dest) {
  const res = await httpGetFollow(url);
  if (res.statusCode !== 200) {
    res.resume();
    throw new Error(`download got HTTP ${res.statusCode} for ${url}`);
  }
  const part = dest + '.part';
  try {
    await new Promise((resolve, reject) => {
      const out = fs.createWriteStream(part);
      res.pipe(out);
      out.on('finish', resolve);
      out.on('error', reject);
      res.on('error', reject);
    });
    fs.renameSync(part, dest);
  } catch (err) {
    try {
      fs.unlinkSync(part);
    } catch (e) {
      /* nothing to clean */
    }
    throw err;
  }
}

// Some machines (Windows antivirus scans, OneDrive/Dropbox sync locks) hold
// the executable open and make renames fail with EBUSY/EPERM/EACCES for a
// few seconds. Retry with backoff before giving up.
const LOCK_ERROR_CODES = new Set(['EBUSY', 'EPERM', 'EACCES']);

async function renameWithRetry(from, to, attempts = 5) {
  for (let i = 0; ; i++) {
    try {
      fs.renameSync(from, to);
      return;
    } catch (err) {
      if (!LOCK_ERROR_CODES.has(err.code) || i >= attempts - 1) throw err;
      const delay = 300 * 2 ** i;
      log.warn(`[update] ${err.code} renaming ${path.basename(from)} -> ${path.basename(to)} (file locked) - retrying in ${delay}ms`);
      await sleep(delay);
    }
  }
}

// The swap step of selfUpdate, also re-run at startup if a fully-downloaded
// .new was left behind by a previous run whose swap failed (locked file).
async function swapInNewBinary(target) {
  if (process.platform === 'win32') {
    try {
      fs.unlinkSync(target + '.old');
    } catch (e) {
      /* no leftover */
    }
    await renameWithRetry(target, target + '.old');
  }
  await renameWithRetry(target + '.new', target);
}

// Returns true if a new version was installed, false otherwise. The download
// goes to <target>.new first and is only swapped into place once complete, so
// an update interrupted mid-download leaves the current version untouched -
// the next start just cleans up the leftover .new and runs normally.
async function selfUpdate(repo) {
  if (!repo) {
    throw new Error(
      'no update repo configured - set update_repo in ' + CONFIG_PATH + ' or pass UPDATE_REPO=owner/repo'
    );
  }
  log.update('checking for updates...');
  const remote = await fetchRemoteVersion(repo);
  if (!semverNewer(remote, VERSION)) {
    log.update(green(`you're up to date (v${VERSION})`));
    return false;
  }
  // HERMES_SELF_UPDATE_TARGET is a test/advanced hook to update a different
  // file than the running executable.
  const target = process.env.HERMES_SELF_UPDATE_TARGET || process.execPath;
  if (!process.env.HERMES_SELF_UPDATE_TARGET && !IS_COMPILED) {
    log.update(
      `v${remote} is available, but you're running the .js via ${path.basename(process.execPath)} - ` +
        'update with git pull instead; --self-update only replaces the compiled executable.'
    );
    return false;
  }
  const url = `${assetBaseUrl(repo)}/v${remote}/${releaseAssetName()}`;
  log.update(`updating v${VERSION} -> v${remote}`);
  log.update(`downloading ${url}`);
  const tmp = target + '.new';
  await downloadToFile(url, tmp);
  try {
    if (process.platform !== 'win32') fs.chmodSync(tmp, 0o755);
    await swapInNewBinary(target);
  } catch (err) {
    if (LOCK_ERROR_CODES.has(err.code)) {
      // The download is complete and sitting at <target>.new - keep it. The
      // next startup finishes the swap before doing anything else, so the
      // update is not lost, just deferred.
      const e = new Error(
        `executable is locked (${err.code}) - could not swap in v${remote}. ` +
          'The download is saved and will be installed on the next start. ' +
          'If this keeps happening, check antivirus or cloud-sync (OneDrive/Dropbox) locks on the executable.'
      );
      e.code = err.code;
      e.updateDeferred = true;
      throw e;
    }
    // Any other failure: the .new is not going to be installed - remove it
    // so it can't linger or get picked up by a later start.
    try {
      fs.unlinkSync(tmp);
    } catch (e) {
      /* already gone */
    }
    throw err;
  }
  log.update(green(`updated to v${remote}`));
  return true;
}

// ---------------------------------------------------------------------------
// Friendly exits (double-clicked exe ergonomics)
// ---------------------------------------------------------------------------
// (Relaunching as a new version is runWrapperLoop, next to the update code.)

// Ask a proxy instance already holding our port to shut down (loopback
// only, so nothing off-machine can reach it). Resolves true only if the
// other side identifies itself as this proxy - a stranger's server on the
// port is left alone. Killing our own process this way needs no admin
// rights and no PID hunting.
function askExistingInstanceToShutDown() {
  return new Promise((resolve) => {
    const req = http.request(
      { hostname: LISTEN_HOST, port: LISTEN_PORT, path: '/__proxy/shutdown', method: 'POST', timeout: 3000 },
      (res) => {
        let raw = '';
        res.setEncoding('utf8');
        res.on('data', (c) => (raw += c));
        res.on('end', () => {
          try {
            resolve(res.statusCode === 200 && JSON.parse(raw).service === 'hermes-bearer-proxy');
          } catch (e) {
            resolve(false);
          }
        });
        res.on('error', () => resolve(false));
      }
    );
    req.on('timeout', () => req.destroy());
    req.on('error', () => resolve(false));
    req.end();
  });
}

// A double-clicked exe's console closes the instant the process exits, so a
// startup error would just be a window that blinks and vanishes. When
// running interactively as a compiled exe, hold the window open until Enter
// so the message can actually be read.
function exitWithPause(code) {
  if (IS_COMPILED && process.stdin.isTTY && !process.env.HERMES_SUPERVISED) {
    console.log('\nPress Enter to close this window...');
    process.stdin.resume();
    process.stdin.once('data', () => process.exit(code));
    return;
  }
  process.exit(code);
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------
const server = http.createServer((req, res) => {
  // Logs method + path only, never headers or bodies, so the key is never
  // written anywhere. One line when the request arrives, one when the
  // response finishes (status + duration) or the client bails early.
  const startedAt = Date.now();
  log.info(`${dim('-->')} ${req.method} ${req.url}`);
  res.on('finish', () => {
    log.info(`${dim('<--')} ${req.method} ${req.url} ${statusColor(res.statusCode)} ${dim(`${Date.now() - startedAt}ms`)}`);
  });
  inFlight++;
  res.on('close', () => {
    inFlight--;
    if (!res.writableFinished) {
      log.warn(`<-- ${req.method} ${req.url} client disconnected after ${Date.now() - startedAt}ms`);
    }
  });

  // Another instance starting up wants this port (see
  // askExistingInstanceToShutDown). Confirm who we are, then bow out.
  if (req.method === 'POST' && req.url === '/__proxy/shutdown') {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ service: 'hermes-bearer-proxy', version: VERSION, shutting_down: true }));
    log.warn('a new instance is taking over the port - shutting down');
    server.close();
    setTimeout(() => process.exit(0), 250);
    return;
  }

  if (req.method === 'GET' && (req.url === '/v1/models' || req.url === '/v1')) {
    return sendModelsStub(res);
  }

  if (req.method === 'POST' && req.url === '/v1/chat/completions') {
    handleChatCompletions(req, res).catch((err) => {
      log.error(`Translation error: ${err.message}`);
      if (res.writableEnded) return;
      if (!res.headersSent) res.writeHead(500, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ error: { message: err.message, type: 'proxy_internal_error' } }));
    });
    return;
  }

  // Anything else (notably native /v1/messages from Hermes) - forward as-is
  // with the same Bearer-rewrite, unchanged.
  forwardRaw(req, res).catch((err) => {
    log.error(`Forward error: ${err.message}`);
    if (res.writableEnded) return;
    if (!res.headersSent) res.writeHead(500, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: 'proxy_internal_error', message: err.message }));
  });
});

// Long streamed completions can sit quiet for a while between chunks; don't
// let Node's default socket timeouts kill them.
server.requestTimeout = 0;
server.headersTimeout = 60000;
server.keepAliveTimeout = 75000;

// Without this handler a taken port crashes the process instantly - on a
// double-clicked exe that's a console window that blinks and vanishes.
// The usual cause is another copy of this proxy already running: ask it to
// shut down, then keep retrying the port. If the occupant isn't ours (an
// older proxy version or another program), don't give up either - camp on
// the port and start automatically the moment the user kills the occupant,
// instead of making them close and reopen this window.
const PORT_RETRY_MS = 2000;
const PORT_RETRY_MAX = 150; // ~5 minutes
let portRetries = 0;
let takeoverAsked = false;
server.on('error', async (err) => {
  if (err.code !== 'EADDRINUSE') {
    log.error(`server error: ${err.message}`);
    return exitWithPause(1);
  }
  if (!takeoverAsked) {
    takeoverAsked = true;
    log.warn(`port ${LISTEN_PORT} is in use - checking whether it's another copy of this proxy...`);
    if (await askExistingInstanceToShutDown()) {
      log.warn('asked the running copy to shut down - taking over the port');
    } else {
      log.warn(`something else is holding port ${LISTEN_PORT} - probably an older version of this proxy, which can't be asked to shut down.`);
      log.warn('Waiting for the port... kill the other process and this proxy will start by itself.');
      log.warn(`To find it: netstat -ano | findstr :${LISTEN_PORT}  then: taskkill /PID <pid>  (no admin needed)`);
    }
  }
  if (++portRetries <= PORT_RETRY_MAX) {
    if (portRetries % 15 === 0) log.warn(`still waiting for port ${LISTEN_PORT} to become free...`);
    await sleep(PORT_RETRY_MS);
    server.listen(LISTEN_PORT, LISTEN_HOST);
    return;
  }
  log.error(`port ${LISTEN_PORT} was still busy after 5 minutes - giving up.`);
  log.error('Close whatever is using it, or set LISTEN_PORT to use a different port, then start again.');
  exitWithPause(1);
});

async function main() {
  if (process.argv.includes('--version')) {
    console.log(VERSION);
    return;
  }

  // Clean up leftovers from a previous self-update: the .old backup from a
  // completed Windows swap, and any .new.part from a download that was
  // interrupted mid-transfer. Either way this run starts on the version
  // that's already installed, as if nothing happened. (A bare .new is NOT
  // cleaned up - it's a complete download whose swap was deferred; see below.)
  const updateTarget = process.env.HERMES_SELF_UPDATE_TARGET || process.execPath;
  try {
    fs.unlinkSync(updateTarget + '.new.part');
    log.update(`removed leftover ${path.basename(updateTarget)}.new.part from a previous update`);
  } catch (e) {
    /* none */
  }

  // The .old backup is the previous executable - on Windows the old process
  // can still be exiting (or antivirus scanning it) when this one starts, so
  // a single delete attempt often fails. Keep retrying in the background;
  // don't hold up startup for it.
  if (fs.existsSync(updateTarget + '.old')) {
    (async () => {
      for (let i = 0; i < 10; i++) {
        try {
          fs.unlinkSync(updateTarget + '.old');
          log.update(`removed leftover ${path.basename(updateTarget)}.old from a previous update`);
          return;
        } catch (err) {
          if (err.code === 'ENOENT') return;
          await sleep(3000);
        }
      }
      log.warn(`[update] could not remove leftover ${path.basename(updateTarget)}.old (still locked) - will try again next start`);
    })();
  }

  // A fully-downloaded update whose swap failed last time (locked file) -
  // finish installing it before anything else, then relaunch as the new
  // version. If the file is still locked, run this version for now.
  if ((IS_COMPILED || process.env.HERMES_SELF_UPDATE_TARGET) && fs.existsSync(updateTarget + '.new')) {
    log.update('found a downloaded update from a previous run - installing it now...');
    try {
      await swapInNewBinary(updateTarget);
      log.update(green('update installed'));
      if (process.env.HERMES_SUPERVISED) {
        log.update('exiting so the supervisor restarts the new version');
        process.exit(0);
      }
      log.update('starting the new version in this window...');
      return runWrapperLoop();
    } catch (err) {
      if (LOCK_ERROR_CODES.has(err.code)) {
        // Keep the .new for the next start and run this version meanwhile.
        log.warn(
          `[update] could not install the pending update (${err.message}) - starting v${VERSION} for now. ` +
            'Check antivirus or cloud-sync (OneDrive/Dropbox) locks on the executable.'
        );
      } else {
        // Not a lock problem - the saved download is no good here (bad
        // permissions, wrong filesystem, corrupt file). Discard it and fall
        // through to the normal update flow, which re-downloads if needed.
        try {
          fs.unlinkSync(updateTarget + '.new');
        } catch (e) {
          /* already gone */
        }
        log.warn(`[update] discarded the pending update (${err.message}) - will re-download if still needed`);
      }
    }
  }

  if (process.argv.includes('--self-update')) {
    // Deliberately does not run first-run setup - just needs the repo.
    const cfgNow = loadConfig() || {};
    await selfUpdate(process.env.UPDATE_REPO || cfgNow.update_repo || DEFAULT_UPDATE_REPO);
    return;
  }

  const cfg = await resolveConfig();
  const updateRepo = process.env.UPDATE_REPO || cfg.update_repo || DEFAULT_UPDATE_REPO;

  // Auto-update at startup, for the compiled exe and the .js alike. Opt out
  // with "auto_update": false in the config or AUTO_UPDATE=0. Best-effort and
  // never blocking: if checking, downloading or installing fails, this
  // version starts anyway. When a newer version IS installed:
  //   - exe under run-proxy.sh (HERMES_SUPERVISED=1): exit and let the
  //     supervisor restart, which picks up the new binary
  //   - otherwise: run the new version as a child in this window
  // A wrapped child (HERMES_WRAPPED=1) skips this: its wrapper just did it.
  const compiled = IS_COMPILED || process.env.HERMES_SELF_UPDATE_TARGET;
  const autoUpdate = !!updateRepo && cfg.auto_update !== false && process.env.AUTO_UPDATE !== '0';
  if (!autoUpdate) {
    await notifyIfOutdated(updateRepo);
  } else if (!process.env.HERMES_WRAPPED) {
    try {
      if (compiled) {
        if (await selfUpdate(updateRepo)) {
          if (process.env.HERMES_SUPERVISED) {
            log.update('exiting so the supervisor restarts the new version');
            process.exit(0);
          }
          log.update('starting the new version in this window...');
          return runWrapperLoop();
        }
      } else {
        await stageScriptUpdate(updateRepo);
      }
    } catch (err) {
      // Download succeeded but the exe was locked: the saved .new is
      // installed on the next start. Anything else (offline, GitHub down,
      // missing asset): try again later. Either way, run this version now.
      log.warn(`[update] ${err.message}`);
      log.warn(`[update] auto-update did not finish - starting v${VERSION}, will retry in the background`);
    }
    // .js: a newer script from this check or an earlier one (works offline).
    if (!compiled && newestCachedScript()) return runWrapperLoop();
  }

  server.listen(LISTEN_PORT, LISTEN_HOST, () => {
    console.log(cyan(String.raw`
  _  _ ___ ___ __  __ ___ ___   ___ ___  _____  ____   __
 | || | __| _ \  \/  | __/ __| | _ \ _ \/ _ \ \/ /\ \ / /
 | __ | _||   / |\/| | _|\__ \ |  _/   / (_) >  <  \ V /
 |_||_|___|_|_\_|  |_|___|___/ |_| |_|_\\___/_/\_\  |_|
`));
    console.log(`   ${green('*')} hermes-bearer-proxy ${green(`v${VERSION}`)}`);
    console.log(`   ${green('*')} listening on   ${cyan(`http://${LISTEN_HOST}:${LISTEN_PORT}`)}`);
    console.log(`   ${green('*')} forwarding to  ${cyan(`https://${TARGET_HOST}${TARGET_PORT !== 443 ? `:${TARGET_PORT}` : ''}`)}`);
    console.log(`   ${green('*')} pinned model   ${cyan(FORCED_MODEL)}`);
    if (CLAUDE_CLEANUP) console.log(
      `   ${green('*')} generation     ${cyan(`max_tokens by effort (8K-${MAX_TOKENS}), effort ${EFFORT ? `${EFFORT} (forced)` : 'from client'}`)}`
    );
    console.log(
      `   ${green('*')} upstream: header timeout ${UPSTREAM_TIMEOUT_MS}ms, ${UPSTREAM_RETRIES} retries on 502/503/504 + connection errors`
    );
    console.log('   Translates OpenAI /v1/chat/completions <-> Anthropic /v1/messages, and rewrites auth headers.');
    console.log(`\n   ${green('Script is ready to use!')} Leave this running while you use Hermes or Odysseus. Ctrl+C to stop.\n`);
  });

  if (autoUpdate) startBackgroundUpdateChecks(updateRepo);
}

main().catch((err) => {
  log.error(`Fatal startup error: ${err.message}`);
  exitWithPause(1);
});
