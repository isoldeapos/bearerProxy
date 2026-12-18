# hermes-bearer-proxy

A small local proxy that sits between AI-agent clients (Hermes, Odysseus, etc.) and an Anthropic-compatible upstream gateway. Point your client's base URL at `http://127.0.0.1:8787` and leave the proxy running.

## What it does

1. **Auth rewrite** — the gateway requires `Authorization: Bearer <key>`, but some clients only know how to send `x-api-key`. The proxy accepts either and always forwards Bearer upstream. No secret is hardcoded; it relays whatever key the client sent.
2. **`/v1/models` + `/v1` stub** — some clients probe these paths to confirm an endpoint is alive, but the real gateway only implements `POST /v1/messages`. The proxy answers them locally.
3. **OpenAI ↔ Anthropic translation** — requests in OpenAI's `/v1/chat/completions` shape are translated to Anthropic's `/v1/messages` shape on the way in, and responses (including streams) are translated back on the way out.
4. **Model pinning** — every request is forced to `qwen3.7-plus` (override with `FORCED_MODEL`), regardless of what the client selects, and it's the only model advertised on `/v1/models`. When `FORCED_MODEL` is a Claude model (e.g. `claude-opus-5-5`), requests are also rewritten so Opus 5.5 accepts them:
   - `max_tokens` — the client's value, raised to a floor that depends on the effort level (thinking tokens count against it) and capped at `MAX_TOKENS` (128K, Opus 5.5's maximum). Floors: `low` 8K, `medium` 16K, `high` 32K, `xhigh` 64K, `max` 128K.
   - Effort — the client's own level is passed through (see `EFFORT` below); unrecognized values are dropped.
   - Thinking — `disabled` or `enabled` with a budget becomes `adaptive` (Opus 5.5 always thinks).
   - `temperature`, `top_p`, `top_k` — removed, since Opus 5.5 rejects them.
   - `tool_choice` `any` / `tool` — relaxed to `auto`.

   Each request logs one line showing what the client sent and what was forwarded.

## Usage

Run from source:

```bash
node hermes-bearer-proxy.js    # single run
./run-proxy.sh                 # supervised - auto-restarts on crash
```

Or download the compiled executable for your platform from [Releases](https://github.com/isoldeapos/bearerProxy/releases) and run it directly — no Node/Bun required.

On first run you'll be asked for your gateway host, which is saved to `~/.hermes-proxy/config.json` (chmod 600). The gateway address never lives in the source, so this repo can be public. Delete the config file to run setup again.

Then set your client's base URL to `http://127.0.0.1:8787` and keep the proxy running while you use it.

## Configuration

Env vars override the saved config:

| Variable | Default | Purpose |
|---|---|---|
| `TARGET_HOST` / `TARGET_PORT` | from config | Upstream gateway address |
| `FORCED_MODEL` | `qwen3.7-plus` | Model every request is pinned to and the only one on `/v1/models` |
| `MAX_TOKENS` | `128000` | Claude models only. Upper cap on `max_tokens` (Opus 5.5's maximum; the gateway rejects anything higher). Only a cap; you pay for tokens actually generated |
| `EFFORT` | unset | Claude models only. By default the client's effort is used (Hermes `reasoning_effort`, mapped: `minimal`→`low`, `ultra`→`max`), falling back to Opus 5.5's `medium`. Set to `low`, `medium`, `high`, `xhigh` or `max` to force one level for every request |
| `NONSTREAM_TIMEOUT_MS` | `600000` | Header timeout for non-streaming requests, which only get headers once the full answer is generated |
| `UPSTREAM_TIMEOUT_MS` | `60000` | How long to wait for upstream response *headers* (streams aren't killed mid-response) |
| `UPSTREAM_RETRIES` | `2` | Re-attempts on 502/503/504, connection errors, and header timeouts |
| `RETRY_BASE_DELAY_MS` | `500` | Retry backoff base (doubles each attempt) |

Retries only happen before any response byte reaches the client, so they never corrupt a partial response.

## Updates

The proxy updates itself. It checks `version.json` on this repo's `main` branch at startup and then every 6 hours (`UPDATE_CHECK_HOURS`, `0` turns the background check off).

- **Compiled executables** download the new release, swap it in and relaunch. You can also update manually with `--self-update`.
- **Running the `.js`** (node, Docker): the new script is downloaded from the release tag into `~/.hermes-proxy/scripts/`, checked, and run from there. The original file is never modified, so read-only mounts and git checkouts work. After a restart without network, the newest downloaded version still starts.
- A running proxy switches to a new version once no request is in flight.
- An update that fails never stops the proxy: it logs a warning and keeps running the version it has.
- Opt out with `"auto_update": false` in `~/.hermes-proxy/config.json` or `AUTO_UPDATE=0`. The proxy then only logs that a newer version exists.

## License

Personal, non-commercial use only — see [LICENSE](LICENSE).
