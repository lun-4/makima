+++
title = "Providers"
weight = 5
[extra]
group = "Reference"
+++

# Providers

Makima talks to LLM providers over their HTTP APIs. Every provider is registered by a Lua plugin; the built-in ones come from the bundled `providers` plugin. Models are split into three tiers: **weak** (cheap and fast), **medium** (balanced), and **strong** (highest capability, highest cost). There is also a **compaction** tier. It still caps subagent tiers and shows in the picker, but it no longer picks the compaction model: compaction strategies use the agent's own model.

## Model picker

`/model` without arguments and Ctrl+M open the model picker. The plan form's `Implementation model` row opens the same picker.

The list holds the models of the providers you are logged in to. Opening the picker checks the logins again, and `makima auth status` shows the providers that are left out. When a check fails, a notice says why if you would miss the provider: its models were listed until now, your current model runs on it, or you gave one of its models a tier. A full `provider/id` still works as an argument, and the model an agent already runs on stays in its list. So does a model you gave a tier, so that you can take the tier away.

Type to filter the list and use Up and Down to move. Tab moves to the options the highlighted model supports, such as thinking and fast mode. Each option starts at `Use current`, which keeps the agent's value. Type a value, or cycle through the choices with Up and Down for thinking or Space, Left and Right for fast. Enter applies the model and its options together, and Esc cancels everything.

Options the highlighted model does not support are hidden. If you set one and then move to a model without it, it is left out, and it comes back when you move to a model that has it.

Press `!`, `@`, `#`, or `$` on any row of the model list to assign it to strong, medium, weak, or compaction. Press the same key again to remove the assignment. Your overrides are saved in `makima.db` in the state directory (see [Storage](/docs/storage/)) and apply across sessions. A subagent that asks for a tier below its parent's gets the model you assigned to it, from any provider. Without one, it gets a model of its parent's provider, then one of the other providers you are logged in to. An assigned model is skipped, with a notice, only when you are not logged in to its provider or your model policy excludes it. When the login check is slow or fails, it is still used.

## Auth Reloading

Makima re-reads auth from storage and environment variables each time a new agent spawns (`/new`, retry, session load). If you run `makima auth login` in another terminal or change an env var, the next session picks it up without a restart.

An API key variable can hold several keys separated by commas (`sk-1,sk-2,sk-3`). They rotate on rate-limit and auth errors.

## providers.toml

`providers.toml` lives in the config directory (`~/.config/makima/providers.toml` on Linux and macOS, `%APPDATA%\makima\providers.toml` on Windows). Each section is named after a provider id and holds that provider's settings. `makima auth login` and `/login` write the answers they ask for there once the login works, and `makima auth logout` removes the section.

Most hosted providers read these fields:

| Field | Notes |
|-------|-------|
| `base_url` | Origin of a proxy or compatible endpoint; Makima appends the API paths |
| `api_key_env` | Env var that holds the key, instead of the one listed below |
| `api_key` | Inline key (prefer the env var or `makima auth login`) |
| `headers` | Extra headers sent with every request; values expand `${VAR}` from the environment, and a same-name header replaces the built-in auth header |

A provider that lists a `<ID>_BASE_URL` variable below honors it over `base_url`, so a proxy can be set for one run:

```sh
<ID>_BASE_URL=https://my-proxy.internal makima
```

Local servers list a host variable instead, and the `base_url` saved by `makima auth login` wins over it. Provider-specific fields are described in each provider's section.

## Built-in Providers

### Anthropic

- **Id**: `anthropic`
- **Env vars**: `ANTHROPIC_API_KEY`, `ANTHROPIC_BASE_URL`
- **API**: `https://api.anthropic.com`
- **Login**: `makima auth login anthropic` (API key)

| Tier | Model | Pricing (in/out per 1M tokens) | Limits |
|------|-------|-------------------------------|--------|
| weak | **claude-haiku-5-5** (default) | $0.10 / $0.50 | 1000K ctx / 128K out |
| weak | claude-haiku-4-5 | $1.00 / $5.00 | 200K ctx / 64K out |
| medium | **claude-sonnet-5-6** (default) | $2.00 / $10.00 | 1000K ctx / 128K out |
| medium | claude-sonnet-5 | $2.00 / $10.00 | 1000K ctx / 128K out |
| medium | claude-sonnet-4-6 | $3.00 / $15.00 | 1000K ctx / 128K out |
| medium | claude-sonnet-4-5 | $3.00 / $15.00 | 200K ctx / 64K out |
| medium | claude-sonnet-4 | $3.00 / $15.00 | 200K ctx / 64K out |
| medium | claude-sonnet-5-5 | $2.00 / $10.00 | 1000K ctx / 128K out |
| strong | **claude-opus-5-6** (default) | $4.00 / $20.00 | 1000K ctx / 128K out |
| strong | claude-opus-5 | $5.00 / $25.00 | 1000K ctx / 128K out |
| strong | claude-opus-5-5 | $4.00 / $20.00 | 1000K ctx / 128K out |
| strong | claude-opus-4-8 | $5.00 / $25.00 | 1000K ctx / 128K out |
| strong | claude-opus-4-7 | $5.00 / $25.00 | 1000K ctx / 128K out |
| strong | claude-opus-4-6 | $5.00 / $25.00 | 1000K ctx / 128K out |
| strong | claude-opus-4-5 | $5.00 / $25.00 | 200K ctx / 64K out |
| strong | claude-fable-5 | $10.00 / $50.00 | 1000K ctx / 128K out |
| strong | claude-fable-5-1 | $10.00 / $50.00 | 1000K ctx / 128K out |
| strong | claude-fable-5-2 | $8.00 / $40.00 | 1000K ctx / 128K out |
| strong | claude-opus-4-0 | $15.00 / $75.00 | 200K ctx / 32K out |
| strong | claude-mythos-5 | $10.00 / $50.00 | 1000K ctx / 128K out |
| strong | claude-mythos-5-1 | $10.00 / $50.00 | 1000K ctx / 128K out |
| strong | claude-mythos-5-2 | $8.00 / $40.00 | 1000K ctx / 128K out |
| strong | claude-opus-4-1 | $15.00 / $75.00 | 200K ctx / 32K out |
| strong | claude-opus-4-20250514 | $15.00 / $75.00 | 200K ctx / 32K out |

Claude models from 4.6 on have a 1M token context window, and Makima uses all of it. You no longer need the `-1m` suffix: `claude-opus-4-8-1m` still works and means `claude-opus-4-8`. Models before 4.6 have a 200K window and refuse the suffix.

`claude-opus-5-6` and the Fable and Mythos models need an organization that lets Anthropic keep prompts and replies for 30 days, or one that may use the model with zero data retention. Without either, Anthropic answers with an error and you have to pick another model. `claude-sonnet-5-6` has no such rule.

Anthropic's API has no fast mode for `claude-opus-5-6`. To use `/fast`, pick `claude-opus-5-5`.

An `anthropic-beta` header that you set under `headers` is sent together with the beta names Makima needs.

#### Amazon Bedrock

If you already use Claude through AWS Bedrock, set `CLAUDE_CODE_USE_BEDROCK=1` and every Anthropic request goes through Bedrock instead, with the same models and features except fast mode. A Bedrock id such as `us.anthropic.claude-opus-4-8` works as a model too.

You need `AWS_REGION` and one of these for auth:

| Method | Env vars |
|--------|----------|
| IAM credentials | `AWS_ACCESS_KEY_ID` + `AWS_SECRET_ACCESS_KEY` (and optionally `AWS_SESSION_TOKEN`) |
| Credentials file | `AWS_PROFILE` (defaults to `default`), reads `~/.aws/credentials` |
| Bearer token | `AWS_BEARER_TOKEN_BEDROCK` |
| Container credentials | `AWS_CONTAINER_CREDENTIALS_FULL_URI` |
| Gateway proxy | `CLAUDE_CODE_SKIP_BEDROCK_AUTH=1` + `ANTHROPIC_BEDROCK_BASE_URL` (skips signing, for a proxy that handles auth) |

`ANTHROPIC_MODEL` overrides the model and `ANTHROPIC_BEDROCK_BASE_URL` the endpoint. Makima still shows the model you picked, with the limits and the price of the one it calls. These names match Claude Code, so a Bedrock setup from there works here as is.

### OpenAI

- **Id**: `openai`
- **Env vars**: `OPENAI_API_KEY`, `OPENAI_BASE_URL`
- **API**: `https://api.openai.com/v1`
- **Login**: `makima auth login openai` (API key, ChatGPT login)
- **Login alias**: `makima auth login openai-codex`, OpenAI Codex (ChatGPT login)

| Tier | Model | Pricing (in/out per 1M tokens) | Limits |
|------|-------|-------------------------------|--------|
| weak | **gpt-6-luna** (default) | $0.10 / $0.50 | 1050K ctx / 128K out |
| weak | gpt-5.6-luna | $1.00 / $6.00 | 372K ctx / 128K out |
| weak | gpt-5.4-nano | $0.20 / $1.25 | 400K ctx / 128K out |
| weak | gpt-5.4-mini | $0.75 / $4.50 | 400K ctx / 128K out |
| weak | gpt-4.1-nano | $0.10 / $0.40 | 1047K ctx / 32K out |
| medium | **gpt-6.1-terra** (default) | $1.00 / $5.00 | 1050K ctx / 128K out |
| medium | gpt-5.6-terra | $2.50 / $15.00 | 372K ctx / 128K out |
| medium | gpt-6.1-sol | $2.00 / $10.00 | 1050K ctx / 128K out |
| medium | gpt-6-sol | $2.00 / $10.00 | 1050K ctx / 128K out |
| medium | gpt-4.1-mini | $0.40 / $1.60 | 1047K ctx / 32K out |
| medium | gpt-4.1 | $2.00 / $8.00 | 1047K ctx / 32K out |
| medium | o4-mini | $1.10 / $4.40 | 200K ctx / 100K out |
| medium | gpt-5.1-codex-mini | $0.25 / $2.00 | 400K ctx / 128K out |
| strong | **gpt-6.2-sol** (default) | $2.00 / $10.00 | 1050K ctx / 128K out |
| strong | gpt-6.3-astra | $8.00 / $40.00 | 1050K ctx / 128K out |
| strong | gpt-6.2-astra | $8.00 / $40.00 | 1050K ctx / 128K out |
| strong | gpt-5.6-sol | $5.00 / $30.00 | 372K ctx / 128K out |
| strong | gpt-6-astra | $10.00 / $50.00 | 1050K ctx / 128K out |
| strong | gpt-5.5 | $5.00 / $30.00 | 1050K ctx / 128K out |
| strong | gpt-5.4 | $2.50 / $15.00 | 1050K ctx / 128K out |
| strong | o3 | $2.00 / $8.00 | 200K ctx / 100K out |
| strong | gpt-5.3-codex | $1.75 / $14.00 | 400K ctx / 128K out |
| strong | gpt-5.2-codex | $1.75 / $14.00 | 400K ctx / 128K out |
| strong | gpt-5.1-codex-max | $1.25 / $10.00 | 400K ctx / 128K out |
| strong | gpt-5.1-codex | $1.25 / $10.00 | 400K ctx / 128K out |

#### Auth

You can use OpenAI two ways.

**API key**: set `OPENAI_API_KEY`, or pick the API key method in `/login` and paste a key from [platform.openai.com/api-keys](https://platform.openai.com/api-keys).

**ChatGPT subscription**: use Codex through your ChatGPT login. Run `makima auth login openai-codex`, or pick the ChatGPT login method in `/login`. Makima walks you through the device flow at [auth.openai.com/codex](https://auth.openai.com/codex) and saves the tokens, which win over the API key. `OPENAI_BASE_URL` only redirects the API key path, never the ChatGPT backend.

With a ChatGPT login the model list comes from the Codex backend's own `/models`, so a model your plan gains shows up without a Makima update, with the context window and reasoning levels the backend declares. The table above is the offline fallback. The backend hides models newer than the Codex CLI version Makima reports, so a brand new release can lag until that version is bumped.

### Copilot

- **Id**: `copilot`
- **Env vars**: `GH_COPILOT_TOKEN`, `COPILOT_GITHUB_TOKEN`
- **API**: `https://api.githubcopilot.com`
- **Login**: `makima auth login copilot` (Import GitHub token)

| Tier | Model | Pricing (in/out per 1M tokens) | Limits |
|------|-------|-------------------------------|--------|
| weak | **gpt-5.6-luna** (default) | $0.20 / $1.20 | 200K ctx / 100K out |
| weak | gpt-5-mini | $0.25 / $2.00 | 200K ctx / 100K out |
| weak | gpt-5.4-mini | $0.75 / $4.50 | 200K ctx / 100K out |
| weak | gpt-5.4-nano | $0.20 / $1.25 | 200K ctx / 100K out |
| weak | claude-haiku-4.5 | $1.00 / $5.00 | 200K ctx / 64K out |
| weak | gemini-3.5-flash | $1.50 / $9.00 | 200K ctx / 65K out |
| weak | mai-code-1-flash-picker | $0.75 / $4.50 | 200K ctx / 100K out |
| medium | **gpt-5.6-terra** (default) | $2.00 / $12.00 | 200K ctx / 100K out |
| medium | gemini-3.6-flash | $0.75 / $3.75 | 200K ctx / 65K out |
| medium | gemini-3.7-flash | $0.75 / $3.75 | 200K ctx / 65K out |
| medium | claude-sonnet-4.5 | $3.00 / $15.00 | 200K ctx / 64K out |
| medium | claude-sonnet-5 | $2.00 / $10.00 | 200K ctx / 100K out |
| medium | kimi-k2.7-code | $0.95 / $4.00 | 200K ctx / 100K out |
| medium | gemini-3.1-pro-preview | $2.00 / $12.00 | 200K ctx / 65K out |
| medium | grok-4.5 | $2.00 / $6.00 | 200K ctx / 100K out |
| medium | grok-4.6 | $2.00 / $6.00 | 200K ctx / 100K out |
| medium | claude-sonnet-4.6 | $3.00 / $15.00 | 200K ctx / 64K out |
| strong | **claude-opus-5** (default) | $5.00 / $25.00 | 200K ctx / 64K out |
| strong | gpt-5.5 | $5.00 / $30.00 | 200K ctx / 100K out |
| strong | kimi-k3 | $3.00 / $15.00 | 200K ctx / 100K out |
| strong | gpt-5.4 | $2.50 / $15.00 | 200K ctx / 100K out |
| strong | gpt-5.6-sol | $5.00 / $30.00 | 200K ctx / 100K out |
| strong | gpt-5.3-codex | $1.75 / $14.00 | 200K ctx / 100K out |
| strong | claude-opus-4.8-fast | $10.00 / $50.00 | 200K ctx / 100K out |
| strong | claude-opus-4.8 | $5.00 / $25.00 | 200K ctx / 64K out |
| strong | claude-opus-4.7 | $5.00 / $25.00 | 200K ctx / 64K out |
| strong | claude-opus-4.6 | $5.00 / $25.00 | 200K ctx / 64K out |
| strong | claude-opus-4.5 | $5.00 / $25.00 | 200K ctx / 64K out |
| strong | claude-fable-5 | $10.00 / $50.00 | 200K ctx / 100K out |

`makima auth login copilot` imports a token from the gh CLI, the Copilot client or the system keyring. Each model streams through the API its endpoint names: Messages, Responses or Chat Completions.

### Z.AI

- **Id**: `zai`
- **Env vars**: `ZHIPU_API_KEY`, `ZAI_BASE_URL`
- **API**: `https://api.z.ai/api/paas/v4`
- **Login**: `makima auth login zai` (API key)
- **`plan`** in `providers.toml`: Plan: `standard`, `coding`

| Tier | Model | Pricing (in/out per 1M tokens) | Limits |
|------|-------|-------------------------------|--------|
| weak | **glm-4.7-flash** (default) | $0.00 / $0.00 | 200K ctx / 131K out |
| weak | glm-5.3-flash | $0.15 / $0.50 | 1000K ctx / 131K out |
| weak | glm-4.5-flash | $0.00 / $0.00 | 131K ctx / 98K out |
| weak | glm-4.5-air | $0.20 / $1.10 | 131K ctx / 98K out |
| medium | **glm-4.7** (default) | $0.60 / $2.20 | 200K ctx / 131K out |
| medium | glm-4.5 | $0.60 / $2.20 | 131K ctx / 98K out |
| medium | glm-4.6 | $0.60 / $2.20 | 200K ctx / 131K out |
| strong | **glm-5-code** (default) | $1.20 / $5.00 | 200K ctx / 131K out |
| strong | glm-5.3 | $1.40 / $4.40 | 1000K ctx / 131K out |
| strong | glm-5.2 | $1.00 / $3.20 | 1000K ctx / 131K out |
| strong | glm-5.1 | $1.00 / $3.20 | 200K ctx / 131K out |
| strong | glm-5 | $1.00 / $3.20 | 200K ctx / 131K out |

### Synthetic

- **Id**: `synthetic`
- **Env vars**: `SYNTHETIC_API_KEY`, `SYNTHETIC_BASE_URL`
- **API**: `https://api.synthetic.new/openai/v1`
- **Login**: `makima auth login synthetic` (API key)

| Tier | Model | Pricing (in/out per 1M tokens) | Limits |
|------|-------|-------------------------------|--------|
| weak | **hf:zai-org/GLM-4.7-Flash** (default) | $0.10 / $0.50 | 200K ctx / 131K out |
| medium | **hf:deepseek-ai/DeepSeek-V3.2** (default) | $0.56 / $1.68 | 200K ctx / 131K out |
| strong | **hf:moonshotai/Kimi-K2.5** (default) | $0.45 / $3.40 | 200K ctx / 131K out |

### DeepSeek

- **Id**: `deepseek`
- **Env vars**: `DEEPSEEK_API_KEY`, `DEEPSEEK_BASE_URL`
- **API**: `https://api.deepseek.com`
- **Login**: `makima auth login deepseek` (API key)
- **Peak pricing**: the prices below are off-peak; each turn is billed as it happens, at 2x during 01:00-04:00, 06:00-10:00 UTC, Mon-Fri

| Tier | Model | Pricing (in/out per 1M tokens) | Limits |
|------|-------|-------------------------------|--------|
| medium | **deepseek-v4-flash** (default) | $0.22 / $0.66 | 1000K ctx / 384K out |
| strong | **deepseek-v4-pro** (default) | $0.66 / $1.98 | 1000K ctx / 384K out |

### Regolo

- **Id**: `regolo`
- **Env vars**: `REGOLO_API_KEY`, `REGOLO_BASE_URL`
- **API**: `https://api.regolo.ai/v1`
- **Login**: `makima auth login regolo` (API key)

| Tier | Model | Pricing (in/out per 1M tokens) | Limits |
|------|-------|-------------------------------|--------|
| weak | **qwen3.5-9b** (default) | $0.07 / $0.35 | 80K ctx / 80K out |
| medium | **qwen3-coder-next** (default) | $0.50 / $2.00 | 120K ctx / 120K out |
| strong | **qwen3.5-122b** (default) | $1.00 / $4.20 | 120K ctx / 120K out |

### Google

- **Id**: `google`
- **Env vars**: `GEMINI_API_KEY`, `GOOGLE_BASE_URL`
- **API**: `https://generativelanguage.googleapis.com/v1beta`
- **Login**: `makima auth login google` (API key)

| Tier | Model | Pricing (in/out per 1M tokens) | Limits |
|------|-------|-------------------------------|--------|
| weak | **gemini-2.0-flash-lite** (default) | $0.07 / $0.30 | 1048K ctx / 65K out |
| medium | **gemini-2.5-flash** (default) | $0.15 / $0.60 | 1048K ctx / 65K out |
| strong | **gemini-2.5-pro** (default) | $1.25 / $5.00 | 1048K ctx / 65K out |

### Google Vertex AI

- **Id**: `vertex`
- **Env vars**: `GOOGLE_CLOUD_PROJECT`, `GOOGLE_CLOUD_LOCATION`, `GOOGLE_APPLICATION_CREDENTIALS`
- **API**: `https://aiplatform.googleapis.com`
- **Login**: `makima auth login vertex` (Application Default Credentials)

| Tier | Model | Pricing (in/out per 1M tokens) | Limits |
|------|-------|-------------------------------|--------|
| weak | **gemini-2.5-flash-lite** (default) | $0.10 / $0.40 | 1048K ctx / 65K out |
| weak | gemini-3.1-flash-lite | $0.25 / $1.50 | 1048K ctx / 65K out |
| weak | gemini-3.5-flash-lite | $0.30 / $2.50 | 1048K ctx / 65K out |
| medium | **gemini-2.5-flash** (default) | $0.30 / $2.50 | 1048K ctx / 65K out |
| medium | gemini-3-flash-preview | $0.50 / $3.00 | 1048K ctx / 65K out |
| medium | gemini-3.1-pro-preview | $2.00 / $12.00 | 1048K ctx / 65K out |
| medium | gemini-3.5-flash | $1.50 / $9.00 | 1048K ctx / 65K out |
| medium | gemini-3.6-flash | $0.75 / $3.75 | 1048K ctx / 65K out |
| medium | gemini-3.8-flash | $0.75 / $3.75 | 500K ctx / 65K out |
| medium | gemini-3.7-flash | $0.75 / $3.75 | 1048K ctx / 65K out |
| strong | **gemini-2.5-pro** (default) | $1.25 / $10.00 | 1048K ctx / 65K out |

Authenticates with Application Default Credentials: an `authorized_user` file from `gcloud auth application-default login`, or the metadata server of the machine Makima runs on. Service account files are rejected. Without an ADC file you count as logged in only while the metadata server answers, so a project alone lists no models. The project comes from `GOOGLE_CLOUD_PROJECT` or `project` in `providers.toml`, the location from `GOOGLE_CLOUD_LOCATION` or `location` (default `global`).

### Aperture

- **Id**: `aperture`
- **Env vars**: `APERTURE_HOST`
- **Login**: `makima auth login aperture` (API key)
- **`base_url`** in `providers.toml`: Aperture host URL

No curated models. The provider lists them once it is configured.

Aperture discovers models from your Tailscale Aperture gateway at `APERTURE_HOST` (like `https://your-host.tailnet.ts.net`), or at the `base_url` saved by `makima auth login aperture`. Tailscale identifies you, so no key is needed. Each model is `aperture/<upstream>/<model>`, and a model whose upstream is a built-in provider streams through that provider's own request code.

Overrides keyed by upstream id live under `[aperture.overrides]` in `providers.toml`:

```toml
[aperture.overrides.llmserver]
base = "llama-cpp"
context_window = 131072
max_output_tokens = 16384

[aperture.overrides.llmserver.models."qwen-3.6"]
context_window = 262144
supports_vision = true
```

Upstream fields apply to every model from that upstream; entries under `models` win field by field. Fields: `context_window`, `max_output_tokens`, `supports_thinking`, `supports_vision`, `max_image_edge`, `max_image_bytes`, `max_images` and `max_request_image_bytes` (see [Custom provider](#custom-provider)), `base` (routes an upstream through a built-in provider, like `llama-cpp`, `google` or `anthropic`) and `path_prefix`. Quote model ids that contain dots, since TOML reads a bare dotted key as nested tables.

Makima sends `/v1` (or `/v1beta` for Gemini routes, nothing for Anthropic and Z.AI) and Aperture appends it to the upstream's base URL. If an upstream base URL already carries its own path, set `path_prefix = ""` for it.

### Mistral

- **Id**: `mistral`
- **Env vars**: `MISTRAL_API_KEY`, `MISTRAL_BASE_URL`
- **API**: `https://api.mistral.ai/v1`
- **Login**: `makima auth login mistral` (API key)
- **`plan`** in `providers.toml`: Plan: `standard`, `coding`

| Tier | Model | Pricing (in/out per 1M tokens) | Limits |
|------|-------|-------------------------------|--------|
| weak | **ministral-14b-latest** (default) | $0.20 / $0.20 | 262K ctx |
| weak | ministral-14b-2512 | $0.20 / $0.20 | 262K ctx |
| medium | **mistral-small-latest** (default) | $0.15 / $0.60 | 262K ctx |
| medium | mistral-small-2603 | $0.15 / $0.60 | 262K ctx |
| strong | **mistral-medium-latest** (default) | $1.50 / $7.50 | 262K ctx |
| strong | glm-5-2 | $1.40 / $4.40 | 1000K ctx |
| strong | mistral-medium-3.5 | $1.50 / $7.50 | 262K ctx |
| strong | mistral-medium-3-5 | $1.50 / $7.50 | 262K ctx |
| strong | mistral-medium-2604 | $1.50 / $7.50 | 262K ctx |
| strong | zai-glm-5-2 | $1.40 / $4.40 | 1000K ctx |

### OpenRouter

- **Id**: `openrouter`
- **Env vars**: `OPENROUTER_API_KEY`, `OPENROUTER_BASE_URL`
- **API**: `https://openrouter.ai/api/v1`
- **Login**: `makima auth login openrouter` (API key)

No curated models. The provider lists them once it is configured.

OpenRouter serves models from many providers behind one key. Browse them at [openrouter.ai/models](https://openrouter.ai/models) and use any id directly, like `openrouter/anthropic/claude-sonnet-4`.

### Requesty

- **Id**: `requesty`
- **Env vars**: `REQUESTY_API_KEY`, `REQUESTY_BASE_URL`
- **API**: `https://router.requesty.ai/v1`
- **Login**: `makima auth login requesty` (API key)

No curated models. The provider lists them once it is configured.

Requesty routes across many models with one key, including managed routing policies (`requesty/claude-sonnet-4-5`) and the full `<vendor>/<model>` catalog (`requesty/openai/gpt-4o-mini`). Get a key at [app.requesty.ai/api-keys](https://app.requesty.ai/api-keys). Set `REQUESTY_BASE_URL=https://router.eu.requesty.ai/v1` to keep all traffic in the EU.

### TensorX

- **Id**: `tensorx`
- **Env vars**: `TENSORX_API_KEY`, `TENSORX_BASE_URL`
- **API**: `https://api.tensorx.ai/v1`
- **Login**: `makima auth login tensorx` (API key)

No curated models. The provider lists them once it is configured.

### Fireworks Nexus

- **Id**: `fireworks-nexus`
- **Env vars**: `FIREWORKS_NEXUS_API_KEY`, `FIREWORKS_NEXUS_BASE_URL`
- **API**: `https://api.fireworks.ai/inference/v1`
- **Login**: `makima auth login fireworks-nexus` (API key)

| Tier | Model | Pricing (in/out per 1M tokens) | Limits |
|------|-------|-------------------------------|--------|
| medium | **auto** (default) |  | 1048K ctx / 131K out |
| medium | deepseek-v4p1-flash-1214 | $0.15 / $0.60 | 1048K ctx / 131K out |
| medium | glm-5p3 | $1.40 / $4.40 | 1048K ctx / 131K out |
| medium | minimax-m4 | $0.80 / $3.10 | 1048K ctx / 131K out |
| strong | **kimi-k3p1-pro** (default) | $2.00 / $10.00 | 1048K ctx / 131K out |

Fireworks Nexus serves open models and Nexus Auto (`auto`) through the Fireworks gateway. Create a key in [Nexus settings](https://nexus.fireworks.ai/settings/api-keys) and set `FIREWORKS_NEXUS_API_KEY`. Use short model ids such as `auto`, `glm-5p3`, `kimi-k3p1-pro`, or `deepseek-v4p1-flash-1214-ultrafast`; the live serverless listing supplies the plan's models and prices. Requires a Nexus plan (Pro, Max, Ultra, or Enterprise).

### Command Code

- **Id**: `commandcode`
- **Env vars**: `COMMANDCODE_API_KEY`, `COMMAND_CODE_API_KEY`, `CMD_API_KEY`, `COMMANDCODE_BASE_URL`
- **API**: `https://api.commandcode.ai/provider/v1`
- **Login**: `makima auth login commandcode` (API key)

| Tier | Model | Pricing (in/out per 1M tokens) | Limits |
|------|-------|-------------------------------|--------|
| weak | **claude-haiku-5-5** (default) | $0.10 / $0.50 | 1000K ctx / 65K out |
| medium | **deepseek/deepseek-v4.1-flash** (default) | $0.15 / $0.60 | 1000K ctx / 65K out |
| strong | **claude-sonnet-5-6** (default) | $2.00 / $10.00 | 1000K ctx / 65K out |
| strong | gpt-6.1-sol | $2.00 / $10.00 | 1050K ctx / 65K out |

Command Code serves Anthropic models over the Messages API and other models over Chat Completions from one key. Create a Provider API key at [commandcode.ai/settings/keys](https://commandcode.ai/settings/keys) and set `COMMANDCODE_API_KEY` (or `COMMAND_CODE_API_KEY` or `CMD_API_KEY`). Models and prices come from the live `/provider/v1/models?view=client` catalog; the table above lists a few defaults. Requests carry a stable `CommandCode-Session-Id` header per conversation, as the API requires.

### Stencil (omp pass)

- **Id**: `stencil`
- **Env vars**: `STENCIL_CLOUD_URL`, `STENCIL_AUTH_URL`
- **API**: `https://cloud.stencil.so`
- **Login**: `makima auth login stencil` (stencil.so account (omp pass))

| Tier | Model | Pricing (in/out per 1M tokens) | Limits |
|------|-------|-------------------------------|--------|
| weak | **deepseek/deepseek-v4.1-flash** (default) | $0.15 / $0.60 | 1048K ctx / 384K out |
| medium | **openai/gpt-6.2-sol** (default) | $2.00 / $10.00 | 1050K ctx / 128K out |
| strong | **anthropic/claude-opus-5-5** (default) | $4.00 / $20.00 | 1000K ctx / 128K out |

Stencil Cloud serves the omp pass models. Run `makima auth login stencil` and sign in to your stencil.so account. The browser then lands on a `127.0.0.1` page that does not load: paste its URL back into makima. Any stencil.so account can use `meta/muse-glimmer-1.5` for free; the other models need an omp pass. Claude models use the Anthropic Messages API, OpenAI models use Responses, and the rest use Chat Completions. `STENCIL_CLOUD_URL` and `STENCIL_AUTH_URL` point at another deployment.

### Ollama

- **Id**: `ollama`
- **Env vars**: `OLLAMA_HOST`, `OLLAMA_API_KEY`
- **API**: `http://localhost:11434/v1`
- **Login**: `makima auth login ollama` (API key)
- **`base_url`** in `providers.toml`: Ollama host URL

No curated models. The provider lists them once it is configured.

Talks to the server at the `base_url` saved by `makima auth login ollama`, else at `OLLAMA_HOST`, or to Ollama Cloud when only `OLLAMA_API_KEY` is set. Models come from the server, with the context window and vision support it reports for each.

### LlamaCpp

- **Id**: `llama-cpp`
- **Env vars**: `LLAMA_CPP_HOST`, `LLAMA_CPP_API_KEY`
- **API**: `http://localhost:8080/v1`
- **Login**: `makima auth login llama-cpp` (API key)
- **`base_url`** in `providers.toml`: LlamaCpp host URL

No curated models. The provider lists them once it is configured.

Talks to the server at the `base_url` saved by `makima auth login llama-cpp`, else at `LLAMA_CPP_HOST`. Models come from the server: a router lists many, a single-model server one. The key is optional.

### Claude Agent

- **Id**: `claude-agent`
- **API**: `local claude executable`
- **Login**: `makima auth login claude-agent` (Claude Code login)

| Tier | Model | Pricing (in/out per 1M tokens) | Limits |
|------|-------|-------------------------------|--------|
| weak | **haiku** (default) |  | 200K ctx |
| medium | **sonnet** (default) |  | 200K ctx |
| strong | **opus** (default) |  | 200K ctx |

Uses your Claude Code login: Makima runs your installed `claude` (2.1.345 or later) with its own tools, settings, hooks, MCP servers and CLAUDE.md files turned off, and offers Claude Makima's tools instead, so Makima's permissions apply to every call. `ANTHROPIC_API_KEY` and `ANTHROPIC_AUTH_TOKEN` are not passed on, so Claude Code bills your login rather than a key you set for the `anthropic` provider. `command` in the `[claude-agent]` section of `providers.toml` names a different `claude` executable. Claude Code retries failed requests itself, so Makima does not. With a Claude subscription login, the usage view shows your plan's 5-hour and weekly limits; a Claude Console login has none.

### River Pilot

- **Id**: `river-pilot`
- **API**: `local river-pilot CLI`

Runs the local `river-pilot` CLI against your installed River Pilot daemon and maps each Makima conversation to one River Pilot thread. Local only: no SSH targets, pairing or remote hosts. River Pilot uses its own configured model, tools and permissions; Makima's tools are not bridged. River Pilot limits thread instructions to 32768 bytes; longer Makima system prompts are truncated with a notice. While River Pilot or Makima retries a busy or unreachable model, the retry state appears in Makima's status bar. When River Pilot reports a retryable model failure (busy model, rate limit, overloaded or unavailable service, timeout or connection error), Makima retries it with River Pilot's retry delay. `[river-pilot] command` in `providers.toml` names a different executable and `timeout` sets the wait limit in seconds (default 1800).

### Opencode Zen

- **Id**: `opencode`
- **Env vars**: `OPENCODE_API_KEY`
- **Login**: `makima auth login opencode` (API key)

No curated models. The provider lists them once it is configured.

Models come from the provider's models.dev catalog entry. Free models stay hidden until you turn them on in `~/.config/makima/providers.toml`; they then work without a key through the public key:

```toml
[opencode]
enable_free_models = true
```

Zen and Go both read it from `[opencode]`.

Zen also takes `<catalog provider>/<model>` ids and sends them to that provider. A delegated model reads the catalog provider's API key from its environment variable. Saved credentials are provider-scoped: `makima auth login nvidia`, for example, configures the direct NVIDIA provider and does not configure `opencode/nvidia/<model>`. Set the delegated provider's environment variable separately. It can contain the same API key.

### Opencode Go

- **Id**: `opencode-go`
- **Env vars**: `OPENCODE_API_KEY`
- **Login**: `makima auth login opencode-go` (API key)

No curated models. The provider lists them once it is configured.

Models come from the provider's models.dev catalog entry. Free models stay hidden until you turn them on in `~/.config/makima/providers.toml`; they then work without a key through the public key:

```toml
[opencode]
enable_free_models = true
```

Zen and Go both read it from `[opencode]`.

### Custom provider

- **Id**: `custom`
- **Login**: `makima auth login custom` (Create)

Run `makima auth login custom` to add a provider of your own, or write its section in `providers.toml` (`~/.config/makima/providers.toml` on Linux and macOS, `%APPDATA%\makima\providers.toml` on Windows). A section with a `protocol` is a provider named after the section, used as the `provider/` part of its model specs:

```toml
[my-proxy]
display_name = "My Proxy"
protocol = "openai"            # openai | openai-responses | anthropic | google
base_url = "https://llm.example.com/v1"
api_key_env = "MY_PROXY_API_KEY"
discover_models = true         # also list the server's models

[[my-proxy.models]]
id = "fast-v1"
tier = "weak"
context_window = 128000
max_output_tokens = 16384
pricing_input = 0.5
pricing_output = 1.5
```

| Field | Notes |
|-------|-------|
| `display_name` | Shown in pickers and auth status |
| `protocol` | `openai`, `openai-responses`, `anthropic` or `google` |
| `base_url` | Origin of the API. `<ID>_BASE_URL` wins over it |
| `api_key_env` | Env var that holds the key, by default `<ID>_API_KEY` |
| `api_key` | Inline key (prefer the env var or `makima auth login <id>`) |
| `headers` | Extra headers sent with every request; values expand `${VAR}` |
| `discover_models` | Also list the server's models (default false) |
| `models` | Declared models, which win over discovered metadata field by field |

Model fields: `id` (required), `tier` (`weak`, `medium`, `strong` or `compaction`, default `medium`), `context_window`, `max_output_tokens`, `supports_tool_examples`, `supports_thinking`, `requires_thinking` (for APIs that refuse thinking off; raises it to minimal effort, compaction included), `thinking_fields` (how the model spells each thinking mode, see below), `supports_vision` (false turns off image input and `view_image`), `max_image_edge`, `max_image_bytes`, `max_images` and `max_request_image_bytes` (the images one request may carry, see below), and `pricing_input`, `pricing_output`, `pricing_cache_write`, `pricing_cache_read`, `pricing_fast_input`, `pricing_fast_output` in USD per 1M tokens.

`max_image_edge` is the longest side of an image in pixels (1568 when you leave it out), `max_image_bytes` its size in bytes before base64 (3145728, or 3 MiB) and `max_images` the number of images in one request (100). `max_request_image_bytes` is the size of all images in one request together, counted in base64 as they are sent (no limit). Set it when a server limits the size of the whole request, and leave room for the text. With the `anthropic` protocol, a Claude model you do not describe gets the context window, the number of images (600 with a 1M window) and the size of all images (110 MB) that Anthropic's API allows. Makima scales a larger image down and leaves out the oldest images when there are too many. Only the request changes: the session keeps every image as it came, so a switch to another model starts from the original again. A local server that takes one small image at a time looks like this:

```toml
[[my-proxy.models]]
id = "qwen-3-vl"
max_image_edge = 1024
max_images = 1
```

An `openai` model is sent `reasoning_effort`, plus `thinking = { type = "disabled" }` when thinking is off. When an endpoint wants something else, `thinking_fields` replaces both. Each key is a thinking mode, and its table is merged into the request body:

```toml
[[my-proxy.models]]
id = "qwen-3.8"

[my-proxy.models.thinking_fields]
off = { chat_template_kwargs = { enable_thinking = false } }
adaptive = { chat_template_kwargs = { enable_thinking = true } }
low = { reasoning_effort = "low" }
high = { reasoning_effort = "xhigh" }
```

`off` is used when thinking is off and `adaptive` when it is on without a chosen level. The other keys are effort levels: `minimal`, `low`, `medium`, `high`, `xhigh` and `max`. A level you did not declare becomes the closest declared one below it, or the lowest one, and a token budget picks the level it corresponds to. Without any levels, effort and budgets use `adaptive`. `/thinking` offers `off`, `adaptive` and the levels you declared. A mode with no table to use sends no thinking fields at all, so declare `off` if the model thinks by default. An unknown key, or a value that is not a table, is an error when the model is used. The other protocols ignore `thinking_fields` and log a warning.

A section never takes over a built-in provider's id. A section that fails to register is logged and left out, and a file that does not parse stops Makima at startup with exit code 2.

#### Providers from models.dev

Every provider in the [models.dev](https://models.dev) catalog that speaks Chat Completions or Anthropic Messages at a published base URL becomes a provider of its own, under its models.dev id. A built-in provider or a `providers.toml` section with the same id wins. The login picker lists them under "Providers from Models.dev". Each takes its key from the environment variables models.dev names for it, or from `makima auth login <id>`, and shows its models once it has one.

The catalog is cached in the cache directory (`models-dev/`) and fetched again once it is a day old, or by `makima models --refresh`. Startup reads only the cache and never waits on the network, so a provider new to the catalog appears from the next start.

## Model Identifiers

Models are referenced as `provider/model_id`:

```
anthropic/claude-sonnet-5-6
openai/gpt-6.1-terra
copilot/gpt-5.6-terra
```

### Models newer than your Makima version

The tables above list the models each provider curates. Any other id a provider accepts works too: type it into `/model` or pass it to `--model`. The picker also lists what the provider's own model endpoint reports, so same-day releases are selectable there.

A model's rates, limits and capabilities come from its provider: what the provider's model endpoint reported this session, else its curated row. Each provider decides how a row matches an id; most match dated snapshots of a row by prefix. An id nothing describes gets a 128K context window, no cost estimate, and no thinking, vision or fast mode.

New models start at the **medium** tier until you assign one in the picker.
