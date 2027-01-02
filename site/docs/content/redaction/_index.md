+++
title = "Secret redaction"
weight = 7
[extra]
group = "Reference"
+++

# Secret redaction

A model that reads your `.env` once has your keys in every request after that, and so does the session file. The `redact` plugin puts a placeholder in the place of each secret before the model sees the output of a tool:

```
API_KEY=sk-ant-REDACTED   ->   API_KEY=__secret_API_KEY_5f0c2a9be1d4__
```

It is off by default, since it changes what the model reads:

```lua
makima.setup({
  plugins = {
    redact = { enabled = true },
  },
})
```

## What counts as a secret

- **Your environment.** The values of variables with names like `*_KEY`, `*_TOKEN`, `*_SECRET` or `*_PASSWORD`. `extra_names` adds others: `extra_names = "BUILD_ID,DEPLOY_HOOK"`. A value shorter than 8 characters is left alone even then.
- **Assignments with such a name**, in `.env` files, JSON, YAML and code. In JSON, YAML and code a value needs at least 16 characters with 3 digits among them, since code is full of names like these. So `{"password": "v9Kp27NzQ2mR"}` is left as it is.
- **Tokens with a known beginning**, like `sk-`, `ghp_`, `AKIA` or a JWT, and passwords in URLs.
- **Private key blocks.**

Once makima knows a secret, it hides every copy of it in the output of every tool, also for subagents. That is why a weak value is left alone: hiding `postgres` because of `PASSWORD=postgres` would take that word out of everything.

## Using a secret

The model can still work with what it cannot see. It copies the placeholder, and the real value takes its place:

- **In files**, with `write`, `edit` and the other edit tools. So it can edit a `.env` without breaking it.
- **In `bash`**, after you allowed the command and right before it starts. The permission prompt, the chat and the [`/automode`](/docs/permissions/) classifier have only the placeholder.

Every other tool gets the placeholder as it is. A search or an MCP server would send the secret to somebody else.

```
model:    curl -H "Authorization: Bearer __secret_API_KEY_5f0c2a9be1d4__" ...
          |
prompt:   the same text, so this is what you allow
          |
shell:    curl -H "Authorization: Bearer sk-ant-REDACTED" ...
```

A command that would get a value with characters like `$`, `&` or a quote does not run, because the value could change what the command does. The model reads why, and can let the command take the secret from its file or its variable. Private key blocks are never put back.

The table that maps placeholders back to secrets is only in memory. After a restart or `/reload`, an old placeholder is unknown, and a call that uses one fails and tells the model to read the secret again.

## Limits

This protects against secrets that end up in a request by accident. It is no wall against a model that wants to get at them.

- A command can print a secret in another form, for example as base64 or in reverse.
- A command that you allow has the real value, and can send it anywhere. Read commands with a placeholder before you allow them.
- What you type or paste yourself, the output of your own `!` commands, the output of the check command of `checks`, instruction files such as `AGENTS.md`, and images are not redacted.
- Saved sessions can still hold secrets in plain text: what you typed or pasted, and whatever the plugin did not recognize as a secret. So can the files where `bash` keeps the full output of a long command.
- Conversations that `/inherit` imports from other agents are not redacted, and neither is what the model sees when you resume them.
- While a tool runs, the chat shows its output as it is. It is replaced when the call ends.
- makima learns tools that come after startup, such as those of an MCP server or an ACP client, when they are first called. If that very first answer is faster than the plugin, it gets through.
