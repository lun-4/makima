-- Prompts of the bundled compaction strategies. Bundled plugins can only
-- `require` `.lua` files, so the prompts are Lua long strings.

local M = {}

M.summary_system = [[You are a helpful AI assistant tasked with summarizing conversations.

When asked to summarize, provide a detailed but concise summary of the conversation.
Focus on information that would be helpful for continuing the conversation, including:
- What was done
- What is currently being worked on
- Which files are being modified
- What needs to be done next
- Key user requests, constraints, or preferences that should persist
- Important technical decisions and why they were made

Your summary should be comprehensive enough to provide context but concise enough to be quickly understood.

Do not respond to any questions in the conversation, only output the summary.]]

local SUMMARY_USER = [[Provide a detailed summary for continuing our conversation above.
Focus on information that would be helpful for continuing the conversation, including what we did, what we're doing, which files we're working on, and what we're going to do next.

Stick to this template:
---
## Goal
[What goal(s) is the user trying to accomplish?]

## Instructions
- [Important instructions the user gave that are relevant]
- [If there is a plan or spec, include information about it]

## Discoveries
[Notable things learned during this conversation]

## Accomplished
[What work has been completed, what is still in progress, what is left?]

## Relevant files / directories
[Structured list of relevant files that have been read, edited, or created]

## Todo list
[If a todo list was in use, repeat it here verbatim with each item's current status; it must be kept up to date with todo_write after continuing. Otherwise omit this section]
---]]

local INSTRUCT =
  [[Stop working on the task. Your context window is almost full, so this conversation will be replaced by a handoff note that you write now. The next agent continues the work from that note alone.

Do not continue the task and do not call tools. Reply only with the handoff note, using exactly these sections:

## Goal
[What the user wants to achieve]

## Constraints & Preferences
- [Instructions, constraints and preferences the user gave that still apply]

## Progress
### Done
- [Finished work]
### In Progress
- [Work that was started and is not finished]
### Pending
- [Work not started yet]

## Key Decisions
- [Decision and why it was made]

## Relevant Files
- [path: what it is and what changed]

## Todo list
[The current todo list verbatim with each item's status. Omit this section if no todo list was in use]

## Next Steps
1. [The next concrete step]

Rules:
- Leave out the system prompt, AGENTS.md and environment details; the next agent gets them again.
- Keep exact file paths, symbol names, commands and error messages.
- Use terse bullets, no prose.]]

-- Every section `instruct` asks for except the optional todo list.
M.required_headings = {
  "## Goal",
  "## Constraints & Preferences",
  "## Progress",
  "## Key Decisions",
  "## Relevant Files",
  "## Next Steps",
}

M.nudge = [[Your reply is not a complete handoff note. Reply again with only the handoff note, using every required section heading exactly as given: ]]
  .. table.concat(M.required_headings, ", ")
  .. [[. Do not call tools.]]

M.tool_rejection =
  [[Tool calls are disabled while you write the handoff note. Do not call tools; reply with the handoff note only.]]

M.tool_abort = "the handoff kept calling tools after being told not to"

local function with_instructions(prompt, instructions)
  if instructions == nil or instructions == "" then
    return prompt
  end
  return prompt .. "\n\nAdditional instructions:\n" .. instructions
end

function M.summary_user(instructions)
  return with_instructions(SUMMARY_USER, instructions)
end

function M.instruct(instructions)
  return with_instructions(INSTRUCT, instructions)
end

return M
