-- The inherit plugin's two pure layers: the per-harness transcript converters
-- and the small format helpers. `makima-lua/tests/session/inherit.rs` has the
-- discovery and the imports.

local H = require("inherit_helpers")
local T = require("inherit_transcripts")
local th = require("makima.test_helpers")

local case, eq = th.case, th.eq

local function roles(messages)
  local out = {}
  for _, message in ipairs(messages) do
    out[#out + 1] = message.role
  end
  return table.concat(out, ",")
end

local function kinds(message)
  local out = {}
  for _, block in ipairs(message.content) do
    out[#out + 1] = block.type
  end
  return table.concat(out, ",")
end

case("claude_keeps_anthropic_blocks", function()
  local jsonl = table.concat({
    '{"type":"user","message":{"role":"user","content":"hello"},"isSidechain":false}',
    '{"type":"assistant","message":{"role":"assistant","content":[{"type":"thinking","thinking":"hmm"},{"type":"text","text":"hi"},{"type":"tool_use","id":"t1","name":"read","input":{"path":"a"}}]}}',
    '{"type":"user","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"data"}]}}',
    '{"type":"custom-title","customTitle":"My chat"}',
  }, "\n")
  local result = T.claude(jsonl)
  eq(result.title, "My chat")
  eq(#result.messages, 3)
  eq(roles(result.messages), "user,assistant,user")
  eq(kinds(result.messages[2]), "thinking,text,tool_use")
  local block = result.messages[3].content[1]
  eq(block.type, "tool_result")
  eq(block.tool_use_id, "t1")
  eq(block.content, "data")
end)

case("converters_report_the_project_they_recorded", function()
  -- Claude puts cwd on every turn and must still keep the turns.
  local claude = T.claude(table.concat({
    '{"type":"user","cwd":"W:\\\\projects\\\\a","message":{"role":"user","content":"q"}}',
    '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"a"}]}}',
  }, "\n"))
  eq(claude.cwd, "W:\\projects\\a")
  eq(#claude.messages, 2)

  local omp = T.omp(table.concat({
    '{"type":"session","cwd":"W:\\\\projects\\\\b","title":"t"}',
    '{"type":"message","message":{"role":"user","content":[{"type":"text","text":"q"}]}}',
  }, "\n"))
  eq(omp.cwd, "W:\\projects\\b")

  -- Cline embeds the directory in the request text rather than a field.
  local cline = T.cline(
    '[{"type":"say","say":"api_req_started","text":"{\\"request\\":\\"Current Working Directory (w:/projects/c) Files\\"}"}]'
  )
  eq(cline.cwd, "w:/projects/c")

  -- Continue stores a workspace URI; decoding happens at the importer.
  local continue = T.continue(
    '{"history":[{"message":{"role":"user","content":"q"}}],"workspaceDirectory":"file:///w%3A/projects%2Fd"}'
  )
  eq(continue.cwd, "file:///w%3A/projects%2Fd")
end)

case("claude_skips_sidechains_and_meta", function()
  local jsonl = table.concat({
    '{"type":"user","isSidechain":true,"message":{"content":"subagent"}}',
    '{"type":"user","isMeta":true,"message":{"content":"meta"}}',
    '{"type":"user","message":{"content":"real"}}',
  }, "\n")
  local result = T.claude(jsonl)
  eq(#result.messages, 1)
  eq(result.messages[1].content[1].text, "real")
end)

case("codex_pairs_calls_with_outputs", function()
  local jsonl = table.concat({
    '{"type":"session_meta","payload":{"id":"x","cwd":"/tmp"}}',
    '{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"go"}]}}',
    '{"type":"response_item","payload":{"type":"function_call","call_id":"c1","name":"bash","arguments":"{\\"command\\":\\"ls\\"}"}}',
    '{"type":"response_item","payload":{"type":"function_call_output","call_id":"c1","output":"ok"}}',
  }, "\n")
  local result = T.codex(jsonl)
  eq(#result.messages, 3)
  eq(roles(result.messages), "user,assistant,user")
  local call = result.messages[2].content[1]
  eq(call.type, "tool_use")
  eq(call.id, "c1")
  eq(call.input.command, "ls")
  eq(result.messages[3].content[1].tool_use_id, "c1")
end)

case("omp_maps_tool_result_role", function()
  local jsonl = table.concat({
    '{"type":"session","id":"s","cwd":"/tmp","title":"omp chat"}',
    '{"type":"message","message":{"role":"user","content":[{"type":"text","text":"hi"}]}}',
    '{"type":"message","message":{"role":"assistant","content":[{"type":"toolCall","id":"a","name":"bash","arguments":{"command":"ls"}}]}}',
    '{"type":"message","message":{"role":"toolResult","toolCallId":"a","isError":true,"content":[{"type":"text","text":"out"}]}}',
  }, "\n")
  local result = T.omp(jsonl)
  eq(result.title, "omp chat")
  eq(roles(result.messages), "user,assistant,user")
  eq(result.messages[3].content[1].type, "tool_result")
  eq(result.messages[3].content[1].tool_use_id, "a")
  eq(result.messages[3].content[1].content, "out")
  eq(result.messages[3].content[1].is_error, true)
end)

case("gemini_wraps_thoughts", function()
  local doc =
    '{"messages":[{"type":"user","content":"q"},{"type":"gemini","content":"a","thoughts":[{"description":"thinking"}],"toolCalls":[{"id":"g1","name":"x","args":{}}]}]}'
  local result = T.gemini(doc)
  eq(roles(result.messages), "user,assistant,user")
  eq(kinds(result.messages[2]), "thinking,text,tool_use")
  eq(result.messages[3].content[1].content, T.NO_RESULT)
end)

-- The tool_use ids of each assistant message, and those the next message answers.
local function calls_and_answers(messages)
  local out = {}
  for i, message in ipairs(messages) do
    if message.role == "assistant" then
      local calls, answers = {}, {}
      for _, block in ipairs(message.content) do
        if block.type == "tool_use" then
          calls[#calls + 1] = block.id
        end
      end
      for _, block in ipairs(messages[i + 1] and messages[i + 1].content or {}) do
        if block.type == "tool_result" then
          answers[#answers + 1] = block.tool_use_id
        end
      end
      out[#out + 1] = table.concat(calls, ",") .. "=" .. table.concat(answers, ",")
    end
  end
  return table.concat(out, " ")
end

local CLAUDE_CALL_A =
  '{"type":"assistant","message":{"id":"m","content":[{"type":"tool_use","id":"a","name":"read","input":{}}]}}'
local CLAUDE_CALL_B =
  '{"type":"assistant","message":{"id":"m","content":[{"type":"tool_use","id":"b","name":"read","input":{}}]}}'
local CLAUDE_RESULT_A = '{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"a","content":"A"}]}}'
local CLAUDE_RESULT_B = '{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"b","content":"B"}]}}'
local CLAUDE_REPLY = '{"type":"assistant","message":{"id":"n","content":[{"type":"text","text":"done"}]}}'

case("claude_parallel_calls_each_get_their_result", function()
  local after =
    T.claude(table.concat({ CLAUDE_CALL_A, CLAUDE_CALL_B, CLAUDE_RESULT_A, CLAUDE_RESULT_B, CLAUDE_REPLY }, "\n"))
  eq(roles(after.messages), "assistant,user,assistant")
  eq(calls_and_answers(after.messages), "a,b=a,b =")
  local between =
    T.claude(table.concat({ CLAUDE_CALL_A, CLAUDE_RESULT_A, CLAUDE_CALL_B, CLAUDE_RESULT_B, CLAUDE_REPLY }, "\n"))
  eq(calls_and_answers(between.messages), "a=a b=b =")
end)

case("a_call_without_a_result_gets_one_and_a_stray_result_goes", function()
  local result = T.claude(table.concat({
    CLAUDE_CALL_A,
    CLAUDE_CALL_B,
    CLAUDE_RESULT_B,
    '{"type":"user","message":{"content":[{"type":"tool_result","tool_use_id":"nobody","content":"x"}]}}',
    '{"type":"user","message":{"content":"next"}}',
  }, "\n"))
  eq(roles(result.messages), "assistant,user,user")
  eq(calls_and_answers(result.messages), "a,b=a,b")
  eq(result.messages[2].content[1].content, T.NO_RESULT)
  eq(result.messages[2].content[2].content, "B")
end)

case("codex_calls_in_a_row_are_one_turn", function()
  local result = T.codex(table.concat({
    '{"type":"response_item","payload":{"type":"function_call","call_id":"a","name":"x","arguments":"{}"}}',
    '{"type":"response_item","payload":{"type":"function_call","call_id":"b","name":"x","arguments":"{}"}}',
    '{"type":"response_item","payload":{"type":"function_call_output","call_id":"a","output":"A"}}',
    '{"type":"response_item","payload":{"type":"function_call_output","call_id":"b","output":"B"}}',
  }, "\n"))
  eq(calls_and_answers(result.messages), "a,b=a,b")
end)

case("codex_keeps_only_what_the_user_typed", function()
  local result = T.codex(table.concat({
    '{"type":"response_item","payload":{"type":"message","role":"developer","content":[{"type":"input_text","text":"<permissions>"}]}}',
    '{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"<environment_context>cwd</environment_context>"}]}}',
    '{"type":"response_item","payload":{"type":"message","role":"user","content":[{"type":"input_text","text":"go"}]}}',
    '{"type":"event_msg","payload":{"type":"user_message","message":"go"}}',
  }, "\n"))
  eq(roles(result.messages), "user")
  eq(result.messages[1].content[1].text, "go")
  eq(T.title(result), "go")
  -- A rollout with prompts only as events keeps them.
  local events = T.codex('{"type":"event_msg","payload":{"type":"user_message","message":"only"}}')
  eq(events.messages[1].content[1].text, "only")
end)

case("gemini_calls_keep_their_results", function()
  local doc = [[{"messages":[{"type":"user","content":"q"},{"type":"gemini","content":"","toolCalls":[
    {"id":"g1","name":"x","args":{},"status":"success","result":[{"functionResponse":{"id":"g1","name":"x","response":{"output":"out"}}}]},
    {"id":"g2","name":"y","args":{},"status":"error","resultDisplay":"failed"}]},
    {"type":"gemini","content":"done"}]}]]
  local result = T.gemini(doc)
  eq(roles(result.messages), "user,assistant,user,assistant")
  eq(calls_and_answers(result.messages), "g1,g2=g1,g2 =")
  eq(result.messages[3].content[1].content, "out")
  eq(result.messages[3].content[2].content, "failed")
  eq(result.messages[3].content[2].is_error, true)
end)

case("copilot_calls_are_answered_before_the_reply_goes_on", function()
  local jsonl = table.concat({
    '{"kind":0,"v":{"requests":[{"message":{"text":"q"},"response":[{"value":"looking"},'
      .. '{"kind":"toolInvocationSerialized","toolCallId":"c1","toolId":"read","invocationMessage":"Reading a","pastTenseMessage":{"value":"Read a"}},'
      .. '{"value":"found it"}]}]}}',
  }, "\n")
  local result = T.copilot(jsonl)
  eq(roles(result.messages), "user,assistant,user,assistant")
  eq(calls_and_answers(result.messages), "c1=c1 =")
  eq(result.messages[3].content[1].content, "Read a")
  eq(result.messages[4].content[1].text, "found it")
end)

case("continue_reads_history", function()
  local doc =
    '{"title":"t","history":[{"message":{"role":"user","content":[{"type":"text","text":"q"}]}},{"message":{"role":"assistant","content":"a"}}]}'
  local result = T.continue(doc)
  eq(result.title, "t")
  eq(roles(result.messages), "user,assistant")
  eq(result.messages[2].content[1].text, "a")
end)

case("cline_keeps_turns_not_tool_chatter", function()
  local doc =
    '[{"type":"say","say":"task","text":"do it"},{"type":"say","say":"api_req_started","text":"{}"},{"type":"say","say":"text","text":"done"}]'
  local result = T.cline(doc)
  eq(result.title, "do it")
  eq(roles(result.messages), "user,assistant")
end)

case("copilot_replays_patch_log", function()
  -- Copilot appends requests as a one-element array (`v` is a list), then
  -- writes fields at the 0-based index it just added.
  local jsonl = table.concat({
    '{"kind":0,"v":{"requests":[],"sessionId":"s"}}',
    '{"kind":2,"k":["requests"],"v":[{"message":{"text":"q"},"response":[]}]}',
    '{"kind":2,"k":["requests",0,"response"],"v":[{"kind":"thinking","value":"why"}]}',
    '{"kind":2,"k":["requests",0,"response"],"v":[{"value":"answer","supportHtml":false}]}',
    '{"kind":1,"k":["customTitle"],"v":"copilot chat"}',
  }, "\n")
  local result = T.copilot(jsonl)
  eq(result.title, "copilot chat")
  eq(roles(result.messages), "user,assistant")
  eq(kinds(result.messages[2]), "thinking,text")
  eq(result.messages[2].content[2].text, "answer")
end)

case("dir_from_uri_decodes_local_workspaces", function()
  eq(H.dir_from_uri("file:///w%3A/projects%2Dmakima"), "w:/projects-makima")
  eq(H.dir_from_uri("file:///home/x/My%20Project"), "/home/x/My Project")
  -- Remote and multi-root workspaces are not a local directory.
  eq(H.dir_from_uri("vscode-remote://wsl%2Bubuntu/home/x"), nil)
  eq(H.dir_from_uri("file:///c%3A/x.code-workspace"), "c:/x.code-workspace")
  eq(H.dir_from_uri(nil), nil)
end)

case("same_project_matches_only_this_project", function()
  eq(H.same_project({ encoded = "W--projects-makima" }, "w:/projects/makima"), true)
  eq(H.same_project({ encoded = "W--projects-other" }, "W:/projects/makima"), false)
  eq(H.same_project({ cwd = "W:\\projects\\makima\\" }, "w:/projects/makima"), true)
  eq(H.same_project({ cwd = "C:/elsewhere" }, "W:/projects/makima"), false)
  -- No recorded project: readable one at a time, never in bulk.
  eq(H.same_project({}, "W:/projects/makima"), false)
end)

case("split_frontmatter_separates_body", function()
  local frontmatter, body = H.split_frontmatter("---\nname: x\ndescription: y\n---\n\nbody here\n")
  if not frontmatter then
    error("frontmatter should have been found")
  end
  th.has(frontmatter, "name: x")
  eq(body, "body here\n")
end)

case("split_frontmatter_without_header", function()
  local frontmatter, body = H.split_frontmatter("plain text")
  eq(frontmatter, "")
  eq(body, "plain text")
end)

case("preview_title_reads_the_transcript_head", function()
  local claude = table.concat({
    '{"type":"user","message":{"role":"user","content":"Fix the flaky session lock"},"isSidechain":false}',
    '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"on it"}]}}',
    -- A head cut mid-record loses only that record.
    '{"type":"user","message":{"role":"user","content":"trunc',
  }, "\n")
  eq(T.preview_title("claude", claude), "Fix the flaky session lock")
end)

case("preview_title_reads_a_whole_json_transcript", function()
  local continue_json = makima.json.encode({ title = "Wire the picker", history = {} })
  eq(T.preview_title("continue", continue_json), "Wire the picker")
  -- The same file cut short does not parse, so there is no title to show.
  eq(T.preview_title("continue", continue_json:sub(1, 20)), nil)
end)

case("recorded_cwd_reads_only_the_transcript_head", function()
  local codex = '{"type":"session_meta","payload":{"cwd":"/work/a"}}\n{"type":"response_item","pay'
  eq(T.recorded_cwd("codex", codex), "/work/a")
  local omp = '{"type":"title","title":"t"}\n{"type":"session","cwd":"/work/b"}\n'
  eq(T.recorded_cwd("omp", omp), "/work/b")
  local cline = [[[{"say":"api_req_started","text":"{\"request\":\"Current Working Directory (w:\\\\work\\\\c) Files]]
  eq(T.recorded_cwd("cline", cline), "w:/work/c")
  eq(T.recorded_cwd("claude", '{"type":"summary"}\n'), nil)
end)

case("title_falls_back_to_the_first_user_text", function()
  local converted = {
    messages = {
      { role = "assistant", content = { { type = "text", text = "not this" } } },
      { role = "user", content = { { type = "text", text = "  hello\n\t world  " } } },
    },
  }
  eq(T.title(converted), "hello world")
  eq(T.title({ title = "own title", messages = converted.messages }), "own title")
  eq(T.title({ title = "   ", messages = converted.messages }), "hello world")
  eq(T.title({ messages = {} }), nil)
end)

case("a_long_title_is_cut_between_characters", function()
  local title = T.title({ title = ("é"):rep(40) .. "x" })
  eq(title, ("é"):rep(30))
  title = T.title({ title = "a" .. ("é"):rep(40) })
  eq(title, "a" .. ("é"):rep(29))
end)

case("unix_seconds_reads_iso_times_and_numbers", function()
  eq(T.unix_seconds("1970-01-01T00:00:00Z"), 0)
  eq(T.unix_seconds("2024-02-29T12:00:00.5Z"), 1709208000)
  eq(T.unix_seconds("2024-02-29T14:00:00+02:00"), 1709208000)
  eq(T.unix_seconds("1969-12-31T23:00:00-01:00"), 0)
  eq(T.unix_seconds(1709208000), 1709208000)
  eq(T.unix_seconds(1709208000123), 1709208000)
  eq(T.unix_seconds("yesterday"), nil)
  eq(T.unix_seconds("2024-02-29T12:00:00 PST"), nil)
end)

case("converters_report_when_the_chat_began_and_ended", function()
  local claude = T.claude(table.concat({
    '{"type":"user","timestamp":"2024-02-29T12:00:10Z","message":{"role":"user","content":"q"}}',
    '{"type":"assistant","timestamp":"2024-02-29T12:00:00Z","message":{"role":"assistant","content":"a"}}',
  }, "\n"))
  eq(claude.started_at, 1709208000)
  eq(claude.ended_at, 1709208010)
  local cline = T.cline('[{"type":"say","say":"task","text":"q","ts":1709208000000}]')
  eq(cline.started_at, 1709208000)
  eq(T.claude('{"type":"user","message":{"role":"user","content":"q"}}').started_at, nil)
end)

case("a_skill_goes_only_into_its_own_folder", function()
  local project = makima.fs.joinpath(makima.uv.cwd(), "no-such-project")
  eq(H.skill_target(project, "review-code"), makima.fs.joinpath(project, ".makima", "skills", "review-code"))
  for _, name in ipairs({ "..", ".", "", "../escaped", "a/b", "a\\b", "/abs", "C:", ("x"):rep(65) }) do
    local path, err = H.skill_target(project, name)
    eq(path, nil)
    th.has(err, "not a plain folder name")
  end
end)

-- The texts of {messages}, one per block, with what a call or a result carries.
local function texts(messages)
  local out = {}
  for _, message in ipairs(messages) do
    for _, block in ipairs(message.content) do
      out[#out + 1] = block.text or block.content or block.name
    end
  end
  return table.concat(out, ",")
end

local function record(fields)
  return makima.json.encode(fields)
end

case("claude_keeps_only_the_branch_it_was_on_last", function()
  local function turn(kind, uuid, parent, content)
    return record({ type = kind, uuid = uuid, parentUuid = parent, message = { content = content } })
  end
  local result = T.claude(table.concat({
    turn("user", "u1", nil, "first"),
    turn("assistant", "a1", "u1", { { type = "text", text = "answer" } }),
    turn("user", "u2", "a1", "taken back"),
    turn("assistant", "a2", "u2", { { type = "tool_use", id = "old", name = "read", input = {} } }),
    turn("user", "r2", "a2", { { type = "tool_result", tool_use_id = "old", content = "old result" } }),
    turn("user", "u3", "a1", "instead"),
    turn("assistant", "a3", "u3", { { type = "text", text = "new answer" } }),
    record({ type = "system", uuid = "c1", logicalParentUuid = "a3" }),
    turn("user", "u4", "c1", "after compaction"),
  }, "\n"))
  eq(texts(result.messages), "first,answer,instead,new answer,after compaction")
end)

case("codex_leaves_out_the_turns_it_rolled_back", function()
  local function prompt(text)
    return record({
      type = "response_item",
      payload = { type = "message", role = "user", content = { { type = "input_text", text = text } } },
    }) .. "\n" .. record({ type = "event_msg", payload = { type = "user_message", message = text } })
  end
  local function reply(text)
    return record({
      type = "response_item",
      payload = { type = "message", role = "assistant", content = { { type = "output_text", text = text } } },
    })
  end
  local result = T.codex(table.concat({
    prompt("one"),
    reply("reply one"),
    prompt("two"),
    record({
      type = "response_item",
      payload = { type = "function_call", call_id = "c", name = "x", arguments = "{}" },
    }),
    record({
      type = "response_item",
      payload = { type = "function_call_output", call_id = "c", output = "old result" },
    }),
    reply("reply two"),
    record({ type = "event_msg", payload = { type = "thread_rolled_back", num_turns = 1 } }),
    prompt("three"),
    reply("reply three"),
  }, "\n"))
  eq(texts(result.messages), "one,reply one,three,reply three")
end)

case("call_ids_become_ones_every_provider_takes", function()
  local ids = { "call_a|fc_b", "call_a_fc_b", "call_a|fc_c", ("x"):rep(80) .. "|1", ("x"):rep(80) .. "|2" }
  local lines = { record({ type = "message", message = { role = "user", content = "go" } }) }
  for _, id in ipairs(ids) do
    lines[#lines + 1] = record({
      type = "message",
      message = { role = "assistant", content = { { type = "toolCall", id = id, name = "bash", arguments = {} } } },
    })
    lines[#lines + 1] = record({
      type = "message",
      message = { role = "toolResult", toolCallId = id, content = { { type = "text", text = id } } },
    })
  end
  local result = T.omp(table.concat(lines, "\n"))
  local seen = {}
  for i = 2, #result.messages, 2 do
    local call, answer = result.messages[i].content[1], result.messages[i + 1].content[1]
    eq(call.id, answer.tool_use_id)
    eq(call.id:match("^[%w_%-]+$") ~= nil and #call.id <= 64, true)
    eq(seen[call.id], nil)
    seen[call.id] = true
  end
  eq(#result.messages, 1 + 2 * #ids)
end)

case("omp_leaves_out_its_own_roles", function()
  local result = T.omp(table.concat({
    record({ type = "message", message = { role = "developer", content = "oh-my-pi's own" } }),
    record({ type = "message", message = { role = "user", content = "mine" } }),
  }, "\n"))
  eq(texts(result.messages), "mine")
end)

case("gemini_reads_prompts_written_as_parts", function()
  local result = T.gemini(makima.json.encode({
    messages = {
      { type = "user", content = { { text = "what " }, { text = "now" } } },
      { type = "info", content = "the CLI's own" },
      { type = "gemini", content = { { text = "this" } } },
    },
  }))
  eq(roles(result.messages), "user,assistant")
  eq(texts(result.messages), "what now,this")
  eq(T.title(result), "what now")
end)

case("gemini_replays_a_jsonl_log", function()
  local call = { id = "g1", name = "x", args = {} }
  local result = T.gemini(table.concat({
    record({ sessionId = "s", projectHash = "h", startTime = "2024-02-29T12:00:00Z" }),
    record({ id = "u1", type = "user", content = { { text = "q" } } }),
    record({ id = "m1", type = "gemini", content = "", toolCalls = { call } }),
    record({
      ["$patch"] = {
        id = "m1",
        toolCalls = { { id = "g1", result = { { functionResponse = { response = { output = "out" } } } } } },
      },
    }),
    record({ id = "u2", type = "user", content = { { text = "taken back" } } }),
    record({ ["$rewindTo"] = "u2" }),
    record({ id = "u3", type = "user", content = { { text = "again" } } }),
    record({ id = "m3", type = "gemini", content = "first try" }),
    record({ id = "m3", type = "gemini", content = "done" }),
  }, "\n"))
  eq(roles(result.messages), "user,assistant,user,user,assistant")
  eq(texts(result.messages), "q,,x,out,again,done")
  eq(result.started_at, 1709208000)
end)
