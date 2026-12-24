local text_lines = require("makima.lines")

local split_lines = text_lines.split
local trim = text_lines.trim

local M = {}

M.NO_MATCH = "old_string not found in file"
M.MULTIPLE_MATCHES = "old_string matches multiple locations; add surrounding context to make it unique"
M.EMPTY_OLD_STRING = "old_string must not be empty"

local MULTI_CANDIDATE_THRESHOLD = 0.3
local CONTEXT_AWARE_LINE_MIN = 3
local CONTEXT_AWARE_MATCH_RATIO = 0.5
local INDENT_PATTERN = "^[ \t]*"
local NEWLINE_BYTE = string.byte("\n")
-- Patterns work on bytes, so a class of the Unicode spaces would also match
-- bytes of other characters. The pattern takes a whole character that begins
-- like one of them, and the table tells which are spaces.
local UNICODE_SPACE_CANDIDATE = "[\xC2\xE1-\xE3][\x80-\xBF]+"
local UNICODE_SPACES = {
  ["\u{85}"] = " ",
  ["\u{A0}"] = " ",
  ["\u{1680}"] = " ",
  ["\u{2000}"] = " ",
  ["\u{2001}"] = " ",
  ["\u{2002}"] = " ",
  ["\u{2003}"] = " ",
  ["\u{2004}"] = " ",
  ["\u{2005}"] = " ",
  ["\u{2006}"] = " ",
  ["\u{2007}"] = " ",
  ["\u{2008}"] = " ",
  ["\u{2009}"] = " ",
  ["\u{200A}"] = " ",
  ["\u{2028}"] = " ",
  ["\u{2029}"] = " ",
  ["\u{202F}"] = " ",
  ["\u{205F}"] = " ",
  ["\u{3000}"] = " ",
}

local function join_slice(lines, start, count)
  return table.concat(lines, "\n", start, start + count - 1)
end

local function trim_all(lines)
  local trimmed = {}
  for i, line in ipairs(lines) do
    trimmed[i] = trim(line)
  end
  return trimmed
end

local function indent_of(line)
  return line:match(INDENT_PATTERN)
end

-- Only `old_string` was ever checked against the file, so the drift between the
-- two is the sole evidence of what the matcher forgave. Positions correspond
-- when the line counts agree, which every matcher but `block_anchor` guarantees;
-- otherwise only lines whose content agrees are the same line.
local function indent_drift(matched, find)
  local file_lines, model_lines = split_lines(matched), split_lines(find)
  local paired_by_position = #file_lines == #model_lines
  local drift, forgave = {}, false
  for i = 1, math.min(#file_lines, #model_lines) do
    local file_line, model_line = file_lines[i], model_lines[i]
    local same_line = paired_by_position or trim(file_line) == trim(model_line)
    if same_line and trim(file_line) ~= "" and trim(model_line) ~= "" then
      local model_indent, file_indent = indent_of(model_line), indent_of(file_line)
      if drift[model_indent] == nil then
        drift[model_indent] = file_indent
        forgave = forgave or model_indent ~= file_indent
      end
    end
  end
  return forgave and drift or nil
end

-- A column the model never used is extrapolated from the deepest one it did, so
-- a level the replacement adds keeps the shape the model gave it. A column
-- shallower than any in the block belongs to a line that leaves the block, a new
-- top level definition say, so it stays where the model put it.
local function rebase(drift, indent)
  local exact_column = drift[indent]
  if exact_column then
    return exact_column
  end
  local deepest
  for model_indent in pairs(drift) do
    if #model_indent < #indent and indent:sub(1, #model_indent) == model_indent then
      if not deepest or #model_indent > #deepest then
        deepest = model_indent
      end
    end
  end
  return deepest and drift[deepest] .. indent:sub(#deepest + 1) or indent
end

-- The model can write `old_string` sloppily and `new_string` in the file's own
-- frame, and then there is nothing left to correct. Two independent signs of
-- that, either one enough: every column the replacement uses is already a file
-- column, or the replacement's base column is the file's one rather than the
-- model's. The second matters because a replacement that adds a nesting level
-- uses a column neither side has seen, which defeats the first on its own and
-- would push the whole block a level deeper.
--
-- The bases only tell the frames apart when they differ; when they agree the
-- drift is a widening of the inner levels, which the column test still catches
-- and reindent has to correct otherwise.
local function written_in_file_frame(drift, replacement)
  local model_indents = {}
  for model_indent in pairs(drift) do
    model_indents[#model_indents + 1] = model_indent
  end
  -- `pairs` walks the table in whatever order it likes, so two columns of equal
  -- width, easy to hit once tabs and spaces mix, used to leave the hash order
  -- deciding how the file gets reindented. Shallowest first, then by content so
  -- a tie always falls the same way.
  table.sort(model_indents, function(a, b)
    if #a ~= #b then
      return #a < #b
    end
    return a < b
  end)

  local file_columns = {}
  for _, model_indent in ipairs(model_indents) do
    file_columns[drift[model_indent]] = true
  end
  local model_base = model_indents[1]
  local file_base = model_base and drift[model_base]

  local every_column_known, replacement_base = true, nil
  for _, line in ipairs(split_lines(replacement)) do
    if trim(line) ~= "" then
      local indent = indent_of(line)
      every_column_known = every_column_known and file_columns[indent] ~= nil
      if not replacement_base or #indent < #replacement_base then
        replacement_base = indent
      end
    end
  end

  return every_column_known or (replacement_base == file_base and file_base ~= model_base)
end

-- Corrects exactly what the match forgave in `old_string`, and nothing else.
local function reindent(matched, find, replacement)
  local drift = indent_drift(matched, find)
  if not drift or written_in_file_frame(drift, replacement) then
    return replacement
  end

  local out = {}
  for i, line in ipairs(split_lines(replacement)) do
    local indent = indent_of(line)
    if trim(line) == "" then
      out[i] = line
    else
      out[i] = rebase(drift, indent) .. line:sub(#indent + 1)
    end
  end
  return table.concat(out, "\n")
end

local ESCAPE_MAP = {
  n = "\n",
  t = "\t",
  r = "\r",
  ["'"] = "'",
  ['"'] = '"',
  ["`"] = "`",
  ["\\"] = "\\",
  ["$"] = "$",
  ["\n"] = "\n",
}

local function unescape(s)
  return (s:gsub("\\(.)", ESCAPE_MAP))
end

local function normalize_whitespace(s)
  return trim((s:gsub(UNICODE_SPACE_CANDIDATE, UNICODE_SPACES):gsub("%s+", " ")))
end

local function join_normalized(normalized_lines, start, count)
  local parts = {}
  for i = start, start + count - 1 do
    if normalized_lines[i] ~= "" then
      parts[#parts + 1] = normalized_lines[i]
    end
  end
  return table.concat(parts, " ")
end

local function codepoints(s)
  local cps = {}
  for _, cp in utf8.codes(s) do
    cps[#cps + 1] = cp
  end
  return cps
end

local function levenshtein(a, b)
  local a_cps = codepoints(a)
  local b_cps = codepoints(b)
  local a_len = #a_cps
  local b_len = #b_cps
  if a_len == 0 then
    return b_len
  end
  if b_len == 0 then
    return a_len
  end

  local prev = {}
  for j = 0, b_len do
    prev[j] = j
  end
  local curr = {}

  for i = 1, a_len do
    curr[0] = i
    local ca = a_cps[i]
    for j = 1, b_len do
      local cost = (ca == b_cps[j]) and 0 or 1
      local ins = prev[j] + 1
      local del = curr[j - 1] + 1
      local sub = prev[j - 1] + cost
      if ins < del then
        curr[j] = ins < sub and ins or sub
      else
        curr[j] = del < sub and del or sub
      end
    end
    prev, curr = curr, prev
  end
  return prev[b_len]
end

-- Where {words} end in {line} if the first one is at {start} and only
-- whitespace is between them, or nil. One pattern for all of them would be too
-- complex for Luau past 200 words.
local function words_end(line, words, start)
  local last = start + #words[1] - 1
  for i = 2, #words do
    local _, gap_end = line:find("^%s+", last + 1)
    if not gap_end then
      return nil
    end
    last = gap_end + #words[i]
    if line:sub(gap_end + 1, last) ~= words[i] then
      return nil
    end
  end
  return last
end

local function substring_whitespace_match(line, normalized_line, normalized_find)
  if not normalized_line:find(normalized_find, 1, true) or normalized_line == normalized_find then
    return nil
  end

  local words = split_lines(normalized_find:gsub(" ", "\n"))
  if #words == 0 then
    return nil
  end

  local start = line:find(words[1], 1, true)
  while start do
    local last = words_end(line, words, start)
    if last then
      return line:sub(start, last)
    end
    start = line:find(words[1], start + 1, true)
  end
  return nil
end

-- How alike the lines between the anchors are, from 0 to 1, as far as both
-- blocks go. With {lengths_only} it is the most the line lengths allow, which
-- costs no comparison.
local function middle_similarity(trimmed_content, first, last, trimmed_search, lengths_only)
  local lines_to_check = math.min(last - first, #trimmed_search - 1) - 1
  local total = 0
  for j = 1, lines_to_check do
    local a = trimmed_content[first + j]
    local b = trimmed_search[1 + j]
    if a == b then
      total = total + 1.0
    else
      local a_len, b_len = utf8.len(a) or #a, utf8.len(b) or #b
      local distance = lengths_only and math.abs(a_len - b_len) or levenshtein(a, b)
      total = total + (1.0 - distance / math.max(a_len, b_len))
    end
  end
  return total / lines_to_check
end

-- The candidate whose middle is most like the one of {trimmed_search}, the
-- first in the file if several are, or nil if none is close enough. A lone
-- candidate wins whatever its middle looks like.
local function best_candidate(candidates, trimmed_content, trimmed_search)
  if #candidates == 1 then
    return candidates[1]
  end

  -- Comparing two lines costs the product of their lengths, but the lengths
  -- alone tell the most a block can score. So the most promising block goes
  -- first, and the search ends where no other can beat the best.
  for _, c in ipairs(candidates) do
    c.limit = middle_similarity(trimmed_content, c.first, c.last, trimmed_search, true)
  end
  table.sort(candidates, function(a, b)
    return a.limit > b.limit
  end)

  local best, best_sim = nil, MULTI_CANDIDATE_THRESHOLD
  for _, c in ipairs(candidates) do
    if c.limit < best_sim then
      break
    end
    local sim = middle_similarity(trimmed_content, c.first, c.last, trimmed_search)
    if sim > best_sim or (sim == best_sim and (not best or c.first < best.first)) then
      best, best_sim = c, sim
    end
  end
  return best
end

local function exact(_content, find)
  return { find }
end

local function line_trimmed(content, find)
  local content_lines = split_lines(content)
  local search_lines = split_lines(find)
  if #search_lines > 0 and search_lines[#search_lines] == "" then
    search_lines[#search_lines] = nil
  end
  if #search_lines == 0 or #search_lines > #content_lines then
    return {}
  end

  local trimmed_content, trimmed_search = trim_all(content_lines), trim_all(search_lines)
  local results = {}
  for i = 1, #content_lines - #search_lines + 1 do
    local all_match = true
    for j = 1, #search_lines do
      if trimmed_content[i + j - 1] ~= trimmed_search[j] then
        all_match = false
        break
      end
    end
    if all_match then
      results[#results + 1] = join_slice(content_lines, i, #search_lines)
    end
  end
  return results
end

local function trimmed_boundary(_content, find)
  return { trim(find) }
end

local function block_anchor(content, find)
  local content_lines = split_lines(content)
  local search_lines = split_lines(find)
  if #search_lines > 0 and search_lines[#search_lines] == "" then
    search_lines[#search_lines] = nil
  end
  if #search_lines < CONTEXT_AWARE_LINE_MIN then
    return {}
  end

  local trimmed_content, trimmed_search = trim_all(content_lines), trim_all(search_lines)
  local first_trimmed, last_trimmed = trimmed_search[1], trimmed_search[#trimmed_search]

  local next_last = {}
  for i = #content_lines, 1, -1 do
    next_last[i] = trimmed_content[i] == last_trimmed and i or next_last[i + 1]
  end

  local candidates = {}
  for i = 1, #content_lines do
    local last = trimmed_content[i] == first_trimmed and next_last[i + 2]
    if last then
      candidates[#candidates + 1] = { first = i, last = last }
    end
  end

  local best = best_candidate(candidates, trimmed_content, trimmed_search)
  return best and { join_slice(content_lines, best.first, best.last - best.first + 1) } or {}
end

local function whitespace_normalized(content, find)
  local normalized_find = normalize_whitespace(find)
  local content_lines = split_lines(content)
  local normalized_lines = {}
  local results = {}

  for i, line in ipairs(content_lines) do
    local normalized_line = normalize_whitespace(line)
    normalized_lines[i] = normalized_line
    if normalized_line == normalized_find then
      results[#results + 1] = line
    else
      local matched = substring_whitespace_match(line, normalized_line, normalized_find)
      if matched then
        results[#results + 1] = matched
      end
    end
  end

  local count = #split_lines(find)
  if count > 1 and count <= #content_lines then
    for i = 1, #content_lines - count + 1 do
      local starts_alike = normalized_find:sub(1, #normalized_lines[i]) == normalized_lines[i]
      if starts_alike and join_normalized(normalized_lines, i, count) == normalized_find then
        results[#results + 1] = join_slice(content_lines, i, count)
      end
    end
  end

  return results
end

local function escape_normalized(content, unescaped_find)
  local results = {}
  if content:find(unescaped_find, 1, true) then
    results[#results + 1] = unescaped_find
  end

  local content_lines = split_lines(content)
  local find_lines = split_lines(unescaped_find)
  if #find_lines > 1 and #find_lines <= #content_lines then
    -- The newline stays on the line: after a lone backslash it belongs to the
    -- escape.
    local first_line = find_lines[1] .. "\n"
    for i = 1, #content_lines - #find_lines + 1 do
      if unescape(content_lines[i] .. "\n") == first_line then
        local joined = join_slice(content_lines, i, #find_lines)
        if unescape(joined) == unescaped_find then
          results[#results + 1] = joined
        end
      end
    end
  end

  return results
end

local function context_aware(content, find)
  local content_lines = split_lines(content)
  local find_lines = split_lines(find)
  if #find_lines > 0 and find_lines[#find_lines] == "" then
    find_lines[#find_lines] = nil
  end
  if #find_lines < CONTEXT_AWARE_LINE_MIN then
    return {}
  end

  local trimmed_content, trimmed_find = trim_all(content_lines), trim_all(find_lines)
  local first_trimmed = trimmed_find[1]
  local last_trimmed = trimmed_find[#trimmed_find]
  local results = {}

  for i = 1, #content_lines do
    if trimmed_content[i] == first_trimmed then
      local e = i + #find_lines - 1
      if e <= #content_lines and trimmed_content[e] == last_trimmed then
        local matching, total = 0, 0
        for k = 2, #find_lines - 1 do
          local bl = trimmed_content[i + k - 1]
          local fl = trimmed_find[k]
          if bl ~= "" or fl ~= "" then
            total = total + 1
            if bl == fl then
              matching = matching + 1
            end
          end
        end

        if total == 0 or matching / total >= CONTEXT_AWARE_MATCH_RATIO then
          results[#results + 1] = join_slice(content_lines, i, #find_lines)
        end
      end
    end
  end

  return results
end

local REPLACERS = { exact, line_trimmed, block_anchor, whitespace_normalized }
local LATE_REPLACERS = { trimmed_boundary, context_aware }

-- An empty candidate matches at every offset and would splice forever, so it
-- is made to match nowhere instead.
local function occurrences(content, matched)
  local at = {}
  if matched == "" then
    return at
  end
  local pos = 1
  while true do
    local s = content:find(matched, pos, true)
    if not s then
      return at
    end
    at[#at + 1] = s
    pos = s + #matched
  end
end

local function splice(content, at, len, replacement)
  local out, pos = {}, 1
  for _, s in ipairs(at) do
    out[#out + 1] = content:sub(pos, s - 1)
    out[#out + 1] = replacement
    pos = s + len
  end
  out[#out + 1] = content:sub(pos)
  return table.concat(out)
end

-- Indentation only means something for a block that starts its own line; a match
-- landing mid line keeps whatever the model wrote.
local function all_start_a_line(content, at)
  for _, s in ipairs(at) do
    if s > 1 and content:sub(s - 1, s - 1) ~= "\n" then
      return false
    end
  end
  return true
end

-- A line longer than {max_line_bytes} may have been shown to the model cut,
-- so a fuzzy candidate may only include it when {find} holds its own copy:
-- each long nonblank candidate line consumes one trimmed-equal line of {find}.
-- Whitespace-only lines require byte-identical copies in separate counts.
-- Otherwise block matchers could replace a long line the model never saw in
-- full, or collapse two copies into one.
local function covers_long_lines(matched, find, max_line_bytes)
  local nonblank, blank = {}, {}
  for _, line in ipairs(split_lines(find)) do
    local key = trim(line)
    local available = key == "" and blank or nonblank
    key = key == "" and line or key
    available[key] = (available[key] or 0) + 1
  end
  for _, line in ipairs(split_lines(matched)) do
    if #line > max_line_bytes then
      local key = trim(line)
      local available = key == "" and blank or nonblank
      key = key == "" and line or key
      local left = available[key] or 0
      if left == 0 then
        return false
      end
      available[key] = left - 1
    end
  end
  return true
end

-- Replace {old_string} with {new_string} in {content}, tolerating small
-- whitespace and indentation drift. Returns the new content, or nil plus
-- one of the error constants above. With {max_line_bytes}, fuzzy matches
-- must cover long lines in full.
function M.replace(content, old_string, new_string, replace_all, max_line_bytes)
  if old_string == "" then
    return nil, M.EMPTY_OLD_STRING
  end

  -- A line that repeats all over the file comes back from every matcher, once
  -- per copy. What was ambiguous stays ambiguous, so only the first copy pays
  -- for a scan of the file.
  local ambiguous = {}

  local function try_match(candidates, find, replacement, guarded)
    for _, matched in ipairs(candidates) do
      local admitted = not ambiguous[matched]
        and (not (guarded and max_line_bytes) or covers_long_lines(matched, find, max_line_bytes))
      local at = admitted and occurrences(content, matched) or {}
      if #at > 0 then
        if replace_all or #at == 1 then
          local text = replacement
          if all_start_a_line(content, at) then
            text = reindent(matched, find, replacement)
          end
          return splice(content, at, #matched, text)
        end
        ambiguous[matched] = true
      end
    end
    return nil
  end

  for _, r in ipairs(REPLACERS) do
    local res = try_match(r(content, old_string), old_string, new_string, r ~= exact)
    if res then
      return res
    end
  end

  local unescaped = unescape(old_string)
  if unescaped ~= old_string then
    -- Unguarded: every candidate unescapes line for line to the find, so it
    -- already holds each long line in full.
    local res = try_match(escape_normalized(content, unescaped), unescaped, unescape(new_string), false)
    if res then
      return res
    end
  end

  for _, r in ipairs(LATE_REPLACERS) do
    local res = try_match(r(content, old_string), old_string, new_string, true)
    if res then
      return res
    end
  end

  if next(ambiguous) then
    return nil, M.MULTIPLE_MATCHES
  end
  return nil, M.NO_MATCH
end

return M
