local fr = require("makima.fuzzy_replace")
local text_lines = require("makima.lines")
local th = require("makima.test_helpers")

local case = th.case
local eq = th.eq
local has = th.has

local R = "REPLACED"
local NO_MATCH = fr.NO_MATCH
local MULTIPLE_MATCHES = fr.MULTIPLE_MATCHES
local EMPTY_OLD_STRING = fr.EMPTY_OLD_STRING
local OUT_OF_RANGE = "out of range"

-- fuzzy_replace unit tests

local MATCH_STRATEGY_CASES = {
  { name = "exact_match", content = "fn foo() {}\nfn bar() {}", old = "fn foo() {}", want = R .. "\nfn bar() {}" },
  { name = "trimmed_boundary", content = "fn foo() {}", old = "\nfn foo() {}\n", want = R },
  {
    name = "different_indentation",
    content = "    fn f() {\n        bar();\n    }",
    old = "fn f() {\n    bar();\n}",
    want = "    " .. R,
  },
  { name = "whitespace_collapsed", content = "let   x  =   1;", old = "let x = 1;", want = R },
  {
    name = "whitespace_substring",
    content = "    let   x  =   compute(a,  b);",
    old = "compute(a, b)",
    want = "    let   x  =   " .. R .. ";",
  },
  { name = "escaped_newline", content = 'let s = "hello\nworld";', old = 'let s = "hello\\nworld";', want = R },
  { name = "escaped_tab", content = "col1\tcol2\tcol3", old = "col1\\tcol2\\tcol3", want = R },
  {
    name = "block_anchor_fuzzy_middle",
    content = "fn test() {\n    let x = 1;\n    let y = 2;\n}",
    old = "fn test() {\n    let x = 99;\n    let y = 2;\n}",
    want = R,
  },
  {
    name = "block_anchor_first_of_equally_similar_blocks",
    content = "fn a() {\n    log(abcd);\n}\nfn a() {\n    log(abcdXY);\n}",
    old = "fn a() {\n    log(abcdef);\n}",
    want = R .. "\nfn a() {\n    log(abcdXY);\n}",
  },
  {
    name = "context_aware_partial_middle",
    content = "fn h() {\n    validate();\n    process();\n    save();\n    respond();\n}",
    old = "fn h() {\n    validate();\n    WRONG();\n    save();\n    respond();\n}",
    want = R,
  },
  {
    name = "backslash_at_a_line_end_escapes_the_newline",
    content = 'x \\\ny = "q"',
    old = 'x \ny = \\"q\\"',
    want = R,
  },
  {
    name = "unique_spelling_after_ambiguous_ones",
    content = "  a();\n  a();\n\ta();",
    old = " a();",
    want = "  a();\n  a();\n" .. R,
  },
}

for _, c in ipairs(MATCH_STRATEGY_CASES) do
  case(c.name, function()
    eq(fr.replace(c.content, c.old, R, false), c.want)
  end)
end

local SPACES = " \t\v\f\r\u{85}\u{A0}\u{1680}\u{2028}\u{2029}\u{202F}\u{205F}\u{3000}"
  .. "\u{2000}\u{2001}\u{2002}\u{2003}\u{2004}\u{2005}\u{2006}\u{2007}\u{2008}\u{2009}\u{200A}"
-- Their UTF-8 bytes overlap with those of the spaces above.
local SPACE_LOOKALIKES = "\u{84}\u{A1}à\u{1681}\u{200B}…\u{2060}、あ"

case("every_space_character_counts_as_whitespace", function()
  for space in SPACES:gmatch(utf8.charpattern) do
    local content = "let" .. space .. "x" .. space .. space .. "= 1;"
    eq(fr.replace(content, "let x = 1;", R, false), R, ("%q"):format(space))
  end
end)

case("space_lookalikes_count_as_text", function()
  for char in SPACE_LOOKALIKES:gmatch(utf8.charpattern) do
    local result, err = fr.replace("let" .. char .. "x = 1;", "let x = 1;", R, false)
    eq(result, nil, char)
    eq(err, NO_MATCH, char)
  end
end)

case("fuzzy_match_reindents_new_string", function()
  local content = "class Foo\n  def bar\n    baz(\n      a,\n    )\n  end\nend\n"
  local old = "def bar\n  baz(\n    a,\n  )\nend"
  local new = "def bar\n  baz(\n    a,\n    b,\n  )\nend"
  local result = fr.replace(content, old, new, false)
  eq(result, "class Foo\n  def bar\n    baz(\n      a,\n      b,\n    )\n  end\nend\n")
end)

case("reindent_ignores_new_string_own_indentation", function()
  local content = "class A\n  def f\n    x\n  end\nend\n"
  local old = "def f\n  x\nend"
  local new = "  def f\n    y\n  end"
  local result = fr.replace(content, old, new, false)
  eq(result, "class A\n  def f\n    y\n  end\nend\n")
end)

case("reindent_converts_spaces_to_tabs", function()
  local content = "\tfn f() {\n\t\tif x {\n\t\t\tg();\n\t\t}\n\t}"
  local old = "fn f() {\n    if x {\n        g();\n    }\n}"
  local new = "fn f() {\n    if x {\n        h();\n    }\n}"
  local result = fr.replace(content, old, new, false)
  eq(result, "\tfn f() {\n\t\tif x {\n\t\t\th();\n\t\t}\n\t}")
end)

case("reindent_leaves_a_correct_new_string_alone", function()
  local content = "def f():\n    a = 1 \n    return a\n"
  local old = "    a = 1\n    return a"
  local new = "    a = 1\n    return a\n\n\ndef g():\n    return 2"
  local result = fr.replace(content, old, new, false)
  eq(result, "def f():\n    a = 1\n    return a\n\n\ndef g():\n    return 2\n")
end)

-- A replacement that adds a nesting level uses a column the file has never
-- shown, so the "every column is a file column" test cannot recognise the
-- frame on its own and the whole block used to sink a level.
case("reindent_leaves_a_file_frame_new_string_that_adds_a_level_alone", function()
  local content = "def f():\n    if x:\n        a()\n    return 1\n"
  local new = "    if x:\n        if y:\n            a()"
  local result = fr.replace(content, "if x:\na()", new, false)
  eq(result, "def f():\n    if x:\n        if y:\n            a()\n    return 1\n")
end)

case("reindent_still_rebases_a_model_frame_new_string_that_adds_a_level", function()
  local content = "def f():\n    if x:\n        a()\n    return 1\n"
  local new = "if x:\n    if y:\n        a()"
  local result = fr.replace(content, "if x:\na()", new, false)
  eq(result, "def f():\n    if x:\n        if y:\n            a()\n    return 1\n")
end)

-- Bases agree here, so only the columns tell the frames apart: the file's own
-- widths are already in `new_string`, nothing to correct.
case("reindent_leaves_a_file_frame_new_string_alone_when_only_widths_drifted", function()
  local content = "if x:\n    a()\n"
  local result = fr.replace(content, "if x:\n  a()", "if x:\n    a()\n    b()", false)
  eq(result, "if x:\n    a()\n    b()\n")
end)

case("reindent_widens_inner_levels_when_the_base_column_is_shared", function()
  local content = "if x:\n    a()\n"
  local result = fr.replace(content, "if x:\n  a()", "if x:\n  a()\n  b()", false)
  eq(result, "if x:\n    a()\n    b()\n")
end)

case("reindent_leaves_a_line_that_exits_the_block_alone", function()
  local content = "def f():\n    a = 1\n    return a\n"
  local new = "  a = 1\n  return a\n\n\ndef g():\n  return 2"
  local result = fr.replace(content, "  a = 1\n  return a", new, false)
  eq(result, "def f():\n    a = 1\n    return a\n\n\ndef g():\n    return 2\n")
end)

case("reindent_keeps_the_block_when_a_column_zero_line_is_dropped", function()
  local content = "def f():\n    a = 1\n# TODO\n    b = 2\n"
  local old = "  a = 1\n# TODO\n  b = 2"
  local result = fr.replace(content, old, "  a = 1\n  b = 2", false)
  eq(result, "def f():\n    a = 1\n    b = 2\n")
end)

case("reindent_takes_its_widths_from_the_block_not_the_file", function()
  local content = 'M = """\n\tgcc x.c\n"""\n\ndef g():\n    if x:\n        foo()\n'
  local old = "  if x:\n    foo()"
  local result = fr.replace(content, old, "  if x:\n    foo()\n    baz()", false)
  eq(result, 'M = """\n\tgcc x.c\n"""\n\ndef g():\n    if x:\n        foo()\n        baz()\n')
end)

case("reindent_leaves_a_midline_match_alone", function()
  local result = fr.replace("    let x = compute(a,  b);", "compute(a, b)", "compute(c, d)", false)
  eq(result, "    let x = compute(c, d);")
end)

case("reindent_applies_to_every_replaced_occurrence", function()
  local content = "  a();\n  b();\nx\n  a();\n  b();\n"
  local result = fr.replace(content, "a();\nb();", "a();\nc();\nb();", true)
  eq(result, "  a();\n  c();\n  b();\nx\n  a();\n  c();\n  b();\n")
end)

case("exact_match_keeps_new_string_indentation", function()
  local content = "  a\n  b\n"
  local result = fr.replace(content, "  a\n  b", "  a\n      b", false)
  eq(result, "  a\n      b\n")
end)

case("no_match", function()
  local result, err = fr.replace("fn foo() {}", "MISSING", "x", false)
  eq(result, nil)
  eq(err, NO_MATCH)
end)

case("long_fragment_of_a_line_matches_across_spacing", function()
  local words = string.rep("word ", 300) .. "last"
  local content = "start " .. words:gsub(" ", "  ") .. " end"
  eq(fr.replace(content, words, R, false), "start " .. R .. " end")
end)

-- By bytes, one character that takes three of them looks close enough.
case("block_anchor_compares_characters_not_bytes", function()
  local result, err = fr.replace("S\nb\nE\nS\na\nE", "S\nい\nE", R, false)
  eq(result, nil)
  eq(err, NO_MATCH)
end)

case("ambiguous_multiple_matches", function()
  local result, err = fr.replace("let x = 1;\nlet x = 1;", "let x = 1;", "x", false)
  eq(result, nil)
  eq(err, MULTIPLE_MATCHES)
end)

case("block_anchor_picks_best_among_multiple", function()
  local content = "fn a() {\n    unrelated();\n}\nfn a() {\n    target();\n}"
  local result = fr.replace(content, "fn a() {\n    target();\n}", R, false)
  has(result, R)
  has(result, "unrelated()")
end)

case("leading_whitespace_disambiguates", function()
  local result = fr.replace("fn foo() {}\n  fn foo() {}", "  fn foo() {}", R, false)
  eq(result:sub(1, 11), "fn foo() {}")
  has(result, R)
end)

case("strip_common_indent_skips_blank_lines", function()
  local result = fr.replace("    a\n\n    b", "a\n\nb", R, false)
  has(result, R)
end)

case("block_anchor_no_panic_short_content", function()
  local search = "fn test() {\n    body();\n}"
  for _, content in ipairs({
    "aaa\nbbb\nccc\nfn test() {",
    "fn test() {",
    "fn test() {\n}",
  }) do
    local result, err = fr.replace(content, search, "x", false)
    eq(result, nil)
  end
end)

case("escape_normalized_also_fixes_new_string", function()
  local content = 'print("hello")'
  local old = 'print(\\"hello\\")'
  local new = 'print(\\"world\\")'
  local result = fr.replace(content, old, new, false)
  eq(result, 'print("world")')
end)

case("escape_normalized_new_string_with_replace_all", function()
  local content = 'say("a")\nsay("b")'
  local old = 'say(\\"a\\")'
  local new = 'say(\\"x\\")'
  local result = fr.replace(content, old, new, true)
  eq(result, 'say("x")\nsay("b")')
end)

case("replace_all_replaces_every_occurrence", function()
  local result = fr.replace("aXbXc", "X", "Y", true)
  eq(result, "aYbYc")
end)

case("empty_content_no_match", function()
  local result, err = fr.replace("", "x", "y", false)
  eq(result, nil)
  eq(err, NO_MATCH)
end)

-- An old_string that trims down to nothing used to match at every offset, so
-- replace_all spliced forever. A regression hangs here instead of failing.
case("degenerate_old_string_is_rejected", function()
  local vectors = {
    { "abc", "", false, EMPTY_OLD_STRING },
    { "abc", "", true, EMPTY_OLD_STRING },
    { "a\n\nb", "   ", true, NO_MATCH },
  }
  for _, v in ipairs(vectors) do
    local content, old, replace_all, expected_err = table.unpack(v)
    local msg = ("old_string=%q replace_all=%s"):format(old, tostring(replace_all))
    local result, err = fr.replace(content, old, "x", replace_all)
    eq(result, nil, msg)
    eq(err, expected_err, msg)
  end
end)

case("replace_all_no_occurrences", function()
  local result, err = fr.replace("abc", "xyz", "y", true)
  eq(result, nil)
  eq(err, NO_MATCH)
end)

case("replace_all_fuzzy_whitespace", function()
  local result = fr.replace("let  x = 1;\nlet  x = 1;", "let x = 1;", "let x = 2;", true)
  eq(result, "let x = 2;\nlet x = 2;")
end)

case("replace_all_multiline_repeated_block", function()
  local content = "fn f() {\n    a();\n}\nfn f() {\n    a();\n}"
  local result = fr.replace(content, "fn f() {\n    a();\n}", "fn g() {}", true)
  eq(result, "fn g() {}\nfn g() {}")
end)

case("lua_pattern_special_chars", function()
  local content = "assert(x % 2 == 0);\nfoo(a+b).bar;"
  local result = fr.replace(content, "assert(x % 2 == 0);", R, false)
  has(result, R)
  has(result, "foo(a+b).bar;")
end)

case("double_backslash_literal", function()
  local content = "path\\name"
  local result = fr.replace(content, "path\\\\name", R, false)
  has(result, R)
end)

case("replace_all_overlapping_patterns", function()
  local result = fr.replace("aaa", "aa", "b", true)
  eq(result, "ba")
end)

case("exact_match_wins_over_fuzzy", function()
  local content = "let x = 1;\nlet  x = 1;"
  local result = fr.replace(content, "let x = 1;", R, false)
  eq(result, R .. "\nlet  x = 1;")
end)

-- Two model columns of the same width map to different file columns here, so
-- the base is a real tie. Without a stable order the same edit can reindent one
-- way on one run and another way on the next, hence the repeat.
case("reindent_base_is_deterministic_when_indent_widths_tie", function()
  local content = "if x:\n    a()\n        b()\n"
  local old = "\ta()\n b()"
  local new = "    a()\n      c()"
  for _ = 1, 8 do
    eq(fr.replace(content, old, new, false), "if x:\n    a()\n      c()\n")
  end
end)

case("cjk_exact_match", function()
  local content = "// こんにちは世界\n// hello"
  local result = fr.replace(content, "// こんにちは世界", R, false)
  has(result, R)
  has(result, "hello")
end)

local replace_lines = require("edit_helpers").replace_lines
local insert_after = require("edit_helpers").insert_after
local preserve_line_endings = require("edit_helpers").preserve_line_endings

local function edit_lines(content, start_line, end_line, new_string)
  return preserve_line_endings(content, function(lf)
    return replace_lines(lf, start_line, end_line, new_string)
  end)
end

local function fuzzy_edit(content, old, new)
  return preserve_line_endings(content, function(lf)
    return fr.replace(lf, old, new, false)
  end)
end

case("replace_lines_range_replace_and_delete", function()
  local content = "aaa\nbbb\nccc\nddd\neee\n"

  local r1 = replace_lines(content, 2, 4, "XXX\nYYY")
  eq(r1, "aaa\nXXX\nYYY\neee\n")

  local r2 = replace_lines(content, 3, 3, "ZZZ")
  eq(r2, "aaa\nbbb\nZZZ\nddd\neee\n")

  local r3 = replace_lines(content, 2, 3, "")
  eq(r3, "aaa\nddd\neee\n")

  local _, e1 = replace_lines(content, 0, 1, "x")
  has(e1, OUT_OF_RANGE)
  local _, e2 = replace_lines(content, 2, 6, "x")
  has(e2, OUT_OF_RANGE)
  local _, e3 = replace_lines(content, 3, 2, "x")
  has(e3, OUT_OF_RANGE)
end)

case("replace_lines_insert_mode", function()
  local content = "aaa\nbbb\nccc\n"

  local r1 = replace_lines(content, 1, nil, "ZZZ")
  eq(r1, "ZZZ\naaa\nbbb\nccc\n")

  local r2 = replace_lines(content, 2, nil, "XXX\nYYY")
  eq(r2, "aaa\nXXX\nYYY\nbbb\nccc\n")

  local r3 = replace_lines(content, 4, nil, "END")
  eq(r3, "aaa\nbbb\nccc\nEND\n")

  local _, e1 = replace_lines(content, 0, nil, "x")
  has(e1, OUT_OF_RANGE)
  local _, e2 = replace_lines(content, 5, nil, "x")
  has(e2, OUT_OF_RANGE)

  local r4 = replace_lines(content, 2, nil, "")
  eq(r4, "aaa\n\nbbb\nccc\n")
end)

case("insert_after_mode", function()
  local content = "aaa\nbbb\nccc\n"

  local r0 = insert_after(content, 0, "TOP")
  eq(r0, "TOP\naaa\nbbb\nccc\n")

  local r2 = insert_after(content, 2, "XXX\nYYY")
  eq(r2, "aaa\nbbb\nXXX\nYYY\nccc\n")

  local r3 = insert_after(content, 3, "END")
  eq(r3, "aaa\nbbb\nccc\nEND\n")

  local _, e1 = insert_after(content, -1, "x")
  has(e1, OUT_OF_RANGE)
  local _, e2 = insert_after(content, 4, "x")
  has(e2, OUT_OF_RANGE)
end)

case("edit_lines_keeps_crlf_line_endings", function()
  local content = "aaa\r\nbbb\r\nccc\r\n"
  eq(edit_lines(content, 2, 2, "XXX\nYYY"), "aaa\r\nXXX\r\nYYY\r\nccc\r\n")
  eq(edit_lines(content, 2, 3, ""), "aaa\r\n")
  eq(edit_lines(content, 1, nil, "TOP"), "TOP\r\naaa\r\nbbb\r\nccc\r\n")
end)

case("edit_lines_keeps_lf_line_endings", function()
  eq(edit_lines("aaa\nbbb\nccc\n", 2, 2, "XXX"), "aaa\nXXX\nccc\n")
end)

case("edit_lines_keeps_a_missing_trailing_newline", function()
  eq(edit_lines("aaa\r\nbbb", 1, 1, "XXX"), "XXX\r\nbbb")
  eq(edit_lines("aaa\nbbb", 1, 1, "XXX"), "XXX\nbbb")
end)

case("fuzzy_edit_keeps_crlf_line_endings", function()
  local content = "fn f() {\r\n    a();\r\n}\r\n"
  eq(fuzzy_edit(content, "    a();", "    b();\n    c();"), "fn f() {\r\n    b();\r\n    c();\r\n}\r\n")
end)

case("line_endings_follow_the_majority_when_mixed", function()
  eq(edit_lines("a\r\nb\r\nc\r\nd\n", 1, 1, "X"), "X\r\nb\r\nc\r\nd\r\n")
  eq(edit_lines("a\r\nb\nc\nd\n", 1, 1, "X"), "X\nb\nc\nd\n")
  eq(edit_lines("a\r\nb\n", 1, 1, "X"), "X\nb\n")
end)

-- `read` numbers a file with `lines.of(content, { strip_cr = true })`; line N
-- there must be the line `edit_lines` replaces as line N, CRLF or not.
case("edit_lines_numbers_lines_as_read_shows_them", function()
  for _, content in ipairs({ "a\r\nb\r\nc\r\n", "a\nb\nc", "a\r\n\r\nc\r\n", "a\nb\r\nc\n" }) do
    local shown = text_lines.of(content, { strip_cr = true })
    for n = 1, #shown do
      local expected = table.clone(shown)
      table.remove(expected, n)
      local kept = text_lines.of(edit_lines(content, n, n, ""), { strip_cr = true })
      eq(table.concat(kept, "|"), table.concat(expected, "|"), ("line %d of %q"):format(n, content))
    end
  end
end)

-- Long-line protection: a line over the cap may have been shown cut, so
-- fuzzy candidates must hold their own copy of every long line.
local CAP = 40
local LONG = (function()
  local tokens = {}
  for i = 1, 20 do
    tokens[i] = string.format("%04d", i)
  end
  return table.concat(tokens)
end)()
local TRUNC = LONG:sub(1, 20) .. "[line truncated, +60 bytes]"

case("block_anchor_rejects_truncated_long_middle_line", function()
  local content = "fn a() {\n" .. LONG .. "\n}"
  local old = "fn a() {\n" .. TRUNC .. "\n}"
  has(fr.replace(content, old, R, false), R)
  local result, err = fr.replace(content, old, R, false, CAP)
  eq(result, nil)
  eq(err, NO_MATCH)
end)

case("context_aware_rejects_truncated_long_middle_line", function()
  local content = "fn h() {\n    a();\n" .. LONG .. "\n    b();\n}"
  local old = "fn h() {\n    a();\n" .. TRUNC .. "\n    b();\n}"
  local result, err = fr.replace(content, old, R, false, CAP)
  eq(result, nil)
  eq(err, NO_MATCH)
end)

case("block_anchor_rejects_duplicate_long_line_collapse", function()
  local content = "BEGIN\n" .. LONG .. "\n" .. LONG .. "\nEND"
  local old = "BEGIN\n" .. LONG .. "\nEND"
  has(fr.replace(content, old, R, false), R)
  local result, err = fr.replace(content, old, R, false, CAP)
  eq(result, nil)
  eq(err, NO_MATCH)
end)

-- Whitespace drifts on every line of the block but the first, which is long.
local MIXED_BLOCK = "// " .. LONG .. "\n\tlet  x\t=\u{A0}1;\n \t\n  \tlet y  =\t2; "

case("long_first_line_above_mixed_whitespace_matches", function()
  local content = "// " .. LONG .. "\n\tlet x = 3;\n" .. MIXED_BLOCK .. "\nrest"
  local old = "// " .. LONG .. "\n\tlet x = 1;\n\n\tlet y = 2;"
  local want = "// " .. LONG .. "\n\tlet x = 3;\n" .. R .. "\nrest"
  eq(fr.replace(content, old, R, false), want)
  eq(fr.replace(content, old, R, false, CAP), want)
end)

case("long_first_line_with_drifted_whitespace_is_rejected", function()
  local old = "//\t" .. LONG .. "\n\tlet x = 1;\n\n\tlet y = 2;"
  eq(fr.replace(MIXED_BLOCK, old, R, false), R)
  local result, err = fr.replace(MIXED_BLOCK, old, R, false, CAP)
  eq(result, nil)
  eq(err, NO_MATCH)
end)

local LONG_SPACES = string.rep(" ", CAP + 1)
local LONG_TABS = string.rep("\t", CAP + 1)

case("long_blank_requires_byte_identical_coverage", function()
  local content = "BEGIN\n" .. LONG_SPACES .. "\nEND"
  for _, coverage in ipairs({ "", " \t", LONG_SPACES .. " " }) do
    local old = " BEGIN\n" .. coverage .. "\n END"
    eq(fr.replace(content, old, R, false), R)
    local result, err = fr.replace(content, old, R, false, CAP)
    eq(result, nil)
    eq(err, NO_MATCH)
  end
end)

case("long_blank_duplicate_copies_require_separate_coverage", function()
  local content = "BEGIN\n" .. LONG_SPACES .. "\n" .. LONG_SPACES .. "\nEND"
  local result, err = fr.replace(content, " BEGIN\n" .. LONG_SPACES .. "\n END", R, false, CAP)
  eq(result, nil)
  eq(err, NO_MATCH)
  eq(fr.replace(content, " BEGIN\n" .. LONG_SPACES .. "\n" .. LONG_SPACES .. "\n END", R, false, CAP), R)
end)

case("long_blank_full_fuzzy_coverage_and_exact_substring_are_allowed", function()
  eq(fr.replace("BEGIN\n" .. LONG_TABS .. "\nEND", " BEGIN\n" .. LONG_TABS .. "\n END", R, false, CAP), R)
  local prefix = LONG_SPACES:sub(1, CAP / 2)
  eq(fr.replace("BEGIN\n" .. LONG_SPACES, "BEGIN\n" .. prefix, R, false, CAP), R .. LONG_SPACES:sub(#prefix + 1))
end)

case("long_blank_coverage_preserves_spaces_and_tabs_as_distinct_bytes", function()
  local content = "BEGIN\n" .. LONG_SPACES .. "\n" .. LONG_TABS .. "\nEND"
  local result, err = fr.replace(content, " BEGIN\n" .. LONG_SPACES .. "\n" .. LONG_SPACES .. "\n END", R, false, CAP)
  eq(result, nil)
  eq(err, NO_MATCH)
  eq(fr.replace(content, " BEGIN\n" .. LONG_TABS .. "\n" .. LONG_SPACES .. "\n END", R, false, CAP), R)
end)

case("long_nonblank_trimmed_coverage_still_passes", function()
  eq(fr.replace("BEGIN\n  " .. LONG .. " \nEND", " BEGIN\n" .. LONG .. "\n END", R, false, CAP), R)
end)

case("long_blank_escape_normalized_still_passes", function()
  local content = "BEGIN\n" .. LONG_TABS .. "\nEND"
  local old = "BEGIN\\n" .. string.rep("\\t", #LONG_TABS) .. "\\nEND"
  eq(fr.replace(content, old, R, false, CAP), R)
end)

case("short_blank_fuzzy_still_passes", function()
  eq(fr.replace("BEGIN\n \t\nEND", " BEGIN\n\n END", R, false, CAP), R)
end)

case("short_line_fuzzy_unchanged_with_cap", function()
  local result = fr.replace(
    "fn test() {\n    let x = 1;\n    let y = 2;\n}",
    "fn test() {\n    let x = 99;\n    let y = 2;\n}",
    R,
    false,
    CAP
  )
  has(result, R)
end)

case("escape_normalized_keeps_long_line_with_backslashes", function()
  local content = 'p("' .. LONG .. '")\nq'
  local result = fr.replace(content, 'p(\\"' .. LONG .. '\\")\nq', R, false, CAP)
  eq(result, R)
end)

case("escape_normalized_matches_long_line_with_cap", function()
  local content = "a = \"it\\'s " .. LONG .. '"\nq'
  local old = "a = \\\"it's " .. LONG .. '\\"\nq'
  eq(fr.replace(content, old, R, false), R)
  eq(fr.replace(content, old, R, false, CAP), R)
end)

th.report()
