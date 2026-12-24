local text_lines = require("makima.lines")
local th = require("makima.test_helpers")

local case = th.case
local eq = th.eq

local function joined(lines)
  return #lines .. ":" .. table.concat(lines, "|")
end

case("split_keeps_every_piece", function()
  eq(joined(text_lines.split("")), "1:")
  eq(joined(text_lines.split("a\nb")), "2:a|b")
  eq(joined(text_lines.split("a\n")), "2:a|")
  eq(joined(text_lines.split("a\r\nb")), "2:a\r|b")
end)

case("of_ends_the_last_line_at_a_final_newline", function()
  local vectors = {
    { "", "0:" },
    { "hello", "1:hello" },
    { "a\nb", "2:a|b" },
    { "a\nb\n", "2:a|b" },
    { "\n\n\n", "3:||" },
    { "a\r\nb\r\n", "2:a\r|b\r" },
  }
  for _, v in ipairs(vectors) do
    eq(joined(text_lines.of(v[1])), v[2], ("%q"):format(v[1]))
  end
end)

case("of_strip_cr_drops_one_cr_per_line", function()
  eq(joined(text_lines.of("a\r\nb\r\n", { strip_cr = true })), "2:a|b")
  eq(joined(text_lines.of("a\r\r\nb\r", { strip_cr = true })), "2:a\r|b")
end)

case("of_empty_line_counts_empty_text_as_one_line", function()
  eq(joined(text_lines.of("", { empty_line = true })), "1:")
  eq(joined(text_lines.of("\n", { empty_line = true })), "1:")
  eq(joined(text_lines.of("a\n", { empty_line = true })), "1:a")
end)

case("trim", function()
  eq(text_lines.trim("  a b \t\n"), "a b")
  eq(text_lines.trim(" a "), "a")
  eq(text_lines.trim(" \n "), "")
end)

th.report()
