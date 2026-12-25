package pm.l4.ukai

/** Text that a model wrote, taken apart as the web client does. It becomes text and never anything that runs. */
sealed interface Block {
    data class Paragraph(val text: String) : Block

    data class Heading(val level: Int, val text: String) : Block

    data class Code(val text: String) : Block

    data class Quote(val blocks: List<Block>) : Block

    /** [first] is the number of the first item, if they have one. */
    data class Listing(val first: Int?, val items: List<List<Block>>) : Block

    data class Table(val rows: List<List<String>>) : Block

    data object Rule : Block
}

private val FENCE = Regex("""^(\s*)(`{3,}|~{3,}).*""")
private val HEADING = Regex("""^(#{1,6})\s+(.*?)\s*#*$""")
private val BULLET = Regex("""^(\s*)([-*+]|\d{1,9}[.)])\s+(.*)$""")
private val RULE = Regex("""^\s*([-*_])(\s*\1){2,}\s*$""")
private val TABLE_RULE = Regex("""^\s*\|?\s*:?-+:?\s*(\|\s*:?-+:?\s*)*\|?\s*$""")
private val QUOTE = Regex("""^\s*> ?""")
private val CELL_END = Regex("""(?<!\\)\|""")

/** Quotes and lists inside each other beyond this are plain text. */
private const val DEEPEST = 8
private const val MOST_CELLS = 100_000

fun blocks(text: String): List<Block> = Blocks(text.replace("\r\n", "\n").split("\n"), 0).read()

private class Blocks(private val lines: List<String>, private val depth: Int) {
    private var at = 0
    private val line get() = lines.getOrElse(at) { "" }

    fun read(): List<Block> {
        if (depth > DEEPEST) return listOf(Block.Paragraph(lines.joinToString("\n")))
        val found = mutableListOf<Block>()
        while (at < lines.size) {
            if (line.isBlank()) at += 1 else found += next()
        }
        return found
    }

    private fun next(): Block {
        FENCE.matchEntire(line)?.let { return code(it.groupValues[1], it.groupValues[2]) }
        HEADING.matchEntire(line)?.let {
            at += 1
            return Block.Heading(it.groupValues[1].length, it.groupValues[2])
        }
        if (RULE.matches(line)) {
            at += 1
            return Block.Rule
        }
        if (isTable()) return table()
        if (QUOTE.containsMatchIn(line)) return quote()
        BULLET.matchEntire(line)?.let { return listing(it) }
        return paragraph()
    }

    private fun code(indent: String, mark: String): Block {
        val code = mutableListOf<String>()
        at += 1
        while (at < lines.size && !line.trimStart().startsWith(mark)) {
            code += line.removePrefix(indent)
            at += 1
        }
        at += 1
        return Block.Code(code.joinToString("\n"))
    }

    private fun isTable() = '|' in line && TABLE_RULE.matches(lines.getOrElse(at + 1) { "" })

    private fun table(): Block {
        val from = at
        val rows = mutableListOf(cells(line))
        at += 2
        while (at < lines.size && '|' in line) {
            rows += cells(line)
            at += 1
        }
        val width = rows.maxOf { it.size }
        // A few long rows among many short ones would fill the memory with empty cells.
        if (width.toLong() * rows.size > MOST_CELLS) return Block.Code(lines.subList(from, at).joinToString("\n"))
        return Block.Table(rows.map { row -> List(width) { row.getOrElse(it) { "" } } })
    }

    private fun quote(): Block {
        val quoted = mutableListOf<String>()
        while (at < lines.size && QUOTE.containsMatchIn(line)) {
            quoted += line.replaceFirst(QUOTE, "")
            at += 1
        }
        return Block.Quote(Blocks(quoted, depth + 1).read())
    }

    private fun listing(first: MatchResult): Block {
        val indent = first.groupValues[1].length
        val isOrdered = first.groupValues[2].first().isDigit()
        val items = mutableListOf<MutableList<String>>()
        while (at < lines.size) {
            val bullet = BULLET.matchEntire(line)
            val after = lines.getOrElse(at + 1) { "" }
            if (bullet != null && bullet.groupValues[1].length <= indent) {
                val isSame = bullet.groupValues[1].length == indent && bullet.groupValues[2].first().isDigit() == isOrdered
                if (!isSame) break
                items += mutableListOf(bullet.groupValues[3])
            } else if (line.isBlank()) {
                val goesOn = BULLET.matches(after) || (after.isNotBlank() && after.first().isWhitespace())
                if (!goesOn) break
                items.last() += ""
            } else if (!line.first().isWhitespace()) {
                break
            } else {
                items.last() += line.drop(line.take(indent + 2).takeWhile(Char::isWhitespace).length)
            }
            at += 1
        }
        val number = if (isOrdered) first.groupValues[2].dropLast(1).toIntOrNull() ?: 1 else null
        return Block.Listing(number, items.map { Blocks(it, depth + 1).read() })
    }

    private fun paragraph(): Block {
        val said = mutableListOf(line)
        at += 1
        while (at < lines.size && !endsParagraph()) {
            said += line
            at += 1
        }
        return Block.Paragraph(said.joinToString("\n") { it.trim() })
    }

    private fun endsParagraph() = line.isBlank() || FENCE.matches(line) || HEADING.matches(line) ||
        QUOTE.containsMatchIn(line) || BULLET.matches(line) || isTable()
}

private fun cells(row: String): List<String> =
    row.trim().removePrefix("|").removeSuffix("|").split(CELL_END).map { it.trim().replace("\\|", "|") }

enum class Tone { CODE, BOLD, ITALIC, STRUCK, LINK }

/** A stretch of text, with the address if it leads anywhere. */
data class Styled(val text: String, val tones: Set<Tone> = emptySet(), val address: String? = null)

/** What stands between two marks is limited, or text full of marks would take forever. */
private val INLINE = Regex(
    """(`+)([^`]|[^`][\s\S]{0,4000}?[^`])\1(?!`)""" +
        """|\*\*(?=\S)([\s\S]{1,2000}?)\*\*(?!\*)""" +
        """|~~(?=\S)([\s\S]{1,2000}?)~~""" +
        """|(?<![\w*])\*(?=[^\s*])([\s\S]{0,2000}?[^\s*])\*(?!\*)""" +
        """|(?<!\w)_(?=[^\s_])([\s\S]{0,2000}?[^\s_])_(?!\w)""" +
        """|\[([^\]\n]{1,1000})]\(([^)\s]{1,2000})\)""" +
        """|(https?://[^\s<>"'`)\]]{1,2000})""",
)

fun inline(text: String, tones: Set<Tone> = emptySet()): List<Styled> {
    val found = mutableListOf<Styled>()
    var from = 0
    for (match in INLINE.findAll(text)) {
        if (match.range.first > from) found += Styled(text.substring(from, match.range.first), tones)
        val (_, code, bold, struck, starred, slanted, label, target, bare) = match.destructured
        found += when {
            code.isNotEmpty() -> listOf(Styled(code, tones + Tone.CODE))
            bold.isNotEmpty() -> inline(bold, tones + Tone.BOLD)
            struck.isNotEmpty() -> inline(struck, tones + Tone.STRUCK)
            starred.isNotEmpty() -> inline(starred, tones + Tone.ITALIC)
            slanted.isNotEmpty() -> inline(slanted, tones + Tone.ITALIC)
            bare.isNotEmpty() -> listOf(Styled(bare, tones + Tone.LINK, bare))
            isWebAddress(target) -> listOf(Styled(label, tones + Tone.LINK, target))
            else -> listOf(Styled(label, tones))
        }
        from = match.range.last + 1
    }
    if (from < text.length) found += Styled(text.substring(from), tones)
    return found
}

private fun isWebAddress(text: String) = text.startsWith("https://") || text.startsWith("http://")
