package pm.l4.ukai

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

class MarkdownTest {
    @Test
    fun a_fence_that_is_still_open_is_code_already() {
        assertEquals(
            listOf(Block.Paragraph("So:"), Block.Code("let a = 1;\n# no heading")),
            blocks("So:\n```rust\nlet a = 1;\n# no heading"),
        )
    }

    @Test
    fun lists_hold_what_is_indented_under_them() {
        val list = blocks("2. one\n   more\n   - inner\n3. two\n\nafter").first() as Block.Listing
        assertEquals(2, list.first)
        assertEquals(Block.Paragraph("one\nmore"), list.items[0][0])
        assertEquals(Block.Listing(null, listOf(listOf(Block.Paragraph("inner")))), list.items[0][1])
        assertEquals(listOf(Block.Paragraph("two")), list.items[1])
    }

    @Test
    fun rows_of_a_table_get_as_many_cells_as_the_widest() {
        assertEquals(
            listOf(Block.Table(listOf(listOf("a", "b"), listOf("1", ""), listOf("x|y", "2")))),
            blocks("| a | b |\n|---|---|\n| 1 |\n| x\\|y | 2 |"),
        )
    }

    @Test
    fun a_table_of_empty_cells_stays_text() {
        val rows = listOf("|".repeat(1_000), "|---|") + List(1_000) { "|" }
        assertEquals(listOf(Block.Code(rows.joinToString("\n"))), blocks(rows.joinToString("\n")))
    }

    @Test
    fun marks_nest_and_code_keeps_them() {
        assertEquals(
            listOf(
                Styled("a ", setOf(Tone.BOLD)),
                Styled("b", setOf(Tone.BOLD, Tone.ITALIC)),
                Styled(" "),
                Styled("**c**", setOf(Tone.CODE)),
                Styled(" snake_case_name"),
            ),
            inline("**a *b*** `**c**` snake_case_name"),
        )
    }

    @Test
    fun only_web_addresses_become_links() {
        assertNull(inline("[x](javascript:alert)").single().address)
        assertEquals("https://a.b/c", inline("[x](https://a.b/c)").single().address)
    }
}
