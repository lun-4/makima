package pm.l4.ukai.ui

import android.content.ClipData
import android.content.ClipboardManager
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.horizontalScroll
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.IntrinsicSize
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.layout.widthIn
import androidx.compose.foundation.rememberScrollState
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.drawBehind
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.semantics.heading
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.text.AnnotatedString
import androidx.compose.ui.text.LinkAnnotation
import androidx.compose.ui.text.SpanStyle
import androidx.compose.ui.text.TextStyle
import androidx.compose.ui.text.buildAnnotatedString
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontStyle
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextDecoration
import androidx.compose.ui.text.withLink
import androidx.compose.ui.text.withStyle
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.em
import androidx.compose.ui.unit.sp
import pm.l4.ukai.Block
import pm.l4.ukai.Tone
import pm.l4.ukai.blocks
import pm.l4.ukai.inline

@Composable
fun Markdown(text: String, modifier: Modifier = Modifier) {
    val read = remember(text) { blocks(text) }
    Column(modifier, verticalArrangement = Arrangement.spacedBy(12.dp)) { read.forEach { BlockView(it) } }
}

@Composable
private fun BlockView(block: Block) {
    val colors = Look.colors
    when (block) {
        is Block.Paragraph -> Text(styled(block.text))
        is Block.Heading -> Text(
            styled(block.text),
            Modifier.padding(top = 6.dp).semantics { heading() },
            style = Look.body.copy(fontSize = if (block.level <= 2) 19.sp else 17.sp, fontWeight = FontWeight.SemiBold),
        )
        is Block.Code -> CodeBlock(block.text)
        is Block.Quote -> Column(
            Modifier
                .drawBehind { drawLine(colors.line, Offset.Zero, Offset(0f, size.height), 3.dp.toPx()) }
                .padding(start = 14.dp),
            verticalArrangement = Arrangement.spacedBy(8.dp),
        ) { block.blocks.forEach { BlockView(it) } }
        is Block.Listing -> Column(verticalArrangement = Arrangement.spacedBy(6.dp)) {
            block.items.forEachIndexed { index, item ->
                Row {
                    Text(block.first?.let { "${it + index}." } ?: "•", Modifier.widthIn(min = 20.dp).padding(end = 6.dp), color = colors.dim)
                    Column(Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(6.dp)) { item.forEach { BlockView(it) } }
                }
            }
        }
        is Block.Table -> TableView(block.rows)
        Block.Rule -> HorizontalDivider(Modifier.padding(vertical = 4.dp), color = colors.line)
    }
}

/** Each column is as wide as its widest cell. What does not fit is reached by scrolling. */
@Composable
private fun TableView(rows: List<List<String>>) {
    val colors = Look.colors
    Row(Modifier.horizontalScroll(rememberScrollState()).border(1.dp, colors.line, BLOCK).height(IntrinsicSize.Min)) {
        rows.first().indices.forEach { column ->
            Column(Modifier.width(IntrinsicSize.Max)) {
                rows.forEachIndexed { index, row ->
                    if (index > 0) HorizontalDivider(color = colors.line)
                    Text(
                        styled(row[column]),
                        Modifier.padding(horizontal = 12.dp, vertical = 7.dp),
                        style = Look.small,
                        fontWeight = if (index == 0) FontWeight.SemiBold else null,
                        softWrap = false,
                    )
                }
            }
        }
    }
}

@Composable
fun CodeBlock(text: String) {
    val colors = Look.colors
    val context = LocalContext.current
    var isCopied by remember(text) { mutableStateOf(false) }
    Box(Modifier.fillMaxWidth().background(colors.raised, BLOCK).border(1.dp, colors.line, BLOCK)) {
        Text(
            text,
            Modifier.horizontalScroll(rememberScrollState()).padding(start = 14.dp, end = 52.dp, top = 12.dp, bottom = 12.dp),
            style = Look.mono,
            softWrap = false,
        )
        IconAction(
            if (isCopied) Icons.check else Icons.copy,
            if (isCopied) "Copied" else "Copy",
            Modifier.align(Alignment.TopEnd),
            tint = colors.dim,
            fill = colors.raised,
        ) {
            context.getSystemService(ClipboardManager::class.java).setPrimaryClip(ClipData.newPlainText("code", text))
            isCopied = true
        }
    }
}

@Composable
private fun styled(text: String): AnnotatedString {
    val colors = Look.colors
    return remember(text, colors) {
        buildAnnotatedString {
            inline(text).forEach { part ->
                val style = part.tones.fold(SpanStyle()) { style, tone ->
                    style.merge(
                        when (tone) {
                            Tone.CODE -> SpanStyle(fontFamily = FontFamily.Monospace, fontSize = 0.88.em, background = colors.high)
                            Tone.BOLD -> SpanStyle(fontWeight = FontWeight.SemiBold)
                            Tone.ITALIC -> SpanStyle(fontStyle = FontStyle.Italic)
                            Tone.STRUCK -> SpanStyle(textDecoration = TextDecoration.LineThrough)
                            Tone.LINK -> SpanStyle(color = colors.link, textDecoration = TextDecoration.Underline)
                        },
                    )
                }
                val add = { withStyle(style) { append(part.text) } }
                part.address?.let { withLink(LinkAnnotation.Url(it)) { add() } } ?: add()
            }
        }
    }
}

/** Long output, of which only the beginning is laid out until the user wants all of it. */
@Composable
fun Output(text: String, style: TextStyle = Look.mono) {
    val lines = remember(text) { text.trimEnd().lines() }
    var shown by remember(text) { mutableStateOf(FIRST_LINES) }
    Column {
        Text(
            lines.take(shown).joinToString("\n"),
            Modifier.horizontalScroll(rememberScrollState()),
            style = style,
            softWrap = false,
        )
        if (lines.size > shown) {
            Action("${lines.size - shown} more lines", Kind.QUIET, Modifier.fillMaxWidth()) { shown += MORE_LINES }
        }
    }
}

private const val FIRST_LINES = 60
private const val MORE_LINES = 600
