package pm.l4.ukai.ui

import androidx.compose.animation.core.LinearEasing
import androidx.compose.animation.core.RepeatMode
import androidx.compose.animation.core.animateFloat
import androidx.compose.animation.core.infiniteRepeatable
import androidx.compose.animation.core.rememberInfiniteTransition
import androidx.compose.animation.core.tween
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.ColumnScope
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.RowScope
import androidx.compose.foundation.layout.defaultMinSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.itemsIndexed
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.BasicTextField
import androidx.compose.foundation.text.KeyboardActions
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.material3.BottomSheetDefaults
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.Icon
import androidx.compose.material3.ModalBottomSheet
import androidx.compose.material3.Text
import androidx.compose.material3.rememberModalBottomSheetState
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.State
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableLongStateOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.draw.drawBehind
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.geometry.Size
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.SolidColor
import androidx.compose.ui.graphics.StrokeCap
import androidx.compose.ui.graphics.drawscope.Stroke
import androidx.compose.ui.graphics.vector.ImageVector
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.heading
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.text.TextRange
import androidx.compose.ui.text.TextStyle
import androidx.compose.ui.text.input.TextFieldValue
import androidx.compose.ui.text.input.VisualTransformation
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.Dp
import androidx.compose.ui.unit.dp
import kotlinx.coroutines.delay
import net.ln4.ukai.core.Choice as Meant
import net.ln4.ukai.core.Thread
import net.ln4.ukai.core.ThreadState
import pm.l4.ukai.percent
import pm.l4.ukai.waits
import pm.l4.ukai.whole

val SIDE = 16.dp
val CARD = RoundedCornerShape(16.dp)
val BLOCK = RoundedCornerShape(12.dp)
private const val PULSE_MS = 1100
private const val CLOCK_MS = 15_000L
private const val FAINT = 0.45f

/** The time, for how long ago things are. */
@Composable
fun rememberNow(everyMs: Long = CLOCK_MS): State<Long> {
    val now = remember { mutableLongStateOf(System.currentTimeMillis()) }
    LaunchedEffect(everyMs) {
        while (true) {
            now.longValue = System.currentTimeMillis()
            delay(everyMs)
        }
    }
    return now
}

@Composable
fun pulse(): State<Float> = rememberInfiniteTransition(label = "pulse").animateFloat(
    initialValue = 1f,
    targetValue = 0.35f,
    animationSpec = infiniteRepeatable(tween(PULSE_MS, easing = LinearEasing), RepeatMode.Reverse),
    label = "pulse",
)

@Composable
fun Alive(size: Dp = 9.dp) {
    val color = Look.colors.alive
    val alpha = pulse()
    Canvas(Modifier.size(size)) { drawCircle(color.copy(alpha = alpha.value)) }
}

@Composable
fun Dot(color: Color, isFilled: Boolean, size: Dp = 9.dp) {
    Canvas(Modifier.size(size)) {
        val line = 1.5.dp.toPx()
        if (isFilled) drawCircle(color) else drawCircle(color, this.size.minDimension / 2 - line / 2, style = Stroke(line))
    }
}

/** Not a dot, as red alone would say little beside the pulse of what works. */
@Composable
private fun Cross(color: Color) {
    Canvas(Modifier.size(9.dp)) {
        val line = 2.dp.toPx()
        drawLine(color, Offset.Zero, Offset(size.width, size.height), line, StrokeCap.Round)
        drawLine(color, Offset(size.width, 0f), Offset(0f, size.height), line, StrokeCap.Round)
    }
}

/** What a thread does, at a glance. Rows say the same in words to screen readers. */
@Composable
fun Mark(thread: Thread) {
    val colors = Look.colors
    val state = thread.state
    when {
        !thread.isOnline -> Dot(colors.dim.copy(alpha = FAINT), isFilled = true)
        thread.waits -> Dot(colors.needs, isFilled = true)
        thread.isReadOnly || state is ThreadState.Failed -> Cross(colors.failed)
        state is ThreadState.Working -> Alive()
        state is ThreadState.Copying -> Progress(percent(state.bytes, state.total) / 100f)
        state is ThreadState.Idle && thread.jobs > 0UL -> Dot(colors.alive, isFilled = false)
        else -> Dot(colors.dim, isFilled = false)
    }
}

@Composable
private fun Progress(done: Float) {
    val (track, color) = Look.colors.line to Look.colors.alive
    Canvas(Modifier.size(11.dp)) {
        val line = 2.dp.toPx()
        val box = Size(size.width - line, size.height - line)
        val corner = Offset(line / 2, line / 2)
        drawArc(track, 0f, 360f, false, corner, box, style = Stroke(line))
        drawArc(color, -90f, 360f * done, false, corner, box, style = Stroke(line))
    }
}

enum class Kind { NEEDS, STRONG, PLAIN, QUIET, DANGER }

@Composable
fun Action(
    text: String,
    kind: Kind,
    modifier: Modifier = Modifier,
    enabled: Boolean = true,
    onClick: () -> Unit,
) {
    val colors = Look.colors
    val (fill, ink) = when (kind) {
        Kind.NEEDS -> colors.needsFill to colors.onNeedsFill
        Kind.STRONG -> colors.text to colors.background
        Kind.PLAIN -> colors.high to colors.text
        Kind.QUIET -> Color.Transparent to colors.text
        Kind.DANGER -> colors.failedTint to colors.failed
    }
    val shown = if (enabled) 1f else FAINT
    Box(
        modifier
            .clip(BLOCK)
            .background(fill.copy(alpha = fill.alpha * shown))
            .clickable(enabled, role = Role.Button, onClick = onClick)
            .defaultMinSize(minHeight = 50.dp)
            .padding(horizontal = 18.dp, vertical = 12.dp),
        contentAlignment = Alignment.Center,
    ) {
        Text(text, style = Look.action, color = ink.copy(alpha = shown), textAlign = TextAlign.Center)
    }
}

@Composable
fun IconAction(
    icon: ImageVector,
    description: String,
    modifier: Modifier = Modifier,
    tint: Color = Look.colors.text,
    fill: Color = Color.Transparent,
    enabled: Boolean = true,
    onClick: () -> Unit,
) {
    Box(
        modifier.size(48.dp).clip(CircleShape).clickable(enabled, role = Role.Button, onClick = onClick),
        contentAlignment = Alignment.Center,
    ) {
        Box(Modifier.size(40.dp).background(fill, CircleShape), contentAlignment = Alignment.Center) {
            Icon(icon, description, Modifier.size(22.dp), tint = tint)
        }
    }
}

@Composable
fun Chip(
    text: String,
    icon: ImageVector? = null,
    isOn: Boolean = false,
    enabled: Boolean = true,
    modifier: Modifier = Modifier,
    onClick: () -> Unit,
) {
    val colors = Look.colors
    val shape = RoundedCornerShape(10.dp)
    val ink = if (isOn) colors.background else colors.text
    // The part one can hit is taller than the part one sees.
    Box(modifier.clip(shape).clickable(enabled, role = Role.Button, onClick = onClick).padding(vertical = 6.dp)) {
        Row(
            Modifier
                .background(if (isOn) colors.text else Color.Transparent, shape)
                .border(1.dp, if (isOn) colors.text else colors.line, shape)
                .heightIn(min = 36.dp)
                .padding(horizontal = 12.dp, vertical = 7.dp),
            horizontalArrangement = Arrangement.spacedBy(7.dp),
            verticalAlignment = Alignment.CenterVertically,
        ) {
            icon?.let { Icon(it, null, Modifier.size(16.dp), tint = if (isOn) ink else colors.dim) }
            Text(text, style = Look.small, color = ink, maxLines = 1, overflow = TextOverflow.Ellipsis)
        }
    }
}

@Composable
fun Field(
    value: String,
    onValueChange: (String) -> Unit,
    hint: String,
    modifier: Modifier = Modifier,
    style: TextStyle = Look.body,
    singleLine: Boolean = false,
    options: KeyboardOptions = KeyboardOptions.Default,
    actions: KeyboardActions = KeyboardActions.Default,
    shown: VisualTransformation = VisualTransformation.None,
) {
    var typed by remember { mutableStateOf(TextFieldValue(value, TextRange(value.length))) }
    // Text that comes from elsewhere is gone on with at its end.
    if (typed.text != value) typed = TextFieldValue(value, TextRange(value.length))
    val type = { next: TextFieldValue ->
        typed = next
        if (next.text != value) onValueChange(next.text.whole())
    }
    Field(typed, type, hint, modifier, style, singleLine, options, actions, shown = shown)
}

@Composable
fun Field(
    value: TextFieldValue,
    onValueChange: (TextFieldValue) -> Unit,
    hint: String,
    modifier: Modifier = Modifier,
    style: TextStyle = Look.body,
    singleLine: Boolean = false,
    options: KeyboardOptions = KeyboardOptions.Default,
    actions: KeyboardActions = KeyboardActions.Default,
    readOnly: Boolean = false,
    shown: VisualTransformation = VisualTransformation.None,
) {
    val colors = Look.colors
    BasicTextField(
        value,
        onValueChange,
        // A screen reader takes it for all there is, so it must not stand in for what was typed.
        modifier.semantics { if (value.text.isEmpty()) contentDescription = hint },
        readOnly = readOnly,
        textStyle = style.copy(color = colors.text),
        cursorBrush = SolidColor(colors.needs),
        singleLine = singleLine,
        maxLines = if (singleLine) 1 else 8,
        keyboardOptions = options,
        keyboardActions = actions,
        visualTransformation = shown,
        decorationBox = { inner ->
            Box(
                Modifier
                    .border(1.dp, colors.line, BLOCK)
                    .background(colors.background, BLOCK)
                    .fillMaxWidth()
                    .defaultMinSize(minHeight = 48.dp)
                    .padding(horizontal = 14.dp, vertical = 11.dp),
                contentAlignment = Alignment.CenterStart,
            ) {
                if (value.text.isEmpty()) Text(hint, style = style, color = colors.dim)
                inner()
            }
        },
    )
}

@Composable
fun Heading(text: String, modifier: Modifier = Modifier, color: Color = Look.colors.dim) {
    Text(text, modifier.semantics { heading() }, style = Look.label, color = color)
}

@Composable
fun TopBar(title: @Composable ColumnScope.() -> Unit, back: (() -> Unit)?, actions: @Composable RowScope.() -> Unit = {}) {
    Row(
        Modifier.fillMaxWidth().heightIn(min = 60.dp).padding(start = if (back == null) SIDE - 4.dp else 4.dp, end = 4.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        back?.let { IconAction(Icons.back, "Back", onClick = it) }
        Column(Modifier.weight(1f).padding(start = 4.dp, top = 6.dp, bottom = 6.dp), content = title)
        actions()
    }
}

/** A line that tells of trouble, right under the bar. */
@Composable
fun Banner(text: String, isBad: Boolean = false, isLive: Boolean = false) {
    val colors = Look.colors
    Row(
        Modifier
            .fillMaxWidth()
            .background(if (isBad) colors.failedTint else colors.raised)
            .padding(horizontal = SIDE, vertical = 8.dp),
        horizontalArrangement = Arrangement.spacedBy(10.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        if (isLive) Alive(7.dp)
        Text(text, style = Look.small, color = if (isBad) colors.failed else colors.dim)
    }
}

@OptIn(ExperimentalMaterial3Api::class)
@Composable
fun Sheet(close: () -> Unit, content: @Composable ColumnScope.() -> Unit) {
    val colors = Look.colors
    ModalBottomSheet(
        onDismissRequest = close,
        sheetState = rememberModalBottomSheetState(skipPartiallyExpanded = true),
        shape = RoundedCornerShape(topStart = 22.dp, topEnd = 22.dp),
        containerColor = colors.raised,
        contentColor = colors.text,
        tonalElevation = 0.dp,
        scrimColor = Color.Black.copy(alpha = 0.6f),
        dragHandle = { BottomSheetDefaults.DragHandle(color = colors.line, width = 36.dp) },
        content = content,
    )
}

/** Asks before something that cannot be taken back, or takes long. */
@Composable
fun Confirm(title: String, text: List<String>, yes: String, isDanger: Boolean, close: () -> Unit, then: () -> Unit) {
    Sheet(close) {
        Column(Modifier.padding(horizontal = SIDE).padding(bottom = SIDE), verticalArrangement = Arrangement.spacedBy(12.dp)) {
            Text(title, Modifier.semantics { heading() }, style = Look.title)
            text.forEach { Text(it, color = Look.colors.dim) }
            Pair("Cancel", close, yes, if (isDanger) Kind.DANGER else Kind.STRONG) {
                close()
                then()
            }
        }
    }
}

/** Two buttons, the one that is meant under the right thumb. */
@Composable
fun Pair(
    no: String,
    onNo: () -> Unit,
    yes: String,
    kind: Kind,
    enabled: Boolean = true,
    canSayYes: Boolean = enabled,
    onYes: () -> Unit,
) {
    Row(Modifier.fillMaxWidth().padding(top = 4.dp), horizontalArrangement = Arrangement.spacedBy(10.dp)) {
        Action(no, Kind.PLAIN, Modifier.weight(1f), enabled, onNo)
        Action(yes, kind, Modifier.weight(1f), canSayYes, onYes)
    }
}

/** One of several things to pick. */
@Composable
fun Choice(
    title: String,
    detail: String? = null,
    isOn: Boolean = false,
    enabled: Boolean = true,
    icon: ImageVector? = null,
    color: Color = Look.colors.text,
    onClick: () -> Unit,
) {
    val colors = Look.colors
    Row(
        Modifier
            .fillMaxWidth()
            .clip(BLOCK)
            .clickable(enabled, role = Role.Button, onClick = onClick)
            .heightIn(min = 52.dp)
            .padding(horizontal = 12.dp, vertical = 8.dp),
        horizontalArrangement = Arrangement.spacedBy(12.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        icon?.let { Icon(it, null, Modifier.size(20.dp), tint = colors.dim) }
        Column(Modifier.weight(1f)) {
            Text(title, color = if (enabled) color else colors.dim)
            detail?.let { Text(it, style = Look.small, color = colors.dim) }
        }
        if (isOn) Icon(Icons.check, "Chosen", Modifier.size(20.dp), tint = colors.text)
    }
}

/** What may be meant by what is typed. */
@Composable
fun Choices(choices: List<Meant>, modifier: Modifier = Modifier, take: (Int) -> Unit) {
    LazyColumn(modifier.heightIn(max = 220.dp).padding(horizontal = 8.dp)) {
        itemsIndexed(choices) { index, choice -> Choice(choice.label, choice.detail.ifBlank { null }) { take(index) } }
    }
}

fun Modifier.topLine(color: Color): Modifier = drawBehind {
    drawLine(color, Offset.Zero, Offset(size.width, 0f), 1.dp.toPx())
}
