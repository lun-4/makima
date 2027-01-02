package pm.l4.ukai.ui

import androidx.compose.animation.AnimatedVisibility
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.selection.selectable
import androidx.compose.foundation.selection.toggleable
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.KeyboardActions
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.Icon
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.key
import androidx.compose.runtime.mutableStateListOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.draw.drawBehind
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.semantics.LiveRegionMode
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.semantics.liveRegion
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.text.SpanStyle
import androidx.compose.ui.text.buildAnnotatedString
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.input.ImeAction
import androidx.compose.ui.text.withStyle
import androidx.compose.ui.unit.Dp
import androidx.compose.ui.unit.dp
import net.ln4.ukai.core.Answers
import net.ln4.ukai.core.Ask
import net.ln4.ukai.core.PermissionChoice
import net.ln4.ukai.core.Question
import pm.l4.ukai.OpenThread
import pm.l4.ukai.key

/** The machine widens the rule, and does not say to what. */
private const val WIDER = "These also count for what is alike: after \"git log\", for every git command."

private val LONGER = listOf(
    PermissionChoice.AllowSession to "Allow in this thread",
    PermissionChoice.AllowProject to "Always allow in this project",
    PermissionChoice.AllowAlways to "Always allow",
    PermissionChoice.DenyProject to "Never allow in this project",
    PermissionChoice.DenyAlways to "Never allow",
)

/** The oldest ask. The buttons stay in sight whatever its length is. */
@Composable
fun AskPanel(ask: Ask, more: Int, thread: OpenThread, tallest: Dp, modifier: Modifier = Modifier) {
    key(ask.key) {
        val listens = thread.answers == Answers.TAKEN
        Column(
            modifier.padding(horizontal = SIDE).semantics { liveRegion = LiveRegionMode.Polite },
            verticalArrangement = Arrangement.spacedBy(12.dp),
        ) {
            if (more > 0) Text("$more more after this", style = Look.label, color = Look.colors.dim)
            when (ask) {
                is Ask.Permission -> Permission(ask, tallest, listens) { thread.answer(ask, it) }
                is Ask.Question -> Questions(ask, tallest, listens) { answers, feedback -> thread.answer(ask, answers, feedback) }
                is Ask.Other -> {
                    Text(ask.text)
                    Pair("Stop", { thread.cancel(ask) }, "Try again", Kind.NEEDS, listens) { thread.answer(ask) }
                }
            }
        }
    }
}

/** One bar for each line, so that the rest of a long one does not pass for the next. */
@Composable
private fun Lines(scope: String) {
    val color = Look.colors.dim
    Column(verticalArrangement = Arrangement.spacedBy(4.dp)) {
        scope.split('\n').forEach { line ->
            Text(
                line,
                Modifier
                    .fillMaxWidth()
                    .drawBehind { drawLine(color, Offset.Zero, Offset(0f, size.height), 2.dp.toPx()) }
                    .padding(start = 10.dp),
                style = Look.mono,
            )
        }
    }
}

@Composable
private fun Permission(ask: Ask.Permission, tallest: Dp, listens: Boolean, answer: (PermissionChoice) -> Unit) {
    val colors = Look.colors
    var isUnfolded by remember { mutableStateOf(false) }
    var guidance by remember { mutableStateOf("") }
    val scroll = rememberScrollState()
    // Its largest value until it was measured.
    val hasMore = scroll.canScrollForward && scroll.maxValue < Int.MAX_VALUE
    val deny = { answer(PermissionChoice.Deny) }
    val guide = { if (listens && guidance.isNotBlank()) answer(PermissionChoice.DenyWithGuidance(guidance.trim())) }
    Text(
        buildAnnotatedString {
            withStyle(SpanStyle(fontWeight = FontWeight.SemiBold)) { append(ask.tool) }
            append(" wants to run")
            ask.from?.let { append(" for $it") }
        },
    )
    // Wrapped and never cut: nobody should allow what they cannot see.
    Column(
        Modifier
            .fillMaxWidth()
            .background(colors.background, BLOCK)
            .border(1.dp, colors.line, BLOCK)
            .heightIn(max = tallest)
            .verticalScroll(scroll)
            .padding(14.dp),
        verticalArrangement = Arrangement.spacedBy(12.dp),
    ) {
        ask.scopes.forEach { Lines(it) }
    }
    if (hasMore) Text("More below", style = Look.label, color = colors.dim)
    AnimatedVisibility(isUnfolded) {
        Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
            Text(WIDER, style = Look.small, color = colors.dim)
            LONGER.filter { it.first in ask.choices }.forEach { (choice, label) ->
                Action(label, Kind.PLAIN, Modifier.fillMaxWidth(), listens) { answer(choice) }
            }
            Row(verticalAlignment = Alignment.CenterVertically) {
                Field(
                    guidance,
                    { guidance = it },
                    "Deny, and say what to do instead",
                    Modifier.weight(1f),
                    options = KeyboardOptions(imeAction = ImeAction.Send),
                    actions = KeyboardActions { guide() },
                )
                if (guidance.isNotBlank()) IconAction(Icons.up, "Deny and send this", onClick = guide)
            }
        }
    }
    Pair("Deny", deny, "Allow", Kind.NEEDS, listens) { answer(PermissionChoice.AllowOnce) }
    // It stays, or a second tap on it would land on one of the two above.
    Action(if (isUnfolded) "Fewer choices" else "More choices", Kind.QUIET, Modifier.fillMaxWidth()) { isUnfolded = !isUnfolded }
}

@Composable
private fun Questions(ask: Ask.Question, tallest: Dp, listens: Boolean, send: (List<List<String>>?, String?) -> Unit) {
    val questions = ask.questions
    // As on the Review tab of makima: only where the answers are looked over before they are sent.
    val hasReview = questions.size > 1 || questions.firstOrNull()?.takesMany == true
    var feedback by remember { mutableStateOf("") }
    val answer = { answers: List<List<String>>? -> send(answers, feedback.takeIf { hasReview }) }
    val chosen = remember { mutableStateListOf(*Array(questions.size) { emptyList<String>() }) }
    val own = remember { mutableStateListOf(*Array(questions.size) { "" }) }
    val answers = questions.indices.map { chosen[it] + listOf(own[it].trim()).filter(String::isNotEmpty) }
    val isWhole = answers.isNotEmpty() && answers.all { it.isNotEmpty() }
    // One question with one answer needs no second tap.
    val isQuick = questions.size == 1 && !questions.first().takesMany
    Column(
        Modifier.heightIn(max = tallest * 1.5f).verticalScroll(rememberScrollState()),
        verticalArrangement = Arrangement.spacedBy(20.dp),
    ) {
        if (questions.isEmpty()) Text("This question cannot be shown here.")
        questions.forEachIndexed { index, question ->
            Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                Markdown(question.text, Modifier.padding(bottom = 4.dp))
                question.options.forEach { option ->
                    val isOn = option.label in chosen[index]
                    Option(option.label, option.description, isOn, question.takesMany, listens) {
                        chosen[index] = toggled(question, chosen[index], option.label)
                        if (!question.takesMany) own[index] = ""
                        if (isQuick) answer(listOf(listOf(option.label)))
                    }
                }
                Field(
                    own[index],
                    {
                        own[index] = it
                        if (!question.takesMany && it.isNotEmpty()) chosen[index] = emptyList()
                    },
                    if (question.options.isEmpty()) "Your answer" else "Something else",
                )
            }
        }
        if (hasReview) Field(feedback, { feedback = it }, "Feedback for the model (optional)")
    }
    if (isQuick && !isWhole) {
        Action("Dismiss", Kind.QUIET, Modifier.fillMaxWidth(), listens) { answer(null) }
    } else {
        Pair("Dismiss", { answer(null) }, "Answer", Kind.NEEDS, listens, listens && isWhole) { answer(answers) }
    }
}

private fun toggled(question: Question, before: List<String>, label: String): List<String> = when {
    !question.takesMany -> listOf(label)
    label in before -> before - label
    else -> before + label
}

@Composable
internal fun Option(label: String, detail: String?, isOn: Boolean, many: Boolean, enabled: Boolean, tap: () -> Unit) {
    val colors = Look.colors
    val picks = if (many) {
        Modifier.toggleable(isOn, enabled, Role.Checkbox) { tap() }
    } else {
        Modifier.selectable(isOn, enabled, Role.RadioButton, onClick = tap)
    }
    Row(
        Modifier
            .fillMaxWidth()
            .clip(BLOCK)
            .background(if (isOn) colors.needsTint else colors.background)
            .border(1.dp, if (isOn) colors.needs else colors.line, BLOCK)
            .then(picks)
            .heightIn(min = 52.dp)
            .padding(horizontal = 14.dp, vertical = 10.dp),
        horizontalArrangement = Arrangement.spacedBy(12.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        if (many) Tick(isOn)
        Column(Modifier.weight(1f)) {
            Text(label, fontWeight = FontWeight.Medium)
            detail?.let { Text(it, style = Look.small, color = colors.dim) }
        }
    }
}

@Composable
private fun Tick(isOn: Boolean) {
    val colors = Look.colors
    val shape = RoundedCornerShape(5.dp)
    Row(
        Modifier
            .size(20.dp)
            .background(if (isOn) colors.needsFill else colors.background, shape)
            .border(1.5.dp, if (isOn) colors.needsFill else colors.dim, shape),
    ) { if (isOn) Icon(Icons.check, null, tint = colors.onNeedsFill) }
}
