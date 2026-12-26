package pm.l4.ukai.ui

import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.horizontalScroll
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.defaultMinSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.imePadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.text.BasicTextField
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.focus.FocusRequester
import androidx.compose.ui.focus.focusRequester
import androidx.compose.ui.graphics.SolidColor
import androidx.compose.ui.platform.LocalSoftwareKeyboardController
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.text.input.KeyboardCapitalization
import androidx.compose.ui.unit.dp
import net.ln4.ukai.core.NewThreadAction
import net.ln4.ukai.core.Placement
import net.ln4.ukai.core.SourceAnswer
import net.ln4.ukai.core.StartQuestion
import pm.l4.ukai.NewThreadForm
import pm.l4.ukai.World
import pm.l4.ukai.ago
import pm.l4.ukai.machineName
import pm.l4.ukai.placementWords
import pm.l4.ukai.projectName
import pm.l4.ukai.size

private enum class Picking { PROJECT, MACHINE, MODEL }

private const val MANY_MODELS = 8

@Composable
fun NewThreadSheet(form: NewThreadForm, world: World, close: () -> Unit) {
    Sheet(close) {
        // What the machine asks takes the place of the form, and leads back to it.
        when (val question = form.shown.question) {
            is StartQuestion.Copy -> ConfirmCopy(question, form, world)
            is StartQuestion.ChooseSource -> ChooseSource(question, form, world)
            null -> Form(form, world)
        }
    }
}

@Composable
private fun Form(form: NewThreadForm, world: World) {
    val colors = Look.colors
    val focus = remember { FocusRequester() }
    val keyboard = LocalSoftwareKeyboardController.current
    var picking by remember { mutableStateOf<Picking?>(null) }
    val shown = form.shown
    LaunchedEffect(picking) {
        if (picking == null) {
            focus.requestFocus()
            keyboard?.show()
        } else {
            keyboard?.hide()
        }
    }
    Column(Modifier.fillMaxWidth().imePadding().padding(bottom = 12.dp)) {
        BasicTextField(
            form.writing.value,
            form.writing::type,
            Modifier.fillMaxWidth().focusRequester(focus).semantics { if (form.writing.value.text.isEmpty()) contentDescription = HINT },
            textStyle = Look.body.copy(color = colors.text, fontSize = Look.title.fontSize),
            cursorBrush = SolidColor(colors.needs),
            maxLines = 8,
            keyboardOptions = KeyboardOptions(capitalization = KeyboardCapitalization.Sentences),
            decorationBox = { inner ->
                Box(Modifier.defaultMinSize(minHeight = 92.dp).padding(horizontal = 20.dp, vertical = 4.dp)) {
                    if (form.writing.value.text.isEmpty()) Text(HINT, style = Look.body.copy(fontSize = Look.title.fontSize), color = colors.dim)
                    inner()
                }
            },
        )
        shown.problem?.let { Text(it, Modifier.padding(horizontal = 20.dp, vertical = 6.dp), style = Look.small, color = colors.failed) }
        shown.warnings.forEach { Text(it, Modifier.padding(horizontal = 20.dp, vertical = 6.dp), style = Look.small, color = colors.needs) }
        if (shown.choices.isNotEmpty()) {
            Choices(shown.choices) { form.act(NewThreadAction.Take(it.toUInt())) }
        } else {
            Chips(form, world, picking) { picking = if (picking == it) null else it }
            picking?.let { Picker(it, form, world) { picking = null } }
        }
        Row(Modifier.fillMaxWidth().padding(horizontal = SIDE), horizontalArrangement = Arrangement.End) {
            Action(if (shown.isStarting) "Starting…" else "Start", Kind.STRONG, enabled = form.canStart) { form.act(NewThreadAction.Start) }
        }
    }
}

private const val HINT = "What should be done?"

@Composable
private fun Chips(form: NewThreadForm, world: World, picking: Picking?, tap: (Picking) -> Unit) {
    val shown = form.shown
    Row(
        Modifier.fillMaxWidth().horizontalScroll(rememberScrollState()).padding(horizontal = SIDE, vertical = 4.dp),
        horizontalArrangement = Arrangement.spacedBy(8.dp),
    ) {
        Chip(world.projectName(shown.project) ?: "No project", Icons.folder, picking == Picking.PROJECT) { tap(Picking.PROJECT) }
        val price = form.placement?.let(::placementWords)
        val machine = shown.machine?.let { listOfNotNull(world.machineName(it), price).joinToString(" · ") } ?: "…"
        Chip(machine, Icons.machine, picking == Picking.MACHINE, enabled = shown.machine != null) { tap(Picking.MACHINE) }
        Chip(shown.model?.substringAfter('/') ?: "Default model", Icons.model, picking == Picking.MODEL, enabled = shown.machine != null) { tap(Picking.MODEL) }
    }
}

@Composable
private fun Picker(picking: Picking, form: NewThreadForm, world: World, done: () -> Unit) {
    val shown = form.shown
    var wanted by remember { mutableStateOf("") }
    LaunchedEffect(picking) { if (picking == Picking.MODEL) form.act(NewThreadAction.Models(refresh = false)) }
    val models = shown.models
    if (picking == Picking.MODEL && models != null && models.size > MANY_MODELS) {
        Field(wanted, { wanted = it }, "Find a model", Modifier.padding(horizontal = SIDE, vertical = 4.dp), singleLine = true)
    }
    LazyColumn(Modifier.heightIn(max = 340.dp).padding(horizontal = 8.dp)) {
        when (picking) {
            Picking.PROJECT -> {
                items(world.projects, key = { it.id }) {
                    val place = "${world.machineName(it.machine)}: ${it.path}"
                    Choice(it.name, place, it.id == shown.project) { form.act(NewThreadAction.Project(it.id)).also { done() } }
                }
                item { Choice("No project", "an empty folder of its own", shown.project == null) { form.act(NewThreadAction.Project(null)).also { done() } } }
            }
            Picking.MACHINE -> items(shown.machines, key = { it.machine }) {
                val price = placementWords(it.placement) ?: if (it.placement is Placement.Primary) "the project is here" else null
                Choice(it.name, price, it.machine == shown.machine, enabled = it.placement !is Placement.Offline) {
                    form.act(NewThreadAction.Machine(it.machine))
                    done()
                }
            }
            Picking.MODEL -> {
                item { Choice("Default model", "what the machine is set to", shown.model == null) { form.act(NewThreadAction.Model(null)).also { done() } } }
                if (models == null && shown.problem == null) item { Note("Asking the machine for its models…") }
                items(models.orEmpty().filter { it.id.contains(wanted.trim(), ignoreCase = true) }, key = { it.id }) {
                    Choice(it.id.substringAfter('/'), it.provider, it.id == shown.model) { form.act(NewThreadAction.Model(it.id)).also { done() } }
                }
                if (models != null) item { Action("Ask the providers again", Kind.QUIET, Modifier.fillMaxWidth()) { form.act(NewThreadAction.Models(refresh = true)) } }
            }
        }
    }
}

@Composable
private fun Note(text: String) {
    Text(text, Modifier.padding(horizontal = 12.dp, vertical = 14.dp), style = Look.small, color = Look.colors.dim)
}

@Composable
private fun ConfirmCopy(plan: StartQuestion.Copy, form: NewThreadForm, world: World) {
    val colors = Look.colors
    Column(Modifier.padding(horizontal = SIDE).padding(bottom = SIDE), verticalArrangement = Arrangement.spacedBy(12.dp)) {
        Text("Copy the project first?", style = Look.title)
        Column(Modifier.fillMaxWidth().background(colors.background, BLOCK).border(1.dp, colors.line, BLOCK).padding(14.dp)) {
            Text(size(plan.bytes), style = Look.screenTitle)
            Text("${plan.files} files from ${world.machineName(plan.from)}", style = Look.small, color = colors.dim)
        }
        plan.warnings.forEach { Text(it, style = Look.small, color = colors.needs) }
        plan.question?.let { Text(it) }
        Pair("Back", { form.answer(SourceAnswer.No) }, "Copy and start", Kind.STRONG) { form.answer(SourceAnswer.Copy) }
    }
}

@Composable
private fun ChooseSource(asked: StartQuestion.ChooseSource, form: NewThreadForm, world: World) {
    val now by rememberNow()
    Column(Modifier.padding(bottom = SIDE), verticalArrangement = Arrangement.spacedBy(12.dp)) {
        Text("Copy from another copy?", Modifier.padding(horizontal = SIDE), style = Look.title)
        Text("${asked.reason}. A copy may be older, or differ.", Modifier.padding(horizontal = SIDE), color = Look.colors.dim)
        Column(Modifier.padding(horizontal = 4.dp)) {
            asked.copies.forEach {
                Choice(world.machineName(it.machine), "copied ${ago(it.copiedAt, now)}", icon = Icons.machine) {
                    form.answer(SourceAnswer.From(it.machine))
                }
            }
        }
        Row(Modifier.padding(horizontal = SIDE), verticalAlignment = Alignment.CenterVertically) {
            Action("Back", Kind.PLAIN, Modifier.fillMaxWidth()) { form.answer(SourceAnswer.No) }
        }
    }
}
