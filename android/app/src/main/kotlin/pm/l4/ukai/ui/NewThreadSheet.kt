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
import net.ln4.ukai.core.Placement
import net.ln4.ukai.core.Started
import net.ln4.ukai.core.World
import pm.l4.ukai.Mention
import pm.l4.ukai.NewThreadForm
import pm.l4.ukai.age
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
        when (val question = form.question) {
            is Started.ConfirmCopy -> ConfirmCopy(question, form, world)
            is Started.ChooseSource -> ChooseSource(question, form, world)
            else -> Form(form, world)
        }
    }
}

@Composable
private fun Form(form: NewThreadForm, world: World) {
    val colors = Look.colors
    val focus = remember { FocusRequester() }
    val keyboard = LocalSoftwareKeyboardController.current
    var picking by remember { mutableStateOf<Picking?>(null) }
    val mentions = form.mentions(world)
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
            form.input,
            form::type,
            Modifier.fillMaxWidth().focusRequester(focus).semantics { contentDescription = HINT },
            textStyle = Look.body.copy(color = colors.text, fontSize = Look.title.fontSize),
            cursorBrush = SolidColor(colors.needs),
            maxLines = 8,
            keyboardOptions = KeyboardOptions(capitalization = KeyboardCapitalization.Sentences),
            decorationBox = { inner ->
                Box(Modifier.defaultMinSize(minHeight = 92.dp).padding(horizontal = 20.dp, vertical = 4.dp)) {
                    if (form.input.text.isEmpty()) Text(HINT, style = Look.body.copy(fontSize = Look.title.fontSize), color = colors.dim)
                    inner()
                }
            },
        )
        form.problem?.let { Text(it, Modifier.padding(horizontal = 20.dp, vertical = 6.dp), style = Look.small, color = colors.failed) }
        form.route?.warning?.let { Text(it, Modifier.padding(horizontal = 20.dp, vertical = 6.dp), style = Look.small, color = colors.needs) }
        if (mentions.isNotEmpty()) {
            Mentions(mentions, form)
        } else {
            Chips(form, world, picking) { picking = if (picking == it) null else it }
            picking?.let { Picker(it, form, world) { picking = null } }
        }
        Row(Modifier.fillMaxWidth().padding(horizontal = SIDE), horizontalArrangement = Arrangement.End) {
            Action(if (form.isStarting) "Starting…" else "Start", Kind.STRONG, enabled = form.canStart, onClick = form::start)
        }
    }
}

private const val HINT = "What should be done?"

@Composable
private fun Chips(form: NewThreadForm, world: World, picking: Picking?, tap: (Picking) -> Unit) {
    val route = form.route
    Row(
        Modifier.fillMaxWidth().horizontalScroll(rememberScrollState()).padding(horizontal = SIDE, vertical = 4.dp),
        horizontalArrangement = Arrangement.spacedBy(8.dp),
    ) {
        Chip(world.projectName(route?.project) ?: "No project", Icons.folder, picking == Picking.PROJECT) { tap(Picking.PROJECT) }
        val price = route?.let { placementWords(it.place, form.plan?.bytes) }
        val machine = route?.let { listOfNotNull(world.machineName(it.machine), price).joinToString(" · ") } ?: "…"
        Chip(machine, Icons.machine, picking == Picking.MACHINE, enabled = route != null) { tap(Picking.MACHINE) }
        Chip(form.model?.substringAfter('/') ?: "Default model", Icons.model, picking == Picking.MODEL, enabled = route != null) { tap(Picking.MODEL) }
    }
}

@Composable
private fun Mentions(mentions: List<Mention>, form: NewThreadForm) {
    LazyColumn(Modifier.heightIn(max = 220.dp).padding(horizontal = 8.dp)) {
        items(mentions, key = { it.id }) { mention ->
            when (mention) {
                is Mention.OfProject -> Choice(mention.name, icon = Icons.folder) { form.take(mention) }
                is Mention.OfMachine -> Choice(
                    mention.name,
                    if (mention.online) null else "offline",
                    icon = Icons.machine,
                    enabled = mention.online,
                ) { form.take(mention) }
            }
        }
    }
}

@Composable
private fun Picker(picking: Picking, form: NewThreadForm, world: World, done: () -> Unit) {
    val route = form.route
    var wanted by remember { mutableStateOf("") }
    LaunchedEffect(picking) { if (picking == Picking.MODEL) form.loadModels() }
    val models = form.models
    if (picking == Picking.MODEL && models != null && models.size > MANY_MODELS) {
        Field(wanted, { wanted = it }, "Find a model", Modifier.padding(horizontal = SIDE, vertical = 4.dp), singleLine = true)
    }
    LazyColumn(Modifier.heightIn(max = 340.dp).padding(horizontal = 8.dp)) {
        when (picking) {
            Picking.PROJECT -> {
                items(world.projects, key = { it.id }) {
                    val place = "${world.machineName(it.machine)}: ${it.path}"
                    Choice(it.name, place, it.id == route?.project) { form.choose(project = it.id).also { done() } }
                }
                item { Choice("No project", "an empty folder of its own", route?.project == null) { form.choose(project = null).also { done() } } }
            }
            Picking.MACHINE -> items(route?.machines.orEmpty(), key = { it.machine }) {
                val price = placementWords(it.place, form.plan?.bytes) ?: if (it.place == Placement.PRIMARY) "the project is here" else null
                Choice(it.name, price, it.machine == route?.machine, enabled = it.place != Placement.OFFLINE) {
                    form.choose(machine = it.machine)
                    done()
                }
            }
            Picking.MODEL -> {
                item { Choice("Default model", "what the machine is set to", form.model == null) { form.model = null; done() } }
                if (models == null && form.problem == null) item { Note("Asking the machine for its models…") }
                items(models.orEmpty().filter { it.id.contains(wanted.trim(), ignoreCase = true) }, key = { it.id }) {
                    Choice(it.id.substringAfter('/'), it.provider, it.id == form.model) { form.model = it.id; done() }
                }
                if (models != null) item { Action("Ask the providers again", Kind.QUIET, Modifier.fillMaxWidth()) { form.loadModels(refresh = true) } }
            }
        }
    }
}

@Composable
private fun Note(text: String) {
    Text(text, Modifier.padding(horizontal = 12.dp, vertical = 14.dp), style = Look.small, color = Look.colors.dim)
}

@Composable
private fun ConfirmCopy(asked: Started.ConfirmCopy, form: NewThreadForm, world: World) {
    val plan = asked.plan
    val colors = Look.colors
    Column(Modifier.padding(horizontal = SIDE).padding(bottom = SIDE), verticalArrangement = Arrangement.spacedBy(12.dp)) {
        Text("Copy the project first?", style = Look.title)
        Column(Modifier.fillMaxWidth().background(colors.background, BLOCK).border(1.dp, colors.line, BLOCK).padding(14.dp)) {
            Text(size(plan.bytes), style = Look.screenTitle)
            Text("${plan.files} files from ${world.machineName(plan.from)}", style = Look.small, color = colors.dim)
        }
        plan.warnings.forEach { Text(it, style = Look.small, color = colors.needs) }
        plan.question?.let { Text(it) }
        Pair("Back", { form.question = null }, "Copy and start", Kind.STRONG) { form.start(asked.next.copy(confirmed = true)) }
    }
}

@Composable
private fun ChooseSource(asked: Started.ChooseSource, form: NewThreadForm, world: World) {
    val now by rememberNow()
    Column(Modifier.padding(bottom = SIDE), verticalArrangement = Arrangement.spacedBy(12.dp)) {
        Text("Copy from another copy?", Modifier.padding(horizontal = SIDE), style = Look.title)
        Text("${asked.reason}. A copy may be older, or differ.", Modifier.padding(horizontal = SIDE), color = Look.colors.dim)
        Column(Modifier.padding(horizontal = 4.dp)) {
            asked.copies.forEach {
                Choice(world.machineName(it.machine), "copied ${age(it.copiedAtMs, now)} ago", icon = Icons.machine) {
                    form.start(asked.next.copy(copyFrom = it.machine))
                }
            }
        }
        Row(Modifier.padding(horizontal = SIDE), verticalAlignment = Alignment.CenterVertically) {
            Action("Back", Kind.PLAIN, Modifier.fillMaxWidth()) { form.question = null }
        }
    }
}
