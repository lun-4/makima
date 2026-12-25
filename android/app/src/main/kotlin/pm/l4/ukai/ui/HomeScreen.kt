package pm.l4.ukai.ui

import androidx.compose.foundation.ExperimentalFoundationApi
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.combinedClickable
import androidx.compose.foundation.horizontalScroll
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.navigationBarsPadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.statusBarsPadding
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.LazyListState
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.rememberScrollState
import androidx.compose.material3.Icon
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.semantics.stateDescription
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import kotlinx.coroutines.delay
import net.ln4.ukai.core.Contact
import net.ln4.ukai.core.Thread
import net.ln4.ukai.core.ThreadState
import pm.l4.ukai.Client
import pm.l4.ukai.World
import pm.l4.ukai.age
import pm.l4.ukai.lostWords
import pm.l4.ukai.machineName
import pm.l4.ukai.placeOf
import pm.l4.ukai.shownTitle
import pm.l4.ukai.span
import pm.l4.ukai.stateWords
import pm.l4.ukai.trouble
import pm.l4.ukai.waits
import pm.l4.ukai.workMachines

/** Connecting mostly takes less, and then there is nothing to say. */
private const val PATIENCE_MS = 1500L

class HomeActions(
    val open: (String) -> Unit,
    val answer: (String) -> Unit,
    val new: () -> Unit,
    val machines: () -> Unit,
    val hold: (Thread) -> Unit,
)

@Composable
fun HomeScreen(client: Client, list: LazyListState, actions: HomeActions) {
    val world = client.world
    val now by rememberNow()
    var project by rememberSaveable { mutableStateOf<String?>(null) }
    var machine by rememberSaveable { mutableStateOf<String?>(null) }
    Column(Modifier.fillMaxSize().background(Look.colors.background).statusBarsPadding()) {
        TopBar({ Text("Threads", style = Look.screenTitle) }, back = null) {
            IconAction(Icons.machine, "Machines", onClick = actions.machines)
        }
        ContactLine(client)
        world?.warning?.let { Banner(it, isBad = true) }
        if (world == null) {
            Box(Modifier.weight(1f))
        } else {
            val waiting = world.threads.filter { it.waits }
            val others = world.threads.filter { thread ->
                !thread.waits && (project ?: thread.project) == thread.project && (machine ?: thread.machine) == thread.machine
            }
            LazyColumn(Modifier.weight(1f), list, contentPadding = PaddingValues(bottom = 12.dp)) {
                if (waiting.isNotEmpty()) {
                    item(key = "waiting") {
                        Heading("Waiting for you", Modifier.padding(start = SIDE, top = 6.dp, bottom = 8.dp), Look.colors.needs)
                    }
                    items(waiting, key = { it.id }) { thread ->
                        WaitingCard(world, thread, client.waitingSince[thread.id] ?: thread.updatedAt, now, Modifier.animateItem()) { actions.answer(thread.id) }
                    }
                }
                item(key = "filters") { Filters(world, project, machine, { project = it }, { machine = it }) }
                items(others, key = { it.id }) { thread -> ThreadRow(world, thread, now, actions, Modifier.animateItem()) }
                val isFiltered = project != null || machine != null
                if (others.isEmpty() && (isFiltered || waiting.isEmpty())) {
                    item(key = "none") {
                        Text(
                            if (isFiltered) "No other threads here." else "No threads yet. Say below what should be done.",
                            Modifier.padding(horizontal = SIDE, vertical = 24.dp),
                            color = Look.colors.dim,
                        )
                    }
                }
            }
        }
        NewThreadBar(world != null, actions.new)
    }
}

/** Says only what is wrong. */
@Composable
fun ContactLine(client: Client) {
    if (!client.hasNetwork) return Banner("This phone is offline.")
    when (val contact = client.contact) {
        is Contact.Connecting -> {
            var isSlow by remember { mutableStateOf(false) }
            LaunchedEffect(Unit) {
                delay(PATIENCE_MS)
                isSlow = true
            }
            if (isSlow) Banner("Connecting…", isLive = true)
        }
        is Contact.Lost -> {
            val now by rememberNow(everyMs = 1000)
            Banner(lostWords(contact.reason, contact.since, now), isLive = true)
        }
        null, is Contact.Out, is Contact.Enrolling, is Contact.Connected, is Contact.Refused -> Unit
    }
}

@Composable
private fun WaitingCard(world: World, thread: Thread, sinceMs: ULong, now: Long, modifier: Modifier, tap: () -> Unit) {
    val colors = Look.colors
    val asks = if (thread.state is ThreadState.WaitsForPermission) "Asks for permission" else "Asks a question"
    Row(
        modifier
            .padding(horizontal = SIDE)
            .padding(bottom = 10.dp)
            .fillMaxWidth()
            .clip(CARD)
            .background(colors.needsTint)
            .border(1.dp, colors.needsLine, CARD)
            .clickable(role = Role.Button, onClickLabel = "Answer", onClick = tap)
            .padding(start = 16.dp, end = 12.dp, top = 14.dp, bottom = 14.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        Column(Modifier.weight(1f), verticalArrangement = Arrangement.spacedBy(3.dp)) {
            Text(thread.shownTitle, style = Look.title, maxLines = 2, overflow = TextOverflow.Ellipsis)
            Text("$asks · ${span(sinceMs, now)}", style = Look.small, color = colors.needs)
            Text(world.placeOf(thread), style = Look.small, color = colors.dim)
        }
        Icon(Icons.open, null, Modifier.padding(start = 8.dp).size(20.dp), tint = colors.needs)
    }
}

@OptIn(ExperimentalFoundationApi::class)
@Composable
private fun ThreadRow(world: World, thread: Thread, now: Long, actions: HomeActions, modifier: Modifier) {
    val colors = Look.colors
    val trouble = trouble(thread)
    val isBad = thread.isOnline && (thread.isReadOnly || thread.state is ThreadState.Failed)
    Row(
        modifier
            .fillMaxWidth()
            .combinedClickable(
                role = Role.Button,
                onLongClickLabel = "Stop or delete",
                onLongClick = { actions.hold(thread) },
                onClick = { actions.open(thread.id) },
            )
            .padding(horizontal = SIDE, vertical = 11.dp)
            .semantics(mergeDescendants = true) { stateDescription = stateWords(thread) },
    ) {
        Box(Modifier.padding(top = 6.dp).size(12.dp), contentAlignment = Alignment.Center) { Mark(thread) }
        Column(Modifier.weight(1f).padding(start = 12.dp), verticalArrangement = Arrangement.spacedBy(2.dp)) {
            Row {
                Text(
                    thread.shownTitle,
                    Modifier.weight(1f),
                    color = if (thread.isOnline) colors.text else colors.dim,
                    fontWeight = FontWeight.Medium,
                    maxLines = 2,
                    overflow = TextOverflow.Ellipsis,
                )
                Text(age(thread.updatedAt, now), Modifier.padding(start = 12.dp, top = 3.dp), style = Look.label, color = colors.dim)
            }
            val quiet = listOfNotNull(world.placeOf(thread), trouble.takeUnless { isBad })
            Text(quiet.joinToString(" · "), style = Look.small, color = colors.dim, maxLines = 2, overflow = TextOverflow.Ellipsis)
            if (isBad) {
                Text(trouble.orEmpty(), style = Look.small, color = colors.failed, maxLines = 2, overflow = TextOverflow.Ellipsis)
            }
        }
    }
}

/** At most one project and one machine at a time. A second tap takes the filter away. */
@Composable
private fun Filters(
    world: World,
    project: String?,
    machine: String?,
    pickProject: (String?) -> Unit,
    pickMachine: (String?) -> Unit,
) {
    val projects = world.projects.filter { known -> world.threads.any { it.project == known.id } }
    val machines = world.workMachines.filter { known -> world.threads.any { it.machine == known.id } }
    if (projects.size + machines.size <= 2) return
    Row(
        Modifier.fillMaxWidth().horizontalScroll(rememberScrollState()).padding(horizontal = SIDE, vertical = 2.dp),
        horizontalArrangement = Arrangement.spacedBy(8.dp),
    ) {
        // What is chosen comes first, or it could be out of sight.
        projects.sortedByDescending { it.id == project }.forEach {
            val isOn = it.id == project
            Chip(it.name, Icons.folder, isOn) { pickProject(if (isOn) null else it.id) }
        }
        machines.sortedByDescending { it.id == machine }.forEach {
            val isOn = it.id == machine
            Chip(world.machineName(it.id), Icons.machine, isOn) { pickMachine(if (isOn) null else it.id) }
        }
    }
}

/** Looks like the field of a thread, as it is where one begins to write. */
@Composable
private fun NewThreadBar(enabled: Boolean, tap: () -> Unit) {
    val colors = Look.colors
    Box(Modifier.topLine(colors.line).navigationBarsPadding().padding(horizontal = SIDE, vertical = 10.dp)) {
        Row(
            Modifier
                .fillMaxWidth()
                .clip(CARD)
                .background(colors.raised)
                .border(1.dp, colors.line, CARD)
                .clickable(enabled, role = Role.Button, onClick = tap)
                .heightIn(min = 52.dp)
                .padding(horizontal = 14.dp),
            horizontalArrangement = Arrangement.spacedBy(10.dp),
            verticalAlignment = Alignment.CenterVertically,
        ) {
            Icon(Icons.plus, null, Modifier.size(20.dp), tint = colors.text)
            Text("New thread", color = if (enabled) colors.text else colors.dim)
        }
    }
}
