package pm.l4.ukai.ui

import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.navigationBarsPadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.statusBarsPadding
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.Icon
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.vector.ImageVector
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.unit.dp
import net.ln4.ukai.core.Contact
import net.ln4.ukai.core.Machine
import pm.l4.ukai.Client
import pm.l4.ukai.World
import pm.l4.ukai.ago
import pm.l4.ukai.percent
import pm.l4.ukai.workMachines

@Composable
fun MachinesScreen(client: Client, back: () -> Unit, forget: () -> Unit) {
    val colors = Look.colors
    val world = client.world
    Column(Modifier.fillMaxSize().background(colors.background).statusBarsPadding()) {
        TopBar({ Text("Machines", style = Look.screenTitle) }, back)
        ContactLine(client)
        Column(Modifier.verticalScroll(rememberScrollState()).navigationBarsPadding().padding(bottom = 24.dp)) {
            world?.workMachines?.forEach { machine ->
                MachineView(machine, world, linkWords(client.contact, machine))
                HorizontalDivider(Modifier.padding(horizontal = SIDE), color = colors.line)
            }
            val devices = world?.machines.orEmpty().filter { it.isClient && !it.isThisDevice }
            if (devices.isNotEmpty()) {
                Heading("Other phones and browsers", Modifier.padding(start = SIDE, top = 20.dp, bottom = 4.dp))
                devices.forEach { Named(Icons.phone, it.name, if (it.isOnline) "online" else null) }
            }
            Heading("This phone", Modifier.padding(start = SIDE, top = 20.dp, bottom = 4.dp))
            world?.machines?.find { it.isThisDevice }?.let { Named(Icons.phone, it.name, null) }
            Text(
                "It hears nothing while ukai is closed: what waits for you shows when you open it.",
                Modifier.padding(horizontal = SIDE, vertical = 6.dp),
                style = Look.small,
                color = colors.dim,
            )
            Action("Forget this phone", Kind.DANGER, Modifier.fillMaxWidth().padding(horizontal = SIDE, vertical = 10.dp), onClick = forget)
        }
    }
}

private fun linkWords(contact: Contact?, machine: Machine): String = when {
    !machine.isOnline -> machine.problem ?: "offline"
    contact is Contact.Connected && contact.machine == machine.id ->
        if (contact.isDirect) "connected directly" else "connected through a relay"
    else -> "online"
}

@Composable
private fun Named(icon: ImageVector, name: String, detail: String?) {
    val colors = Look.colors
    Row(
        Modifier.fillMaxWidth().padding(horizontal = SIDE, vertical = 8.dp).semantics(mergeDescendants = true) {},
        horizontalArrangement = Arrangement.spacedBy(12.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        Icon(icon, null, Modifier.size(20.dp), tint = colors.dim)
        Text(name, Modifier.weight(1f))
        detail?.let { Text(it, style = Look.small, color = colors.dim) }
    }
}

@Composable
private fun MachineView(machine: Machine, world: World, link: String) {
    val colors = Look.colors
    val now by rememberNow()
    Column(Modifier.fillMaxWidth().padding(horizontal = SIDE, vertical = 16.dp), verticalArrangement = Arrangement.spacedBy(10.dp)) {
        Row(
            Modifier.semantics(mergeDescendants = true) {},
            horizontalArrangement = Arrangement.spacedBy(10.dp),
            verticalAlignment = Alignment.CenterVertically,
        ) {
            Box(Modifier.size(12.dp), contentAlignment = Alignment.Center) {
                if (machine.isOnline) Dot(colors.text, isFilled = true) else Dot(colors.dim, isFilled = false)
            }
            Text(machine.name, Modifier.weight(1f), style = Look.title)
            Text(link, style = Look.small, color = colors.dim)
        }
        world.projects.forEach { project ->
            val copy = project.copies.find { it.machine == machine.id }
            val coming = project.copying.find { it.machine == machine.id }
            val isGone = machine.id in project.missing
            when {
                project.machine == machine.id -> Holding(project.name, project.path, null, isGone)
                coming != null -> Holding(project.name, null, "copying ${percent(coming.bytes, coming.total)}%", false)
                copy != null -> Holding(project.name, copy.path, "copied ${ago(copy.copiedAt, now)}", isGone)
            }
        }
    }
}

@Composable
private fun Holding(name: String, path: String?, note: String?, isGone: Boolean) {
    val colors = Look.colors
    Column(Modifier.fillMaxWidth().padding(start = 22.dp).semantics(mergeDescendants = true) {}) {
        Row(horizontalArrangement = Arrangement.spacedBy(8.dp), verticalAlignment = Alignment.CenterVertically) {
            Text(name, Modifier.weight(1f))
            note?.let { Text(it, style = Look.small, color = colors.dim) }
        }
        path?.let { Text(it, style = Look.mono, color = colors.dim) }
        if (isGone) Text("The folder is gone.", style = Look.small, color = colors.failed)
    }
}
