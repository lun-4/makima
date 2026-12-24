package pm.l4.ukai

import java.util.Locale
import net.ln4.ukai.core.Machine
import net.ln4.ukai.core.Placement
import net.ln4.ukai.core.Thread
import net.ln4.ukai.core.ThreadState
import net.ln4.ukai.core.World

private const val MINUTE = 60L
private const val HOUR = 60 * MINUTE
private const val DAY = 24 * HOUR
private const val SHORT_CALL_MS = 100UL
private val UNITS = listOf("B", "KiB", "MiB", "GiB", "TiB")

private fun secondsSince(thenMs: ULong, nowMs: Long): Long = ((nowMs - thenMs.toLong()) / 1000).coerceAtLeast(0)

fun age(thenMs: ULong, nowMs: Long): String {
    val passed = secondsSince(thenMs, nowMs)
    return when {
        passed < MINUTE -> "now"
        passed < HOUR -> "${passed / MINUTE}m"
        passed < DAY -> "${passed / HOUR}h"
        else -> "${passed / DAY}d"
    }
}

fun ago(thenMs: ULong, nowMs: Long): String =
    if (secondsSince(thenMs, nowMs) < MINUTE) "just now" else "${span(thenMs, nowMs)} ago"

/** For sentences: "for 4 min". */
fun span(thenMs: ULong, nowMs: Long): String {
    val passed = secondsSince(thenMs, nowMs)
    return when {
        passed < MINUTE -> "$passed s"
        passed < HOUR -> "${passed / MINUTE} min"
        passed < DAY -> "${passed / HOUR} h"
        passed < 2 * DAY -> "1 day"
        else -> "${passed / DAY} days"
    }
}

fun size(bytes: ULong): String {
    var value = bytes.toDouble()
    var unit = 0
    while (value >= 1024 && unit < UNITS.lastIndex) {
        value /= 1024
        unit += 1
    }
    return if (unit == 0) "$bytes B" else String.format(Locale.ROOT, "%.1f %s", value, UNITS[unit])
}

/** Nothing for a call that nobody had to wait for. */
fun duration(ms: ULong): String? {
    val seconds = ms.toLong() / 1000
    return when {
        ms < SHORT_CALL_MS -> null
        seconds < 10 -> String.format(Locale.ROOT, "%.1f s", ms.toLong() / 1000.0)
        seconds < MINUTE -> "$seconds s"
        seconds < HOUR -> "${seconds / MINUTE} min ${seconds % MINUTE} s"
        else -> "${seconds / HOUR} h ${seconds % HOUR / MINUTE} min"
    }
}

fun percent(bytes: ULong, total: ULong): Int =
    if (total == 0UL) 0 else (bytes * 100UL / total).toInt().coerceAtMost(100)

fun World.machineName(id: String): String = machines.find { it.id == id }?.name ?: id.take(8)

fun World.projectName(id: String?): String? = projects.find { it.id == id }?.name

/** Where threads can run. */
val World.workMachines: List<Machine> get() = machines.filter { !it.clientOnly }

val Thread.waits: Boolean
    get() = online && (state is ThreadState.WaitsForPermission || state is ThreadState.WaitsForAnswer)

val Thread.hasWorker: Boolean
    get() = state is ThreadState.Idle || state is ThreadState.Working || waits

val Thread.shownTitle: String get() = title.trim().lineSequence().firstOrNull()?.ifBlank { null } ?: "Nothing said yet"

/** "shop on desk" */
fun World.placeOf(thread: Thread): String =
    listOfNotNull(projectName(thread.project), machineName(thread.machine)).joinToString(" on ")

/** What the user should know about a thread beyond its mark, if anything. */
fun trouble(thread: Thread): String? {
    val state = thread.state
    return when {
        !thread.online -> "offline"
        thread.readOnly -> "its folder is gone"
        state is ThreadState.Failed -> "failed: ${state.reason}"
        state is ThreadState.Copying -> "copying ${percent(state.bytes, state.total)}%"
        state is ThreadState.Idle && thread.jobs == 1UL -> "1 job running"
        state is ThreadState.Idle && thread.jobs > 1UL -> "${thread.jobs} jobs running"
        else -> null
    }
}

/** For screen readers, which see no mark. */
fun stateWords(thread: Thread): String = when {
    trouble(thread) != null -> trouble(thread).orEmpty()
    thread.state is ThreadState.Working -> "working"
    thread.state is ThreadState.WaitsForPermission -> "asks for permission"
    thread.state is ThreadState.WaitsForAnswer -> "asks a question"
    else -> "at rest"
}

/** How long it has been matters only once it is long. */
fun lostWords(reason: String, sinceMs: ULong, nowMs: Long): String =
    if (secondsSince(sinceMs, nowMs) < MINUTE) "$reason. Trying again." else "No connection for ${span(sinceMs, nowMs)}. $reason. Trying again."

/**
 * Since when each thread has waited, by id. A machine tells only when its turn began. What waited already when
 * the phone came to look gets that time, for want of a better one.
 */
fun waitingSince(before: Map<String, ULong>, world: World, wasWatching: Boolean, nowMs: Long): Map<String, ULong> =
    world.threads.filter { it.waits }.associate { thread ->
        thread.id to (before[thread.id] ?: if (wasWatching) nowMs.toULong() else thread.updatedAtMs)
    }

fun placementWords(place: Placement, copyBytes: ULong?): String? = when (place) {
    Placement.PRIMARY, Placement.SCRATCH -> null
    Placement.HAS_COPY -> "has a copy"
    Placement.WILL_COPY -> copyBytes?.let { "copies ${size(it)} first" } ?: "copies it first"
    Placement.OFFLINE -> "offline"
}
