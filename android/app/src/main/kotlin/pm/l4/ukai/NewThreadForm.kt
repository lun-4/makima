package pm.l4.ukai

import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import androidx.compose.ui.text.TextRange
import androidx.compose.ui.text.input.TextFieldValue
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.launch
import net.ln4.ukai.core.CopyPlan
import net.ln4.ukai.core.Model
import net.ln4.ukai.core.NewThread
import net.ln4.ukai.core.Placement
import net.ln4.ukai.core.Route
import net.ln4.ukai.core.Started
import net.ln4.ukai.core.World

/** What is typed after an `@`, up to the caret. */
private val BEGUN = Regex("""(?<!\S)@(\S*)$""")

sealed interface Mention {
    val id: String
    val name: String

    data class OfProject(override val id: String, override val name: String) : Mention

    data class OfMachine(override val id: String, override val name: String, val online: Boolean) : Mention
}

/** The form for a new thread. What is chosen in it is asked of the machine each time, as only that knows what it takes. */
class NewThreadForm(
    private val client: Client,
    private val scope: CoroutineScope,
    private val started: (String) -> Unit,
) {
    var input by mutableStateOf(TextFieldValue(client.drafts[DRAFT]).let { it.copy(selection = TextRange(it.text.length)) })
        private set
    var project by mutableStateOf<String?>(null)
        private set
    var machine by mutableStateOf<String?>(null)
        private set
    var model by mutableStateOf<String?>(null)
    var route by mutableStateOf<Route?>(null)
        private set
    var problem by mutableStateOf<String?>(null)
        private set
    var isStarting by mutableStateOf(false)
        private set

    /** The machine asks something before it starts the thread. */
    var question by mutableStateOf<Started?>(null)

    /** What copying a project takes, which is the same for each machine. */
    private var plans by mutableStateOf(emptyMap<String, CopyPlan>())
    private var modelsOf by mutableStateOf<Pair<String, List<Model>>?>(null)
    private val measuring = mutableSetOf<String>()
    private var asked = 0

    val plan: CopyPlan? get() = route?.project?.let(plans::get)
    val models: List<Model>? get() = modelsOf?.takeIf { it.first == route?.machine }?.second
    val canStart: Boolean get() = input.text.isNotBlank() && !isStarting

    fun type(value: TextFieldValue) {
        input = value
        client.drafts[DRAFT] = value.text
    }

    fun choose(project: String? = this.project, machine: String? = this.machine) {
        val before = route?.machine
        this.project = project
        this.machine = machine
        problem = null
        val question = ++asked
        scope.launch {
            val found = tried { client.core.route("", project, machine) } ?: return@launch
            if (question != asked) return@launch
            route = found
            // Another machine has other models.
            if (found.machine != before) model = null
            measure(found)
        }
    }

    /** Asks how big a copy is, once for each project. */
    private suspend fun measure(route: Route) {
        val project = route.project ?: return
        val to = route.machines.find { it.place == Placement.WILL_COPY }?.machine ?: return
        if (!measuring.add(project)) return
        try {
            plans = plans + (project to client.core.copyPlan(project, to))
        } catch (gone: CancellationException) {
            throw gone
        } catch (_: Exception) {
            // The machine asks again before it copies, so this is only less to show.
            measuring -= project
        }
    }

    fun loadModels(refresh: Boolean = false) {
        val machine = route?.machine ?: return
        if (models != null && !refresh) return
        scope.launch { tried { client.core.models(machine, refresh) }?.let { modelsOf = machine to it } }
    }

    fun mentions(world: World): List<Mention> {
        val typed = typedMention(input) ?: return emptyList()
        val all = world.projects.map { Mention.OfProject(it.id, it.name) } +
            world.workMachines.map { Mention.OfMachine(it.id, it.name, it.online) }
        val wanted = typed.removePrefix("project:").removePrefix("node:").trim('"')
        return all.filter { it.name.contains(wanted, ignoreCase = true) }
    }

    /** It becomes a choice and leaves the text. */
    fun take(mention: Mention) {
        type(withoutMention(input))
        when (mention) {
            is Mention.OfProject -> choose(project = mention.id)
            is Mention.OfMachine -> choose(machine = mention.id)
        }
    }

    fun start() {
        if (canStart) start(NewThread(input.text.trim(), project, machine, model))
    }

    fun start(thread: NewThread) {
        question = null
        problem = null
        isStarting = true
        scope.launch {
            val outcome = tried { client.core.startThread(thread) }
            isStarting = false
            if (outcome is Started.Thread) {
                client.drafts[DRAFT] = ""
                started(outcome.id)
            } else {
                question = outcome
            }
        }
    }

    private suspend fun <T> tried(work: suspend () -> T): T? = try {
        work()
    } catch (gone: CancellationException) {
        throw gone
    } catch (error: Exception) {
        problem = textOf(error)
        null
    }

    companion object {
        /** Among the drafts of threads, whose ids are never empty. */
        const val DRAFT = ""
    }
}

fun typedMention(field: TextFieldValue): String? =
    if (!field.selection.collapsed) null else BEGUN.find(field.text.take(field.selection.end))?.groupValues?.get(1)

fun withoutMention(field: TextFieldValue): TextFieldValue {
    val caret = field.selection.end
    val from = BEGUN.find(field.text.take(caret))?.range?.first ?: return field
    return TextFieldValue(field.text.removeRange(from, caret), TextRange(from))
}
