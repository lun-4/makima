package pm.l4.ukai

import android.graphics.Bitmap
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateMapOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import net.ln4.ukai.core.Action
import net.ln4.ukai.core.Agent
import net.ln4.ukai.core.Answers
import net.ln4.ukai.core.Ask
import net.ln4.ukai.core.Attached
import net.ln4.ukai.core.Choice
import net.ln4.ukai.core.ComposeAction
import net.ln4.ukai.core.CoreException
import net.ln4.ukai.core.CoreInterface
import net.ln4.ukai.core.Dialog
import net.ln4.ukai.core.DialogAction
import net.ln4.ukai.core.Live
import net.ln4.ukai.core.PermissionChoice
import net.ln4.ukai.core.Queued
import net.ln4.ukai.core.Status
import net.ln4.ukai.core.ThreadAction
import net.ln4.ukai.core.ThreadLink
import net.ln4.ukai.core.ThreadPart
import net.ln4.ukai.core.Waiting

private val NOTHING_LIVE = Live(false, "", "", null, null, emptyList(), null)

/** What of the app itself can lie above what a thread asks, and take the taps that were meant for it. */
enum class Cover { SHEET, PICKER }

/** A thread that is followed. [Client] gives it what the core shows. */
class OpenThread(val id: String, private val core: CoreInterface, private val files: Pictures) {
    private val covers = mutableSetOf<Cover>()

    var link by mutableStateOf<ThreadLink>(ThreadLink.Opening)
        private set
    var title by mutableStateOf("")
        private set

    /** The main one first. */
    var agents by mutableStateOf(emptyList<Agent>())
        private set
    var agent by mutableStateOf<String?>(null)
        private set
    var conversation by mutableStateOf(Conversation())
        private set
    var live by mutableStateOf(NOTHING_LIVE)
        private set
    val bodies = mutableStateMapOf<String, String>()
    var asks by mutableStateOf(emptyList<Ask>())
        private set

    /** Whether the first of them takes an answer by now. */
    var answers by mutableStateOf(Answers.TAKEN)
        private set
    var status by mutableStateOf(Status(false, null))
        private set
    var waiting by mutableStateOf(Waiting(emptyList(), emptyList(), false))
        private set

    /** What the core has open: a plan, a prompt to go back to, a login. */
    var dialog by mutableStateOf<Dialog?>(null)
        private set

    /** What may be meant by what is typed. */
    var choices by mutableStateOf(emptyList<Choice>())
        private set

    var pictures by mutableStateOf(emptyList<Attached>())
        private set

    /** The message goes out once its pictures are read. */
    var isHeld by mutableStateOf(false)
        private set

    /** An earlier prompt is in the field, and [unrecall] brings back what was written. */
    var isEarlier by mutableStateOf(false)
        private set
    val writing = Writing { compose(ComposeAction.Write(it)) }

    fun take(part: ThreadPart) {
        when (part) {
            is ThreadPart.Link -> link = part.v1
            is ThreadPart.Title -> title = part.v1
            is ThreadPart.Agents -> {
                agents = part.agents
                agent = part.shown
            }
            is ThreadPart.Items -> conversation = conversation.with(part.total.toInt(), part.at.toInt(), part.items)
            is ThreadPart.Live -> live = live.with(part.v1)
            is ThreadPart.Body -> bodies[part.call] = part.text
            is ThreadPart.Asks -> asks = part.v1
            is ThreadPart.Answers -> answers = part.v1
            is ThreadPart.Status -> status = part.v1
            is ThreadPart.Waiting -> waiting = part.v1
            is ThreadPart.Draft -> {
                choices = part.v1.choices
                pictures = part.v1.pictures
                isHeld = part.v1.isHeld
                isEarlier = part.v1.isEarlier
                files.follow(id, pictures)
                writing.take(part.v1.field)
            }
            is ThreadPart.Dialog -> dialog = part.v1
            is ThreadPart.Setup, is ThreadPart.Surface, is ThreadPart.Tasks -> Unit
        }
    }

    /** Another core shows all of it from the beginning. */
    fun beginAnew() {
        link = ThreadLink.Opening
        agents = emptyList()
        agent = null
        conversation = Conversation()
        live = NOTHING_LIVE
        bodies.clear()
        asks = emptyList()
        answers = Answers.TAKEN
        status = Status(false, null)
        waiting = Waiting(emptyList(), emptyList(), false)
        dialog = null
        choices = emptyList()
        pictures = emptyList()
        isHeld = false
        isEarlier = false
        writing.beginAnew()
    }

    fun send() = compose(ComposeAction.Send)

    fun choose(choice: Int) = compose(ComposeAction.Take(choice.toUInt()))

    fun detach(picture: Attached) = compose(ComposeAction.Detach(picture.id))

    fun unrecall() = compose(ComposeAction.Unrecall)

    /** Goes on writing instead of waiting for pictures. */
    fun unhold() = compose(ComposeAction.Unhold)

    /** Nothing if it is gone meanwhile. The core has those that came back with their message. */
    suspend fun preview(picture: Attached): Bitmap? = try {
        files.preview(picture.id) ?: preview(core.attachment(id, picture.id))
    } catch (_: CoreException) {
        null
    }

    fun delete(waiting: Queued) = act(ThreadAction.DeleteQueued(waiting.id))

    /** Takes a message that waits back into the field. */
    fun edit(waiting: Queued) = act(ThreadAction.EditQueued(waiting.id))

    fun answer(ask: Ask.Permission, choice: PermissionChoice) = act(ThreadAction.Permit(ask.id, choice))

    fun answer(ask: Ask.Question, answers: List<List<String>>?, feedback: String?) =
        act(ThreadAction.Answer(ask.id, answers, feedback))

    fun answer(ask: Ask.Other) = act(ThreadAction.Done(ask.id))

    fun rewind() = act(ThreadAction.Rewind)

    fun showHistory() = act(ThreadAction.History)

    fun showPlan() = act(ThreadAction.Plan)

    fun answer(dialog: Dialog, answer: DialogAction) = act(ThreadAction.Dialog(dialog.id, answer))

    fun cancel() = act(ThreadAction.Stop)

    /** Stops the agent that asks, which may be another one than the one on screen. */
    fun cancel(ask: Ask.Other) = act(ThreadAction.StopAsker(ask.id))

    fun earlier() = act(ThreadAction.Earlier)

    fun turnTo(agent: Agent) = act(ThreadAction.Agent(agent.id))

    /** The core hears only when the thread is covered by the first of them, or no longer by any. */
    fun cover(by: Cover, isCovered: Boolean) {
        val wasCovered = covers.isNotEmpty()
        if (isCovered) covers += by else covers -= by
        if (covers.isNotEmpty() != wasCovered) act(ThreadAction.Cover(!wasCovered))
    }

    /** [bodies] has the whole output of a call from then on, for as long as somebody looks. */
    fun look(call: String, isSeen: Boolean) {
        act(ThreadAction.Look(call, isSeen))
        if (!isSeen) bodies -= call
    }

    private fun compose(action: ComposeAction) = act(ThreadAction.Compose(action))

    private fun act(action: ThreadAction) = core.act(Action.Thread(id, action))
}

val Ask.key: String
    get() = when (this) {
        is Ask.Permission -> id
        is Ask.Question -> id
        is Ask.Other -> id
    }

fun Live.with(news: Live): Live =
    if (news.isAnew) news else news.copy(text = text + news.text, thinking = thinking + news.thinking)
