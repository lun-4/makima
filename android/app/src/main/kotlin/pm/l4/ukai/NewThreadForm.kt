package pm.l4.ukai

import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import net.ln4.ukai.core.Action
import net.ln4.ukai.core.CoreInterface
import net.ln4.ukai.core.Field
import net.ln4.ukai.core.NewThread
import net.ln4.ukai.core.NewThreadAction
import net.ln4.ukai.core.Placement
import net.ln4.ukai.core.SourceAnswer

val EMPTY = NewThread(
    Field(0u, "", 0u), emptyList(), null, null, false, emptyList(), null, null, emptyList(), null, false, null,
)

/** The form for a new thread, while it is open. */
class NewThreadForm(private val core: CoreInterface) {
    var shown by mutableStateOf(EMPTY)
        private set
    val writing = Writing { act(NewThreadAction.Write(it)) }

    val canStart: Boolean get() = writing.value.text.isNotBlank() && !shown.isStarting
    val placement: Placement? get() = shown.machines.find { it.machine == shown.machine }?.placement

    fun take(form: NewThread) {
        shown = form
        writing.take(form.field)
    }

    fun answer(answer: SourceAnswer) = act(NewThreadAction.Answer(answer))

    fun act(action: NewThreadAction) = core.act(Action.NewThread(action))
}
