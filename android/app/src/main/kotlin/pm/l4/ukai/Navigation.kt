package pm.l4.ukai

import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import androidx.lifecycle.SavedStateHandle
import androidx.lifecycle.ViewModel
import androidx.lifecycle.viewModelScope
import net.ln4.ukai.core.Thread

sealed interface Screen {
    data class InThread(val thread: OpenThread) : Screen

    data object Machines : Screen
}

/** What is over the list of threads. Threads are followed only while they are in sight, as each costs a connection. */
class Navigation(val client: Client, private val saved: SavedStateHandle) : ViewModel() {
    var screen by mutableStateOf<Screen?>(null)
        private set

    /** The thread whose question is answered over the list. */
    var answering by mutableStateOf<OpenThread?>(null)
        private set
    var form by mutableStateOf<NewThreadForm?>(null)
        private set

    /** The thread to stop or delete. */
    var held by mutableStateOf<Thread?>(null)

    init {
        if (client.isEnrolled) saved.get<String>(OPEN)?.let(::open)
    }

    /** The list of threads says already what became of a thread, unless a sheet is over it. */
    fun showsItself(notice: Notice): Boolean =
        !notice.isError && notice.thread != null && screen == null && answering?.id != notice.thread

    fun open(id: String) {
        close()
        answering?.close()
        answering = null
        form = null
        screen = Screen.InThread(OpenThread(id, client))
        saved[OPEN] = id
    }

    fun machines() {
        close()
        screen = Screen.Machines
    }

    fun close() {
        (screen as? Screen.InThread)?.thread?.close()
        screen = null
        saved[OPEN] = null
    }

    fun answer(id: String) {
        stopAnswering()
        answering = OpenThread(id, client)
    }

    fun stopAnswering() {
        answering?.close()
        answering = null
    }

    fun write() {
        form = NewThreadForm(client, viewModelScope, ::open).also { it.choose() }
    }

    fun stopWriting() {
        form = null
    }

    fun forget() {
        close()
        stopAnswering()
        form = null
        client.forget()
    }

    override fun onCleared() {
        (screen as? Screen.InThread)?.thread?.close()
        answering?.close()
    }

    private companion object {
        const val OPEN = "open"
    }
}
