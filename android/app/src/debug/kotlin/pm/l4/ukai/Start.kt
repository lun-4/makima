package pm.l4.ukai

import android.content.Context
import android.content.Intent
import kotlinx.coroutines.MainScope
import net.ln4.ukai.core.Ticket
import net.ln4.ukai.core.parseTicket

/**
 * Shows the app without a machine:
 * `am start -n pm.l4.ukai/.MainActivity --ez fake true [--es scene lost] [--es show thread:build]`
 */
fun fakeFor(intent: Intent): ((Context) -> Client)? {
    if (!intent.getBooleanExtra("fake", false)) return null
    val scene = intent.getStringExtra("scene").orEmpty()
    return { Client(MainScope()) { listener -> FakeCore(listener, scene) } }
}

/** Opens a screen, for screenshots. */
fun begin(intent: Intent, navigation: Navigation) {
    val show = intent.getStringExtra("show") ?: return
    val id = show.substringAfter(':', "")
    when (show.substringBefore(':')) {
        "thread" -> navigation.open(id)
        "answer" -> navigation.answer(id)
        "machines" -> navigation.machines()
        "new" -> navigation.write()
    }
}

fun ticketReader(client: Client): (String) -> Ticket? = when (client.core) {
    is FakeCore -> { text -> if ("phone1" in text) Ticket("", "", "") else null }
    else -> ::parseTicket
}
