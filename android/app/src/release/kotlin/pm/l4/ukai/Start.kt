package pm.l4.ukai

import android.content.Context
import android.content.Intent
import net.ln4.ukai.core.Ticket
import net.ln4.ukai.core.parseTicket

@Suppress("UNUSED_PARAMETER")
fun fakeFor(intent: Intent): ((Context) -> Client)? = null

@Suppress("UNUSED_PARAMETER")
fun begin(intent: Intent, navigation: Navigation) = Unit

@Suppress("UNUSED_PARAMETER")
fun ticketReader(client: Client): (String) -> Ticket? = ::parseTicket
