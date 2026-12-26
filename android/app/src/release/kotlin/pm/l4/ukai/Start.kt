package pm.l4.ukai

import android.content.Context
import android.content.Intent

@Suppress("UNUSED_PARAMETER")
fun fakeFor(intent: Intent): ((Context) -> Client)? = null

@Suppress("UNUSED_PARAMETER")
fun begin(intent: Intent, navigation: Navigation) = Unit
