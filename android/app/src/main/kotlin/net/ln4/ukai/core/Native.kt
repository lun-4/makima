package net.ln4.ukai.core

import android.content.Context

/** What the core needs of Android itself, before anything else of it is used. */
object Native {
    init {
        System.loadLibrary("ukai_phone")
    }

    @JvmStatic
    external fun installContext(context: Context)
}
