package pm.l4.ukai

import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.setValue
import androidx.compose.ui.text.TextRange
import androidx.compose.ui.text.input.TextFieldValue
import net.ln4.ukai.core.Field
import net.ln4.ukai.core.Written

/** With a question mark for each half of a character, which would not get across to the core. It stays as long. */
fun String.whole(): String = encodeToByteArray().decodeToString()

/** A field that the core writes into as well. The screen is ahead with what the user types. */
class Writing(private val write: (Written) -> Unit) {
    var value by mutableStateOf(TextFieldValue())
        private set
    private var revision by mutableStateOf(0u)

    /** The core wrote the draft into it. What is typed before that would be gone with it. */
    val isReady get() = revision != 0u

    fun type(value: TextFieldValue) {
        val isSame = value.text == this.value.text && value.selection == this.value.selection
        this.value = value
        if (isSame) return
        val caret = value.text.codePointCount(0, value.selection.end)
        write(Written(revision, value.text.whole(), caret.toUInt()))
    }

    /** The first that another core writes takes the place of what is there. */
    fun beginAnew() {
        revision = 0u
    }

    fun take(field: Field) {
        if (field.revision == revision) return
        revision = field.revision
        val length = field.text.codePointCount(0, field.text.length).toUInt()
        val caret = field.text.offsetByCodePoints(0, minOf(field.caret, length).toInt())
        value = TextFieldValue(field.text, TextRange(caret))
    }
}
