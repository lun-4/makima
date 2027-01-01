package pm.l4.ukai.ui

import androidx.activity.compose.BackHandler
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.text.KeyboardActions
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.key
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.LocalUriHandler
import androidx.compose.ui.text.input.ImeAction
import androidx.compose.ui.text.input.KeyboardType
import androidx.compose.ui.text.input.PasswordVisualTransformation
import androidx.compose.ui.text.input.VisualTransformation
import androidx.compose.ui.unit.Dp
import androidx.compose.ui.unit.dp
import net.ln4.ukai.core.Answers
import net.ln4.ukai.core.Dialog
import net.ln4.ukai.core.DialogAction
import net.ln4.ukai.core.DialogField
import net.ln4.ukai.core.DialogKind
import pm.l4.ukai.OpenThread

/** What the core has open, one step after the other. It draws whatever is there, of any kind. */
@Composable
fun DialogPanel(dialog: Dialog, thread: OpenThread, tallest: Dp) {
    val colors = Look.colors
    val browser = LocalUriHandler.current
    val answer = { action: DialogAction -> thread.answer(dialog, action) }
    val close = { answer(DialogAction.Close) }
    val listens = dialog.kind != DialogKind.PLAN || thread.answers == Answers.TAKEN
    BackHandler(onBack = close)
    // A deletion gives the list another id, and the user stays where the deleted prompt was.
    val scroll = key(dialog.kind) { rememberScrollState() }
    key(dialog.id) {
        // The first tap on a delete button only arms it, as Ctrl+D does in the TUI.
        var armed by remember { mutableStateOf<Int?>(null) }
        Column(Modifier.padding(horizontal = SIDE), verticalArrangement = Arrangement.spacedBy(12.dp)) {
            Text(dialog.title, style = Look.title)
            Column(
                Modifier.heightIn(max = tallest * 1.5f).verticalScroll(scroll),
                verticalArrangement = Arrangement.spacedBy(8.dp),
            ) {
                if (dialog.text.isNotBlank()) Markdown(dialog.text)
                dialog.options.forEachIndexed { index, option ->
                    if (option.section != null && option.section != dialog.options.getOrNull(index - 1)?.section) {
                        Text(option.section.orEmpty(), style = Look.label, color = colors.dim)
                    }
                    val enabled = listens && !dialog.isWaiting
                    Row(horizontalArrangement = Arrangement.spacedBy(4.dp), verticalAlignment = Alignment.CenterVertically) {
                        Box(Modifier.weight(1f)) {
                            Option(option.label, option.detail, option.isOn == true, option.isOn != null, enabled) {
                                answer(DialogAction.Choose(index.toUInt()))
                            }
                        }
                        if (dialog.removes) {
                            val isArmed = armed == index
                            IconAction(
                                Icons.delete,
                                if (isArmed) "Tap again to delete: ${option.label}" else "Delete: ${option.label}",
                                tint = if (isArmed) colors.failed else colors.text,
                                fill = if (isArmed) colors.failedTint else Color.Transparent,
                                enabled = enabled,
                            ) {
                                if (isArmed) answer(DialogAction.Remove(index.toUInt())) else armed = index
                            }
                        }
                    }
                }
            }
            dialog.url?.takeIf(::isPage)?.let { Action("Open the browser", Kind.PLAIN, Modifier.fillMaxWidth()) { browser.openUri(it) } }
            if (dialog.isWaiting) Text("Waiting…", style = Look.small, color = colors.dim)
            val field = dialog.field
            if (field == null) {
                Action("Close", Kind.QUIET, Modifier.fillMaxWidth(), onClick = close)
            } else {
                Typed(field, close) { answer(DialogAction.Write(it)) }
            }
        }
    }
}

@Composable
private fun Typed(field: DialogField, close: () -> Unit, write: (String) -> Unit) {
    var text by remember { mutableStateOf(field.text) }
    Field(
        text,
        { text = it },
        field.prompt,
        Modifier.fillMaxWidth(),
        options = KeyboardOptions(
            keyboardType = if (field.isSecret) KeyboardType.Password else KeyboardType.Text,
            autoCorrectEnabled = false,
            imeAction = ImeAction.Done,
        ),
        actions = KeyboardActions { write(text) },
        shown = if (field.isSecret) PasswordVisualTransformation() else VisualTransformation.None,
    )
    Pair("Cancel", close, "Go on", Kind.NEEDS, true) { write(text) }
}

/** Only pages of the web are opened, whatever a provider sends. */
private fun isPage(url: String): Boolean = url.startsWith("https://") || url.startsWith("http://")
