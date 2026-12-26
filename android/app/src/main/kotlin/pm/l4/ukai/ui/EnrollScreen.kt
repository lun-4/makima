package pm.l4.ukai.ui

import android.Manifest
import android.content.pm.PackageManager
import android.os.Build
import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.imePadding
import androidx.compose.foundation.layout.navigationBarsPadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.aspectRatio
import androidx.compose.foundation.layout.statusBarsPadding
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.saveable.rememberSaveable
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.semantics.LiveRegionMode
import androidx.compose.ui.semantics.heading
import androidx.compose.ui.semantics.liveRegion
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.SpanStyle
import androidx.compose.ui.text.buildAnnotatedString
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.text.withStyle
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.em
import androidx.core.content.ContextCompat
import kotlinx.coroutines.launch
import net.ln4.ukai.core.Contact
import pm.l4.ukai.Client
import pm.l4.ukai.textOf

private enum class Step { START, SCAN, PASTE }

@Composable
fun EnrollScreen(client: Client) {
    val colors = Look.colors
    val scope = rememberCoroutineScope()
    val contact = client.contact
    var step by rememberSaveable { mutableStateOf(Step.START) }
    var text by remember { mutableStateOf("") }
    /** Has a code in it. */
    var code by rememberSaveable { mutableStateOf<String?>(null) }
    var hasRelay by rememberSaveable { mutableStateOf(true) }
    var name by rememberSaveable { mutableStateOf(Build.MODEL) }
    /** With this code, so that it is not told what came of another one. */
    var isTried by rememberSaveable { mutableStateOf(false) }
    var problem by remember { mutableStateOf<String?>(null) }
    val isBusy = contact is Contact.Enrolling
    Column(
        Modifier
            .fillMaxSize()
            .background(colors.background)
            .statusBarsPadding()
            .navigationBarsPadding()
            .imePadding()
            .verticalScroll(rememberScrollState())
            .padding(horizontal = 24.dp, vertical = 28.dp),
        verticalArrangement = Arrangement.spacedBy(18.dp),
    ) {
        Text("ukai", Modifier.semantics { heading() }, style = Look.screenTitle)
        val found = code
        if (found != null) {
            Text("This is a code of one of your machines.")
            if (!hasRelay) {
                Text("It names no relay. This phone will reach the machine only on the same network, and only until the daemon there starts anew.")
            }
            Column(verticalArrangement = Arrangement.spacedBy(6.dp)) {
                Heading("What your machines call this phone")
                Field(name, { name = it }, "Name", singleLine = true)
            }
            Rights()
            Action(
                if (isBusy) "Connecting…" else "Connect this phone",
                Kind.STRONG,
                Modifier.fillMaxWidth(),
                enabled = !isBusy && name.isNotBlank(),
            ) {
                isTried = true
                client.enroll(found, name.trim())
            }
            Problem((contact as? Contact.Out)?.problem?.takeIf { isTried })
            Action("Use another code", Kind.QUIET, Modifier.fillMaxWidth(), enabled = !isBusy) {
                code = null
                text = ""
                isTried = false
            }
            return@Column
        }
        Text(
            buildAnnotatedString {
                val code = SpanStyle(fontFamily = FontFamily.Monospace, fontSize = 0.88.em)
                append("Use the threads of all your machines from here. Make a code on one of them, and scan it: “Add a device” in the web client, ")
                withStyle(code) { append("a") }
                append(" under Machines in the TUI, or ")
                withStyle(code) { append("makima ukai invite") }
                append(".")
            },
        )
        val take = { said: String ->
            scope.launch {
                problem = client.core.ticketProblem(said, needsRelay = false)
                if (problem == null) {
                    hasRelay = client.core.ticketProblem(said, needsRelay = true) == null
                    code = said
                }
            }
            Unit
        }
        when (step) {
            Step.PASTE -> {
                Field(text, { text = it; problem = null }, "Paste the code, the address or the command", style = Look.mono)
                Problem(problem)
                // Not by itself: the beginning of a code that is being typed looks whole already.
                Action("Use this code", Kind.STRONG, Modifier.fillMaxWidth(), enabled = text.isNotBlank()) { take(text) }
                Action("Scan the code instead", Kind.QUIET, Modifier.fillMaxWidth()) {
                    problem = null
                    step = Step.START
                }
            }
            else -> {
                Camera(step == Step.SCAN, { step = Step.SCAN }, { problem = it }, take)
                Problem(problem)
                Action("Paste a code instead", Kind.QUIET, Modifier.fillMaxWidth()) {
                    problem = null
                    step = Step.PASTE
                }
            }
        }
        Rights()
    }
}

@Composable
private fun Rights() {
    Text(
        "Whoever holds this phone can then run commands on all your machines. If you lose it, revoke it on one of them.",
        style = Look.small,
        color = Look.colors.dim,
    )
}

@Composable
private fun Problem(text: String?) {
    text?.let { Text(it, Modifier.semantics { liveRegion = LiveRegionMode.Assertive }, color = Look.colors.failed) }
}

/** Asks for the camera only once the user wants to scan. */
@Composable
private fun Camera(isOn: Boolean, begin: () -> Unit, complain: (String) -> Unit, found: (String) -> Unit) {
    val context = LocalContext.current
    val isAllowed = { ContextCompat.checkSelfPermission(context, Manifest.permission.CAMERA) == PackageManager.PERMISSION_GRANTED }
    val ask = rememberLauncherForActivityResult(ActivityResultContracts.RequestPermission()) { given ->
        if (given) begin() else complain("Without the camera, paste the code instead.")
    }
    Box(
        Modifier.fillMaxWidth().aspectRatio(1f).clip(CARD).background(Look.colors.raised).border(1.dp, Look.colors.line, CARD),
        contentAlignment = Alignment.Center,
    ) {
        if (isOn && isAllowed()) {
            Scanner(Modifier.fillMaxSize(), { complain("The camera does not start: ${textOf(it)}") }, found)
        } else {
            Action("Scan the code", Kind.STRONG) { if (isAllowed()) begin() else ask.launch(Manifest.permission.CAMERA) }
        }
    }
}

/** The machines shut this phone out, for good. */
@Composable
fun RefusedScreen(reason: String, forget: () -> Unit) {
    Column(
        Modifier.fillMaxSize().background(Look.colors.background).padding(32.dp),
        verticalArrangement = Arrangement.spacedBy(16.dp, Alignment.CenterVertically),
    ) {
        Text("This phone is shut out", Modifier.fillMaxWidth(), style = Look.screenTitle, textAlign = TextAlign.Center)
        Text(reason, Modifier.fillMaxWidth(), color = Look.colors.dim, textAlign = TextAlign.Center)
        Action("Start over with a new code", Kind.STRONG, Modifier.fillMaxWidth(), onClick = forget)
    }
}
