package pm.l4.ukai.ui

import androidx.activity.compose.PredictiveBackHandler
import androidx.compose.animation.AnimatedVisibility
import androidx.compose.animation.core.Animatable
import androidx.compose.animation.core.tween
import androidx.compose.animation.fadeIn
import androidx.compose.animation.fadeOut
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.BoxWithConstraints
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.imePadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.statusBarsPadding
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.selection.SelectionContainer
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.key
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.saveable.rememberSaveableStateHolder
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.graphicsLayer
import androidx.compose.ui.platform.LocalClipboardManager
import androidx.compose.ui.semantics.LiveRegionMode
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.semantics.liveRegion
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.text.AnnotatedString
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import net.ln4.ukai.core.Contact
import net.ln4.ukai.core.Notice
import net.ln4.ukai.core.Thread
import net.ln4.ukai.core.ThreadLink
import pm.l4.ukai.Cover
import pm.l4.ukai.Navigation
import pm.l4.ukai.OpenThread
import pm.l4.ukai.Screen
import pm.l4.ukai.hasWorker
import pm.l4.ukai.placeOf
import pm.l4.ukai.shownTitle

private const val SLIDE_MS = 220
/** How far a back gesture moves the screen before it is let go. */
private const val PEEK = 0.25f
private const val NOTICE_MS = 5000L
private const val TROUBLE_MS = 12_000L
/** The answer of a command can be long. */
private val NOTICE_HEIGHT = 360.dp
private const val ASK_SHARE = 0.34f
private const val HOME = "home"
/** An ask that comes right after the one just answered is shown in the same sheet. */
private const val LINGER_MS = 700L

@Composable
fun App(navigation: Navigation) {
    val client = navigation.client
    val contact = client.contact
    Box(Modifier.fillMaxSize().background(Look.colors.background)) {
        when (contact) {
            null -> Unit
            is Contact.Out, is Contact.Enrolling -> EnrollScreen(client)
            is Contact.Refused -> RefusedScreen(contact.reason, navigation::forget)
            is Contact.Connecting, is Contact.Connected, is Contact.Lost -> Screens(navigation)
        }
        val open = (navigation.screen as? Screen.InThread)?.thread?.id
        val notice = client.notice
        val isInSight = notice?.let(navigation::showsItself) == true
        val hush: () -> Unit = { notice?.let(client::hush) }
        LaunchedEffect(notice, isInSight) { if (isInSight) hush() }
        NoticeView(notice.takeUnless { isInSight }, open, hush, Modifier.align(Alignment.TopCenter)) { navigation.open(it) }
    }
}

@Composable
private fun Screens(navigation: Navigation) {
    val client = navigation.client
    val scope = rememberCoroutineScope()
    val list = rememberLazyListState()
    // The filter stays while a thread covers the list.
    val home = rememberSaveableStateHolder()
    val cover = remember { Animatable(if (navigation.screen == null) 0f else 1f) }
    var isForgetting by remember { mutableStateOf(false) }
    val screen = navigation.screen
    LaunchedEffect(screen == null) { if (screen != null) cover.animateTo(1f, tween(SLIDE_MS)) }
    val back: () -> Unit = {
        val left = navigation.screen
        scope.launch {
            cover.animateTo(0f, tween(SLIDE_MS))
            // The list can be tapped while it comes into view.
            if (navigation.screen === left) navigation.close() else cover.animateTo(1f, tween(SLIDE_MS))
        }
    }
    PredictiveBackHandler(enabled = screen != null) { gesture ->
        try {
            gesture.collect { cover.snapTo(1f - it.progress * PEEK) }
            back()
        } catch (gone: CancellationException) {
            scope.launch { cover.animateTo(1f) }
            throw gone
        }
    }
    if (screen == null || cover.value < 1f) {
        val actions = remember(navigation) {
            HomeActions(navigation::open, navigation::answer, client::write, navigation::machines) { navigation.held = it }
        }
        home.SaveableStateProvider(HOME) { HomeScreen(client, list, actions) }
    }
    if (screen != null) {
        Box(
            Modifier.fillMaxSize().graphicsLayer {
                translationX = size.width * (1f - cover.value)
                val isMoving = cover.value < 1f
                clip = isMoving
                shape = if (isMoving) RoundedCornerShape(28.dp) else RoundedCornerShape(0.dp)
            },
        ) {
            when (screen) {
                is Screen.InThread -> key(screen.thread.id) { ThreadScreen(client, screen.thread, back) { navigation.held = it } }
                Screen.Machines -> MachinesScreen(client, back) { isForgetting = true }
            }
        }
    }
    navigation.answering?.let { AnswerSheet(navigation, it) }
    val world = client.world
    client.form?.let { form -> world?.let { NewThreadSheet(form, it, navigation::stopWriting) } }
    navigation.held?.let { Held(navigation, it, back) }
    val isCovered = navigation.held != null || client.form != null
    (screen as? Screen.InThread)?.let { Covers(it.thread, isCovered) }
    navigation.answering?.let { Covers(it, isCovered) }
    if (isForgetting) {
        Confirm(
            "Forget this phone?",
            listOf(
                "Its key is deleted here, and a new code is needed to connect again.",
                "Your machines go on listing it. To shut out a lost phone, revoke it on one of them.",
            ),
            "Forget",
            isDanger = true,
            close = { isForgetting = false },
            then = navigation::forget,
        )
    }
}

@Composable
private fun Covers(thread: OpenThread, isCovered: Boolean) = LaunchedEffect(thread, isCovered) { thread.cover(Cover.SHEET, isCovered) }

/** What a thread asks, over the list. It closes once nothing is left to answer. */
@Composable
private fun AnswerSheet(navigation: Navigation, thread: OpenThread) {
    val client = navigation.client
    val info = client.world?.threads?.find { it.id == thread.id }
    val asks = thread.asks
    val ask = asks.firstOrNull()
    var hadOne by remember(thread) { mutableStateOf(false) }
    val isOpening = thread.link == ThreadLink.Opening
    LaunchedEffect(thread, ask == null, isOpening) {
        if (ask != null) hadOne = true
        // The core began anew, and nobody answered.
        else if (isOpening) hadOne = false
        if (hadOne && ask == null) {
            delay(LINGER_MS)
            navigation.stopAnswering()
        }
    }
    Sheet(navigation::stopAnswering) {
        BoxWithConstraints {
            val tallest = maxHeight * ASK_SHARE
            Column(Modifier.imePadding().padding(bottom = 12.dp), verticalArrangement = Arrangement.spacedBy(14.dp)) {
                Row(Modifier.padding(start = SIDE, end = 6.dp), verticalAlignment = Alignment.CenterVertically) {
                    Column(Modifier.weight(1f)) {
                        Text(info?.shownTitle.orEmpty(), style = Look.title, maxLines = 2, overflow = TextOverflow.Ellipsis)
                        val place = info?.let { client.world?.placeOf(it) }.orEmpty()
                        Text(place, style = Look.small, color = Look.colors.dim)
                    }
                    Action("Open", Kind.QUIET) { navigation.open(thread.id) }
                }
                when {
                    ask != null -> AskPanel(ask, asks.size - 1, thread, tallest)
                    hadOne -> Text("Answered", Modifier.padding(SIDE), color = Look.colors.dim)
                    else -> {
                        val slow by rememberNow(everyMs = 1000)
                        val began = remember { slow }
                        Text(
                            if (slow - began < 8000) "Asking the machine…" else "The machine has not said yet what it asks.",
                            Modifier.padding(SIDE),
                            color = Look.colors.dim,
                        )
                    }
                }
            }
        }
    }
}

@Composable
private fun Held(navigation: Navigation, thread: Thread, back: () -> Unit) {
    val client = navigation.client
    var isDeleting by remember { mutableStateOf(false) }
    val close = { navigation.held = null }
    if (isDeleting) {
        Confirm(
            "Delete this thread?",
            listOf(thread.shownTitle, "Everything that was said in it is gone for good. The files it worked on stay."),
            "Delete",
            isDanger = true,
            close = close,
        ) {
            if (navigation.screen != null) back()
            client.delete(thread)
        }
        return
    }
    Sheet(close) {
        Column(Modifier.padding(horizontal = 4.dp).padding(bottom = 12.dp)) {
            Text(thread.shownTitle, Modifier.padding(horizontal = 12.dp, vertical = 4.dp), style = Look.title)
            if (!thread.isOnline) {
                Text("Its machine is offline.", Modifier.padding(horizontal = 12.dp, vertical = 4.dp), color = Look.colors.dim)
            }
            (navigation.screen as? Screen.InThread)?.thread?.takeIf { it.id == thread.id && it.link == ThreadLink.Ready }?.let { open ->
                Choice("Go back to an earlier prompt", "The agent forgets what came after it. Files stay as they are.") {
                    close()
                    open.rewind()
                }
                Choice("Earlier prompts", "Those sent on its machine, to write one again or to delete it.") {
                    close()
                    open.showHistory()
                }
                Choice("Show the plan", "And what to do with it, if the agent has one.") {
                    close()
                    open.showPlan()
                }
            }
            if (thread.isOnline && thread.hasWorker) {
                Choice("Stop it", "Ends what runs, in the background too. The next message goes on from there.") {
                    close()
                    client.stop(thread)
                }
            }
            Choice("Delete it", enabled = thread.isOnline, color = Look.colors.failed) { isDeleting = true }
        }
    }
}

@Composable
private fun NoticeView(notice: Notice?, opened: String?, hush: () -> Unit, modifier: Modifier, open: (String) -> Unit) {
    val colors = Look.colors
    val clipboard = LocalClipboardManager.current
    var shown by remember { mutableStateOf(notice) }
    LaunchedEffect(notice) {
        if (notice == null) return@LaunchedEffect
        shown = notice
        if (notice.isKept) return@LaunchedEffect
        delay(if (notice.isError) TROUBLE_MS else NOTICE_MS)
        hush()
    }
    AnimatedVisibility(notice != null, modifier.statusBarsPadding().padding(12.dp), enter = fadeIn(), exit = fadeOut()) {
        val said = shown ?: return@AnimatedVisibility
        Row(
            Modifier
                .fillMaxWidth()
                .clip(BLOCK)
                .background(if (said.isError) colors.failedTint else colors.high)
                .border(1.dp, if (said.isError) colors.failed.copy(alpha = 0.5f) else colors.line, BLOCK)
                // A text that is nowhere else is not closed by a tap on it.
                .clickable(!said.isKept, role = Role.Button, onClickLabel = "Dismiss", onClick = hush)
                .padding(start = 14.dp, end = 4.dp)
                .semantics { liveRegion = LiveRegionMode.Polite },
            verticalAlignment = Alignment.CenterVertically,
        ) {
            key(said) {
                val whole = Modifier.weight(1f).heightIn(max = NOTICE_HEIGHT).verticalScroll(rememberScrollState())
                SelectionContainer(whole) { Text(said.text, Modifier.padding(vertical = 13.dp), style = Look.small) }
            }
            if (said.isKept) {
                Column {
                    Action("Copy", Kind.QUIET) { clipboard.setText(AnnotatedString(said.text)) }
                    Action("Close", Kind.QUIET, onClick = hush)
                }
            }
            said.thread?.takeIf { it != opened }?.let { id ->
                Action("Open", Kind.QUIET) {
                    hush()
                    open(id)
                }
            }
        }
    }
}
