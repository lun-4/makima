package pm.l4.ukai.ui

import androidx.activity.compose.rememberLauncherForActivityResult
import androidx.activity.result.PickVisualMediaRequest
import androidx.activity.result.contract.ActivityResultContracts.PickMultipleVisualMedia
import androidx.activity.result.contract.ActivityResultContracts.PickVisualMedia
import androidx.compose.foundation.Image
import androidx.compose.foundation.background
import androidx.compose.foundation.border
import androidx.compose.foundation.clickable
import androidx.compose.foundation.horizontalScroll
import androidx.compose.foundation.interaction.DragInteraction
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.BoxWithConstraints
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.PaddingValues
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.imePadding
import androidx.compose.foundation.layout.navigationBarsPadding
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.statusBarsPadding
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.LazyListState
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.lazy.rememberLazyListState
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.text.KeyboardOptions
import androidx.compose.foundation.text.selection.SelectionContainer
import androidx.compose.material3.Icon
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.SideEffect
import androidx.compose.runtime.derivedStateOf
import androidx.compose.runtime.getValue
import androidx.compose.runtime.key
import androidx.compose.runtime.mutableStateMapOf
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.produceState
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberUpdatedState
import androidx.compose.runtime.setValue
import androidx.compose.runtime.snapshotFlow
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.ImageBitmap
import androidx.compose.ui.graphics.asImageBitmap
import androidx.compose.ui.layout.ContentScale
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.semantics.LiveRegionMode
import androidx.compose.ui.semantics.Role
import androidx.compose.ui.semantics.contentDescription
import androidx.compose.ui.semantics.liveRegion
import androidx.compose.ui.semantics.semantics
import androidx.compose.ui.text.font.FontStyle
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.input.KeyboardCapitalization
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.Dp
import androidx.compose.ui.unit.dp
import net.ln4.ukai.core.Answers
import net.ln4.ukai.core.Attached
import net.ln4.ukai.core.Contact
import net.ln4.ukai.core.DialogKind
import net.ln4.ukai.core.Item
import net.ln4.ukai.core.Live
import net.ln4.ukai.core.Thread
import net.ln4.ukai.core.ThreadLink
import net.ln4.ukai.core.ThreadState
import net.ln4.ukai.core.ToolState
import pm.l4.ukai.Client
import pm.l4.ukai.Follow
import pm.l4.ukai.OpenThread
import pm.l4.ukai.Row as Line
import pm.l4.ukai.duration
import pm.l4.ukai.lostWords
import pm.l4.ukai.placeOf
import pm.l4.ukai.rows
import pm.l4.ukai.shownTitle

private const val ASK_SHARE = 0.32f
private const val WAITING_SHARE = 0.26f
private const val WAITING_LINES = 2
private const val RUNNING_LINES = 3
private const val THOUGHT_LINES = 3
/** The items before these are fetched while the reader is so near. */
private const val NEAR_LINES = 8
/** Beyond the end of any item. The list stops at its own end, but only if the item itself is there. */
private const val PAST_END = 1_000_000

@Composable
fun ThreadScreen(client: Client, thread: OpenThread, back: () -> Unit, hold: (Thread) -> Unit) {
    val info = client.world?.threads?.find { it.id == thread.id }
    // Out here, as an ask takes the place of the composer while the user picks.
    val files = LocalContext.current.contentResolver
    val picker = rememberLauncherForActivityResult(PickMultipleVisualMedia()) { client.attach(thread, files, it) }
    BoxWithConstraints(Modifier.fillMaxSize().background(Look.colors.background).statusBarsPadding()) {
        val tallestAsk = maxHeight * ASK_SHARE
        val tallestWaiting = maxHeight * WAITING_SHARE
        Column {
            TopBar(
                title = {
                    Text(thread.title.ifBlank { info?.shownTitle.orEmpty() }, style = Look.title, maxLines = 1, overflow = TextOverflow.Ellipsis)
                    val place = info?.let { client.world?.placeOf(it) }.orEmpty()
                    Text(place, style = Look.small, color = Look.colors.dim, maxLines = 1, overflow = TextOverflow.Ellipsis)
                },
                back = back,
            ) { info?.let { IconAction(Icons.more, "Go back, stop or delete") { hold(it) } } }
            LinkLine(client, thread)
            Agents(thread)
            key(thread.agent) { Transcript(thread, Modifier.weight(1f)) }
            Waiting(thread, maxHeight = tallestWaiting)
            Bottom(client, thread, info, tallestAsk) { picker.launch(PickVisualMediaRequest(PickVisualMedia.ImageOnly)) }
        }
    }
}

@Composable
private fun LinkLine(client: Client, thread: OpenThread) {
    val contact = client.contact
    if (contact !is Contact.Connected || !client.hasNetwork) return ContactLine(client)
    when (val link = thread.link) {
        is ThreadLink.Lost -> {
            val now by rememberNow(everyMs = 1000)
            Banner(lostWords(link.reason, link.since, now), isLive = true)
        }
        ThreadLink.Opening, ThreadLink.Ready, ThreadLink.ReadOnly -> Unit
    }
}

/** Whose conversation is on screen, once more than one agent said something. */
@Composable
private fun Agents(thread: OpenThread) {
    if (thread.agents.size < 2) return
    Row(
        Modifier.fillMaxWidth().horizontalScroll(rememberScrollState()).padding(horizontal = SIDE, vertical = 2.dp),
        horizontalArrangement = Arrangement.spacedBy(8.dp),
    ) {
        thread.agents.forEachIndexed { index, agent ->
            val name = agent.name.ifBlank { if (index == 0) "Main" else "Agent $index" }
            Chip(name, isOn = agent.id == thread.agent) { thread.turnTo(agent) }
        }
    }
}

@Composable
private fun Transcript(thread: OpenThread, modifier: Modifier) {
    val list = rememberLazyListState()
    var follow by remember { mutableStateOf(Follow()) }
    val isWorking = thread.status.isWorking
    // To fold while the user reads would pull the text away.
    val lines = remember(thread.conversation, isWorking, follow.isFollowing) {
        rows(thread.conversation, foldNewest = !isWorking && follow.isFollowing)
    }
    val unfolded = remember { mutableStateMapOf<String, Boolean>() }
    // Everything but the lines is in one item after them.
    val end = lines.size
    FollowEnd(list, end, follow, { follow = it }, lines, thread.live, thread.waiting.sending, thread.status)
    FetchEarlier(list, thread)
    Box(modifier.fillMaxWidth()) {
        if (thread.conversation.items.isEmpty() && thread.link is ThreadLink.Opening) {
            Text("Opening…", Modifier.align(Alignment.Center), color = Look.colors.dim)
        }
        LazyColumn(
            Modifier.fillMaxSize(),
            list,
            contentPadding = PaddingValues(horizontal = SIDE, vertical = 12.dp),
            verticalArrangement = Arrangement.spacedBy(10.dp),
        ) {
            items(lines, key = { it.key }) { line ->
                when (line) {
                    is Line.Single -> ItemView(line.item, thread, line.key, unfolded)
                    is Line.Calls -> CallsView(line, thread, unfolded)
                }
            }
            item(key = "end") { End(thread) }
        }
        if (!follow.isFollowing && list.canScrollForward) {
            NewBelow(follow.hasNews, Modifier.align(Alignment.BottomCenter)) {
                follow = Follow()
                list.requestScrollToItem(end, PAST_END)
            }
        }
    }
}

@Composable
private fun FetchEarlier(list: LazyListState, thread: OpenThread) {
    val isNear by remember(list) { derivedStateOf { list.firstVisibleItemIndex < NEAR_LINES } }
    val first = thread.conversation.first
    LaunchedEffect(thread, isNear, first) { if (isNear && first > 0) thread.earlier() }
}

/** Keeps the end in sight while the transcript, or the keyboard, grows. */
@Composable
private fun FollowEnd(list: LazyListState, end: Int, follow: Follow, change: (Follow) -> Unit, vararg content: Any?) {
    val key = content.toList()
    var seen by remember { mutableStateOf<List<Any?>>(emptyList()) }
    SideEffect {
        if (seen == key) return@SideEffect
        seen = key
        if (follow.isFollowing) {
            // A request would take the list out of the user's hand.
            if (!list.isScrollInProgress) list.requestScrollToItem(end, PAST_END)
        } else if (!follow.hasNews) {
            change(follow.grew())
        }
    }
    val now = rememberUpdatedState(follow)
    val last = rememberUpdatedState(end)
    LaunchedEffect(list) {
        // On its own, as a short drag can be over before the state below is looked at.
        list.interactionSource.interactions.collect {
            if (it is DragInteraction.Start) change(now.value.scrolled(byUser = true, atEnd = false))
        }
    }
    LaunchedEffect(list) {
        var wasScrolling = false
        snapshotFlow { list.isScrollInProgress to !list.canScrollForward }.collect { (isScrolling, isAtEnd) ->
            val next = now.value.scrolled(byUser = isScrolling || wasScrolling, isAtEnd)
            wasScrolling = isScrolling
            if (next != now.value) change(next)
        }
    }
    LaunchedEffect(list) {
        snapshotFlow { list.layoutInfo.viewportSize }.collect {
            if (now.value.isFollowing) list.requestScrollToItem(last.value, PAST_END)
        }
    }
}

@Composable
private fun NewBelow(hasNews: Boolean, modifier: Modifier, jump: () -> Unit) {
    val colors = Look.colors
    Row(
        modifier
            .padding(bottom = 10.dp)
            .clip(CircleShape)
            .background(colors.high)
            .border(1.dp, colors.line, CircleShape)
            .clickable(role = Role.Button, onClick = jump)
            .padding(horizontal = 16.dp, vertical = 11.dp),
        horizontalArrangement = Arrangement.spacedBy(8.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        Icon(Icons.down, if (hasNews) null else "To the end", Modifier.size(18.dp))
        if (hasNews) Text("New below", style = Look.label)
    }
}

@Composable
private fun ItemView(item: Item, thread: OpenThread, key: String, unfolded: MutableMap<String, Boolean>) {
    val colors = Look.colors
    val isOpen = unfolded[key] == true
    val toggle = { unfolded[key] = !isOpen }
    when (item) {
        is Item.User -> UserBlock(item.text, item.pictures.toInt())
        is Item.Agent -> SelectionContainer { Markdown(item.text, Modifier.padding(vertical = 4.dp)) }
        is Item.Thinking -> Thought(item.text, isOpen, toggle)
        is Item.Note -> Text(
            item.text,
            Modifier.padding(vertical = 4.dp),
            style = Look.small,
            color = if (item.isError) colors.failed else colors.dim,
        )
        is Item.Tool -> Call(item, thread, isOpen, toggle)
        // Only for a screen that draws what makima does.
        is Item.Milestone -> Unit
    }
}

private fun imageCount(images: Int): String? = when (images) {
    0 -> null
    1 -> "1 image"
    else -> "$images images"
}

@Composable
private fun UserBlock(text: String, images: Int = 0, note: String? = null) {
    val colors = Look.colors
    Column(
        Modifier.padding(vertical = 6.dp).fillMaxWidth().background(colors.high, BLOCK).padding(horizontal = 14.dp, vertical = 11.dp),
    ) {
        if (text.isNotEmpty()) SelectionContainer { Text(text) }
        imageCount(images)?.let { Text(it, style = Look.small, color = colors.dim) }
        note?.let { Text(it, Modifier.padding(top = 4.dp), style = Look.label, color = colors.dim) }
    }
}

@Composable
private fun Thought(text: String, isOpen: Boolean, toggle: () -> Unit) {
    val words = remember(text) { text.trim().replace("**", "") }
    Text(
        if (isOpen) words else words.lineSequence().first(),
        Modifier.fillMaxWidth().clip(BLOCK).clickable(onClickLabel = if (isOpen) "Fold" else "Unfold", onClick = toggle).padding(vertical = 5.dp),
        style = Look.small.copy(fontStyle = FontStyle.Italic),
        color = Look.colors.dim,
        maxLines = if (isOpen) Int.MAX_VALUE else 1,
        overflow = TextOverflow.Ellipsis,
    )
}

@Composable
private fun CallsView(line: Line.Calls, thread: OpenThread, unfolded: MutableMap<String, Boolean>) {
    val colors = Look.colors
    val isOpen = unfolded[line.key] == true
    Column {
        Row(
            Modifier
                .fillMaxWidth()
                .clip(BLOCK)
                .clickable(onClickLabel = if (isOpen) "Fold" else "Unfold") { unfolded[line.key] = !isOpen }
                .padding(vertical = 8.dp),
            verticalAlignment = Alignment.CenterVertically,
        ) {
            Text("${line.calls} calls", style = Look.small, color = colors.dim)
            if (line.failed > 0) Text("  ${line.failed} failed", style = Look.small, color = colors.failed)
            Icon(if (isOpen) Icons.unfold else Icons.open, null, Modifier.padding(start = 6.dp).size(16.dp), tint = colors.dim)
        }
        if (isOpen) {
            Column(Modifier.padding(start = 12.dp), verticalArrangement = Arrangement.spacedBy(4.dp)) {
                line.items.forEachIndexed { index, item -> ItemView(item, thread, "${line.key} $index", unfolded) }
            }
        }
    }
}

@Composable
private fun Call(tool: Item.Tool, thread: OpenThread, isOpen: Boolean, toggle: () -> Unit) {
    val colors = Look.colors
    val hasFailed = tool.state == ToolState.FAILED
    val isRunning = tool.state == ToolState.RUNNING
    val ink = if (hasFailed) colors.failed else colors.dim
    Column {
        Row(
            Modifier
                .fillMaxWidth()
                .clip(BLOCK)
                .clickable(onClickLabel = if (isOpen) "Fold" else "Show the output", onClick = toggle)
                .padding(vertical = 7.dp)
                .semantics(mergeDescendants = true) { if (hasFailed) contentDescription = "Failed: ${tool.name} ${tool.header}" },
            horizontalArrangement = Arrangement.spacedBy(8.dp),
            verticalAlignment = Alignment.CenterVertically,
        ) {
            if (isRunning) Alive(8.dp)
            Text(tool.name, style = Look.mono, color = ink, fontWeight = FontWeight.Bold)
            Text(
                tool.header,
                Modifier.weight(1f),
                style = Look.small,
                color = if (hasFailed) colors.failed else colors.text,
                maxLines = if (isOpen) Int.MAX_VALUE else 1,
                overflow = TextOverflow.Ellipsis,
            )
            tool.durationMs?.let(::duration)?.let { Text(it, style = Look.label, color = colors.dim) }
        }
        if (isRunning && !isOpen && tool.lines.isNotEmpty()) {
            Column(Modifier.padding(start = 16.dp, bottom = 4.dp)) {
                tool.lines.takeLast(RUNNING_LINES).forEach {
                    Text(it, style = Look.mono, color = colors.dim, maxLines = 1, overflow = TextOverflow.Ellipsis)
                }
            }
        }
        if (isOpen) CallBody(tool, thread)
    }
}

@Composable
private fun CallBody(tool: Item.Tool, thread: OpenThread) {
    val colors = Look.colors
    DisposableEffect(thread, tool.call) {
        thread.look(tool.call, isSeen = true)
        onDispose { thread.look(tool.call, isSeen = false) }
    }
    val shown = thread.bodies[tool.call] ?: tool.lines.joinToString("\n")
    Box(Modifier.fillMaxWidth().background(colors.raised, BLOCK).border(1.dp, colors.line, BLOCK).padding(12.dp)) {
        if (shown.isBlank()) Text("No output", style = Look.small, color = colors.dim) else SelectionContainer { Output(shown) }
    }
}

/** What is not in the journal yet. */
@Composable
private fun End(thread: OpenThread) {
    val colors = Look.colors
    val (live, status) = thread.live to thread.status
    Column(verticalArrangement = Arrangement.spacedBy(10.dp)) {
        if (live.thinking.isNotBlank() && live.text.isBlank()) LiveThought(live)
        if (live.text.isNotBlank()) Markdown(live.text, Modifier.padding(vertical = 4.dp))
        live.coming.forEach {
            Row(horizontalArrangement = Arrangement.spacedBy(8.dp), verticalAlignment = Alignment.CenterVertically) {
                Alive(8.dp)
                Text(it, style = Look.mono, color = colors.dim, fontWeight = FontWeight.Bold)
            }
        }
        live.retry?.let { Text(it, style = Look.small, color = colors.failed) }
        val isQuiet = live.text.isBlank() && live.thinking.isBlank() && live.retry == null && live.coming.isEmpty()
        val isCalling = (thread.conversation.items.lastOrNull() as? Item.Tool)?.state == ToolState.RUNNING
        if (status.isWorking && isQuiet && !isCalling && thread.asks.isEmpty()) {
            Row(
                Modifier.padding(vertical = 5.dp).semantics(mergeDescendants = true) { liveRegion = LiveRegionMode.Polite },
                horizontalArrangement = Arrangement.spacedBy(8.dp),
                verticalAlignment = Alignment.CenterVertically,
            ) {
                Alive(8.dp)
                Text("Working", style = Look.small, color = colors.dim)
            }
        }
        status.failure?.let {
            Text(
                it,
                Modifier.fillMaxWidth().background(colors.failedTint, BLOCK).padding(horizontal = 14.dp, vertical = 11.dp),
                color = colors.failed,
            )
        }
        thread.waiting.sending.forEach { UserBlock(it, note = "Sending…") }
    }
}

/**
 * What the agent does not have yet. It is right above the field, in reach of a thumb, and the newest
 * is at the lower edge: what goes in leaves at the upper one, and moves nothing under a finger.
 */
@Composable
private fun Waiting(thread: OpenThread, maxHeight: Dp) {
    val waiting = thread.waiting.queued
    if (waiting.isEmpty()) return
    val colors = Look.colors
    LazyColumn(
        Modifier.fillMaxWidth().topLine(colors.line).background(colors.raised).heightIn(max = maxHeight),
        reverseLayout = true,
        contentPadding = PaddingValues(vertical = 4.dp),
    ) {
        items(waiting.asReversed(), key = { it.id }) { entry ->
            val spoken = entry.text.ifBlank { "the images" }
            Row(Modifier.padding(start = SIDE, end = 8.dp), verticalAlignment = Alignment.CenterVertically) {
                Column(Modifier.weight(1f).padding(vertical = 6.dp).semantics(mergeDescendants = true) {}) {
                    if (entry.text.isNotBlank()) Text(entry.text, maxLines = WAITING_LINES, overflow = TextOverflow.Ellipsis)
                    val notes = listOfNotNull(entry.goesIn, imageCount(entry.pictures.toInt()))
                    if (notes.isNotEmpty()) Text(notes.joinToString(", "), style = Look.label, color = colors.dim)
                }
                IconAction(Icons.edit, "Edit: $spoken", enabled = !thread.waiting.isMoving) { thread.edit(entry) }
                IconAction(Icons.delete, "Delete: $spoken", enabled = !thread.waiting.isMoving) { thread.delete(entry) }
            }
        }
    }
}

@Composable
private fun LiveThought(live: Live) {
    Row(horizontalArrangement = Arrangement.spacedBy(8.dp)) {
        Box(Modifier.padding(top = 6.dp)) { Alive(8.dp) }
        Text(
            live.thinking.trim().replace("**", "").lines().filter(String::isNotBlank).takeLast(THOUGHT_LINES).joinToString("\n"),
            style = Look.small.copy(fontStyle = FontStyle.Italic),
            color = Look.colors.dim,
        )
    }
}

@Composable
private fun Bottom(client: Client, thread: OpenThread, info: Thread?, tallestAsk: Dp, pick: () -> Unit) {
    val colors = Look.colors
    val asks = thread.asks
    val inset = Modifier.navigationBarsPadding().imePadding()
    // What comes up by itself does not take the field away in the middle of a word.
    val isWriting = thread.answers == Answers.WRITING
    val ask = asks.firstOrNull().takeUnless { isWriting }
    val dialog = thread.dialog?.takeUnless { isWriting && it.kind == DialogKind.PLAN }
    if (ask != null || dialog != null) {
        val shape = RoundedCornerShape(topStart = 22.dp, topEnd = 22.dp)
        // A border on the upper side only, along the round corners.
        val edge = Modifier.background(colors.needsLine, shape).padding(top = 1.5.dp)
        Column(edge.background(colors.raised, shape).then(inset).padding(top = 18.dp, bottom = 8.dp)) {
            if (ask != null) AskPanel(ask, asks.size - 1, thread, tallestAsk) else dialog?.let { DialogPanel(it, thread, tallestAsk) }
        }
        return
    }
    val copying = info?.state as? ThreadState.Copying
    Column(Modifier.topLine(colors.line).then(inset)) {
        if (thread.link == ThreadLink.ReadOnly) {
            Text("The folder of this thread is gone, so it can only be read.", Modifier.padding(SIDE), style = Look.small, color = colors.dim)
        } else {
            if (isWriting) Banner("The agent waits for you. Pause, and you can answer.", isLive = true)
            if (copying != null) Banner("The project is on its way. Messages wait for it.", isLive = true)
            Composer(client, thread, pick)
        }
    }
}

@Composable
private fun AttachedPicture(picture: Attached, thread: OpenThread) {
    val shown by produceState<ImageBitmap?>(null, thread, picture.id, picture.isRead) {
        if (picture.isRead) value = thread.preview(picture)?.asImageBitmap()
    }
    val name = picture.name.ifBlank { "Image" }
    Row(horizontalArrangement = Arrangement.spacedBy(6.dp), verticalAlignment = Alignment.CenterVertically) {
        shown?.let { Image(it, null, Modifier.size(48.dp).clip(BLOCK), contentScale = ContentScale.Crop) }
        Chip(if (picture.isRead) name else "Reading $name…", Icons.delete) { thread.detach(picture) }
    }
}

@Composable
private fun Composer(client: Client, thread: OpenThread, pick: () -> Unit) {
    val colors = Look.colors
    val canSend = !thread.isHeld && (thread.writing.value.text.isNotBlank() || thread.pictures.isNotEmpty())
    val isWorking = thread.status.isWorking
    thread.waiting.leaving?.let { command ->
        Row(
            Modifier.fillMaxWidth().padding(start = SIDE, end = SIDE, top = 4.dp),
            horizontalArrangement = Arrangement.spacedBy(8.dp),
            verticalAlignment = Alignment.CenterVertically,
        ) {
            Text("Waiting for $command, which may open another thread with what you write", Modifier.weight(1f), style = Look.small, color = colors.dim)
            Chip("Write here", Icons.edit, onClick = thread::stay)
        }
    }
    if (thread.choices.isNotEmpty()) Choices(thread.choices, take = thread::choose)
    if (thread.pictures.isNotEmpty()) {
        Row(
            Modifier.fillMaxWidth().horizontalScroll(rememberScrollState()).padding(start = SIDE, end = SIDE, top = 4.dp),
            horizontalArrangement = Arrangement.spacedBy(8.dp),
            verticalAlignment = Alignment.CenterVertically,
        ) {
            if (thread.isHeld) Chip("Go on writing", Icons.edit, onClick = thread::unhold)
            thread.pictures.forEach { AttachedPicture(it, thread) }
        }
    }
    Row(Modifier.padding(start = 4.dp, end = 8.dp, top = 8.dp, bottom = 8.dp), verticalAlignment = Alignment.Bottom) {
        IconAction(Icons.plus, "Attach images", enabled = !thread.isHeld) {
            pick()
        }
        Field(
            thread.writing.value,
            thread.writing::type,
            if (isWorking) "Say more" else "Message",
            Modifier.weight(1f),
            options = KeyboardOptions(capitalization = KeyboardCapitalization.Sentences),
            readOnly = thread.isHeld || !thread.writing.isReady,
        )
        if (isWorking) IconAction(Icons.stop, "Stop", Modifier.padding(start = 4.dp), fill = colors.high, onClick = thread::cancel)
        // It keeps its place, or a second tap on it would stop the turn that the first one began.
        IconAction(
            Icons.up,
            "Send",
            Modifier.padding(start = 4.dp),
            tint = if (canSend) colors.background else colors.dim,
            fill = if (canSend) colors.text else colors.high,
            enabled = canSend,
            onClick = thread::send,
        )
    }
}
