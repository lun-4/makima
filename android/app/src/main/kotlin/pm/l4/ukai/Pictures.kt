package pm.l4.ukai

import android.content.ContentResolver
import android.graphics.Bitmap
import android.graphics.Color
import android.graphics.ImageDecoder
import android.graphics.PixelFormat
import android.graphics.PorterDuff
import android.net.Uri
import android.provider.OpenableColumns
import java.io.ByteArrayOutputStream
import java.io.FileNotFoundException
import java.io.IOException
import java.io.InputStream
import java.nio.ByteBuffer
import java.util.Base64
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import net.ln4.ukai.core.Action
import net.ln4.ukai.core.Attached
import net.ln4.ukai.core.ComposeAction
import net.ln4.ukai.core.CoreInterface
import net.ln4.ukai.core.ThreadAction
import org.json.JSONObject

/** The longer side of a preview, and of a picture that is made smaller. */
private const val PREVIEW_PIXELS = 320
private const val SENT_PIXELS = 2048
private const val JPEG = "image/jpeg"
private const val JPEG_QUALITY = 85

/** What goes out as it is, unless it is larger than this. Anything else that the phone can draw becomes a JPEG. */
private val SENT_TYPES = setOf("image/png", JPEG, "image/gif", "image/webp")
private const val SENT_BYTES = 2L shl 20

/** A picture that the user chose. [read] gives it in base64, and [preview] a small one if there is any. */
class Chosen(
    val name: String,
    val type: String,
    val bytes: Long,
    val read: suspend () -> String,
    val preview: suspend () -> Bitmap? = { null },
)

/** The files that the user adds to messages. The core says which ones it takes, and gets those. */
class Pictures(
    private val core: CoreInterface,
    private val scope: CoroutineScope,
    private val worker: CoroutineDispatcher,
) {
    /** By the id that the core knows them by. */
    private val chosen = mutableMapOf<UInt, Chosen>()

    /** Those that the core did not take yet. */
    private val added = mutableSetOf<UInt>()
    private var last = 0u

    /** Several at once may not fit into the memory of the app. */
    private val reading = Mutex()

    fun attach(thread: String, picture: Chosen) {
        val id = ++last
        chosen[id] = picture
        added += id
        tell(thread, ComposeAction.Attach(id, picture.name.whole(), picture.type, picture.bytes.toULong()))
    }

    /** Reads what the core took. */
    fun follow(thread: String, shown: List<Attached>) = shown.forEach { (id) ->
        val picture = chosen[id]
        if (picture != null && added.remove(id)) {
            scope.launch { reading.withLock { withContext(worker) { tell(thread, read(id, picture)) } } }
        }
    }

    /** Nothing if it did not come from here, or cannot be drawn. */
    suspend fun preview(id: UInt): Bitmap? = chosen[id]?.preview?.invoke()

    private suspend fun read(id: UInt, picture: Chosen): ComposeAction = try {
        ComposeAction.Attached(id, picture.read())
    } catch (gone: CancellationException) {
        throw gone
    } catch (error: Exception) {
        ComposeAction.Unreadable(id, textOf(error))
    }

    private fun tell(thread: String, action: ComposeAction) =
        core.act(Action.Thread(thread, ThreadAction.Compose(action)))
}

suspend fun ContentResolver.chosen(uri: Uri): Chosen = withContext(Dispatchers.IO) {
    var name = ""
    var bytes: Long? = null
    query(uri, arrayOf(OpenableColumns.DISPLAY_NAME, OpenableColumns.SIZE), null, null, null)?.use {
        if (it.moveToFirst()) {
            name = it.getString(0).orEmpty()
            bytes = if (it.isNull(1)) null else it.getLong(1)
        }
    }
    val type = getType(uri).orEmpty()
    val length = bytes ?: open(uri).use(::count)
    val source = ImageDecoder.createSource(this@chosen, uri)
    val preview: suspend () -> Bitmap? = { drawn(source) }
    val shownName = name.ifBlank { "image" }
    if (ImageDecoder.isMimeTypeSupported(type) && (type !in SENT_TYPES || length > SENT_BYTES)) {
        // How large it was does not matter any more, and how large it gets is not known yet.
        Chosen(shownName, JPEG, 0, { withContext(Dispatchers.IO) { base64(jpeg(source)) } }, preview)
    } else {
        val read: suspend () -> String = { withContext(Dispatchers.IO) { base64(open(uri).use(InputStream::readBytes)) } }
        Chosen(shownName, type, length, read, preview)
    }
}

private fun ContentResolver.open(uri: Uri): InputStream =
    openInputStream(uri) ?: throw FileNotFoundException("the picture is gone")

private fun count(stream: InputStream): Long {
    val buffer = ByteArray(DEFAULT_BUFFER_SIZE)
    return generateSequence { stream.read(buffer).takeIf { it >= 0 } }.sumOf(Int::toLong)
}

private fun base64(bytes: ByteArray): String = Base64.getEncoder().encodeToString(bytes)

private fun jpeg(source: ImageDecoder.Source): ByteArray {
    val picture = decode(source, SENT_PIXELS)
    val bytes = ByteArrayOutputStream()
    picture.compress(Bitmap.CompressFormat.JPEG, JPEG_QUALITY, bytes)
    picture.recycle()
    return bytes.toByteArray()
}

/** The right way up, and with no side longer than [most]. What can be seen through is white, as a JPEG has no such thing. */
private fun decode(source: ImageDecoder.Source, most: Int): Bitmap =
    ImageDecoder.decodeBitmap(source) { decoder, info, _ ->
        val (width, height) = info.size.width to info.size.height
        val longer = maxOf(width, height)
        if (longer > most) decoder.setTargetSize(maxOf(1, width * most / longer), maxOf(1, height * most / longer))
        decoder.allocator = ImageDecoder.ALLOCATOR_SOFTWARE
        decoder.setPostProcessor { canvas ->
            canvas.drawColor(Color.WHITE, PorterDuff.Mode.DST_OVER)
            PixelFormat.OPAQUE
        }
    }

private suspend fun drawn(source: ImageDecoder.Source): Bitmap? = withContext(Dispatchers.IO) {
    try {
        decode(source, PREVIEW_PIXELS)
    } catch (_: IOException) {
        null
    } catch (_: SecurityException) {
        null
    }
}

/** A small one of what the core answers for a picture, or nothing if this phone cannot draw it. */
suspend fun preview(answer: String): Bitmap? = withContext(Dispatchers.Default) {
    val bytes = Base64.getDecoder().decode(JSONObject(answer).getString("data"))
    drawn(ImageDecoder.createSource(ByteBuffer.wrap(bytes)))
}
