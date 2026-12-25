package pm.l4.ukai

import android.content.ContentResolver
import android.graphics.Bitmap
import android.graphics.BitmapFactory
import android.net.Uri
import android.provider.OpenableColumns
import java.io.FileNotFoundException
import java.io.InputStream
import java.util.Base64
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import net.ln4.ukai.core.Action
import net.ln4.ukai.core.Attached
import net.ln4.ukai.core.ComposeAction
import net.ln4.ukai.core.CoreInterface
import net.ln4.ukai.core.ThreadAction
import org.json.JSONObject

/** The shorter side of a preview has at least so many pixels, if the picture has. */
private const val PREVIEW_PIXELS = 160

/** A picture that the user chose. [read] gives it in base64. */
class Chosen(val name: String, val type: String, val bytes: Long, val read: suspend () -> String)

/** The files that the user adds to messages. The core says which ones it takes, and gets those. */
class Pictures(private val core: CoreInterface, private val scope: CoroutineScope) {
    /** Those that the core did not take yet, by the id that it knows them by. */
    private val added = mutableMapOf<UInt, Chosen>()
    private var last = 0u

    fun attach(thread: String, picture: Chosen) {
        val id = ++last
        added[id] = picture
        tell(thread, ComposeAction.Attach(id, picture.name, picture.type, picture.bytes.toULong()))
    }

    /** Reads what the core took. */
    fun follow(thread: String, shown: List<Attached>) = shown.forEach { picture ->
        added.remove(picture.id)?.let { scope.launch { tell(thread, read(picture.id, it)) } }
    }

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
    Chosen(name.ifBlank { "image" }, getType(uri).orEmpty(), bytes ?: open(uri).use(::count)) {
        withContext(Dispatchers.IO) { Base64.getEncoder().encodeToString(open(uri).use(InputStream::readBytes)) }
    }
}

private fun ContentResolver.open(uri: Uri): InputStream =
    openInputStream(uri) ?: throw FileNotFoundException("the picture is gone")

private fun count(stream: InputStream): Long {
    val buffer = ByteArray(DEFAULT_BUFFER_SIZE)
    return generateSequence { stream.read(buffer).takeIf { it >= 0 } }.sumOf(Int::toLong)
}

/** A small one of what the core answers for a picture, or nothing if this phone cannot draw it. */
suspend fun preview(answer: String): Bitmap? = withContext(Dispatchers.Default) {
    val bytes = Base64.getDecoder().decode(JSONObject(answer).getString("data"))
    val size = BitmapFactory.Options().apply { inJustDecodeBounds = true }
    BitmapFactory.decodeByteArray(bytes, 0, bytes.size, size)
    val options = BitmapFactory.Options().apply {
        inSampleSize = maxOf(1, minOf(size.outWidth, size.outHeight) / PREVIEW_PIXELS)
    }
    BitmapFactory.decodeByteArray(bytes, 0, bytes.size, options)
}
