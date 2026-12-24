package pm.l4.ukai.ui

import androidx.camera.core.CameraSelector
import androidx.camera.core.ImageAnalysis
import androidx.camera.core.ImageProxy
import androidx.camera.core.Preview
import androidx.camera.lifecycle.ProcessCameraProvider
import androidx.camera.lifecycle.awaitInstance
import androidx.camera.view.PreviewView
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberUpdatedState
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.viewinterop.AndroidView
import androidx.core.content.ContextCompat
import androidx.lifecycle.compose.LocalLifecycleOwner
import com.google.zxing.BinaryBitmap
import com.google.zxing.DecodeHintType
import com.google.zxing.PlanarYUVLuminanceSource
import com.google.zxing.ReaderException
import com.google.zxing.common.HybridBinarizer
import com.google.zxing.qrcode.QRCodeReader
import java.util.concurrent.Executors

private val HINTS = mapOf(DecodeHintType.TRY_HARDER to true)

/** The camera, reading QR codes. [found] is called on the main thread, once for each picture with a code. */
@Composable
fun Scanner(modifier: Modifier, failed: (Exception) -> Unit, found: (String) -> Unit) {
    val context = LocalContext.current
    val owner = LocalLifecycleOwner.current
    val view = remember { PreviewView(context) }
    val worker = remember { Executors.newSingleThreadExecutor() }
    val tell by rememberUpdatedState(found)
    val main = remember { ContextCompat.getMainExecutor(context) }
    LaunchedEffect(owner) {
        try {
            val preview = Preview.Builder().build().apply { surfaceProvider = view.surfaceProvider }
            val analysis = ImageAnalysis.Builder().build()
            analysis.setAnalyzer(worker) { picture ->
                picture.use(::codeIn)?.let { text -> main.execute { tell(text) } }
            }
            val camera = ProcessCameraProvider.awaitInstance(context)
            camera.unbindAll()
            camera.bindToLifecycle(owner, CameraSelector.DEFAULT_BACK_CAMERA, preview, analysis)
        } catch (none: IllegalArgumentException) {
            failed(none)
        } catch (none: IllegalStateException) {
            failed(none)
        }
    }
    DisposableEffect(Unit) {
        onDispose {
            ProcessCameraProvider.getInstance(context).let { if (it.isDone) it.get().unbindAll() }
            worker.shutdown()
        }
    }
    AndroidView({ view }, modifier)
}

private fun codeIn(picture: ImageProxy): String? {
    val plane = picture.planes[0]
    val bytes = ByteArray(plane.buffer.remaining()).also(plane.buffer::get)
    val rows = minOf(picture.height, bytes.size / plane.rowStride)
    val light = PlanarYUVLuminanceSource(bytes, plane.rowStride, rows, 0, 0, picture.width, rows, false)
    return try {
        QRCodeReader().decode(BinaryBitmap(HybridBinarizer(light)), HINTS).text
    } catch (_: ReaderException) {
        null
    }
}
