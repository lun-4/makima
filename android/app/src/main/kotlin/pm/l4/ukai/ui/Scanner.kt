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
import java.util.concurrent.Executors
import kotlinx.coroutines.CancellationException
import pm.l4.ukai.codeIn

/** The camera, reading QR codes. [found] is called on the main thread, once for each picture with a code. */
@Composable
fun Scanner(modifier: Modifier, failed: (Exception) -> Unit, found: (String) -> Unit) {
    val context = LocalContext.current
    val owner = LocalLifecycleOwner.current
    val view = remember { PreviewView(context).apply { implementationMode = PreviewView.ImplementationMode.COMPATIBLE } }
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
        } catch (gone: CancellationException) {
            throw gone
        } catch (none: Exception) {
            failed(none)
        }
    }
    DisposableEffect(Unit) {
        onDispose {
            // It throws if the camera never started.
            runCatching { ProcessCameraProvider.getInstance(context).takeIf { it.isDone }?.get()?.unbindAll() }
            worker.shutdown()
        }
    }
    AndroidView({ view }, modifier)
}

private fun codeIn(picture: ImageProxy): String? {
    val plane = picture.planes[0]
    val light = ByteArray(plane.buffer.remaining()).also(plane.buffer::get)
    return codeIn(light, plane.rowStride, picture.width)
}
