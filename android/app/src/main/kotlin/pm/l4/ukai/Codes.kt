package pm.l4.ukai

import com.google.zxing.BinaryBitmap
import com.google.zxing.DecodeHintType
import com.google.zxing.LuminanceSource
import com.google.zxing.PlanarYUVLuminanceSource
import com.google.zxing.ReaderException
import com.google.zxing.common.HybridBinarizer
import com.google.zxing.qrcode.QRCodeReader

private val HINTS = mapOf(DecodeHintType.TRY_HARDER to true)

/** The QR code in a picture of brightness, of which each row takes [rowBytes]. A dark terminal shows it light on dark. */
fun codeIn(light: ByteArray, rowBytes: Int, width: Int): String? {
    // The last row may come without its padding.
    val height = (light.size + rowBytes - width) / rowBytes
    val rows = ByteArray(width * height)
    for (row in 0 until height) light.copyInto(rows, row * width, row * rowBytes, row * rowBytes + width)
    val source = PlanarYUVLuminanceSource(rows, width, height, 0, 0, width, height, false)
    return read(source) ?: read(source.invert())
}

private fun read(source: LuminanceSource): String? = try {
    QRCodeReader().decode(BinaryBitmap(HybridBinarizer(source)), HINTS).text
} catch (_: ReaderException) {
    null
}
