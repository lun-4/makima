package pm.l4.ukai

import com.google.zxing.BarcodeFormat
import com.google.zxing.qrcode.QRCodeWriter
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Test

private const val WIDTH = 480
private const val HEIGHT = 360
private const val PADDING = 32
private const val DARK: Byte = 30
private const val LIGHT: Byte = -40

class CodesTest {
    private val code = "ukai1" + "0123456789abcdef".repeat(6) + "https://relay.example./,192.168.1.2:4000,2001:db8::1:4001"

    /** As a camera gives it: wider rows than the picture, and a last one that is cut. */
    private fun picture(ink: Byte, paper: Byte): ByteArray {
        val drawn = QRCodeWriter().encode(code, BarcodeFormat.QR_CODE, HEIGHT, HEIGHT)
        val rowBytes = WIDTH + PADDING
        return ByteArray(rowBytes * HEIGHT - PADDING) { at ->
            val (x, y) = at % rowBytes to at / rowBytes
            if (x < HEIGHT && drawn[x, y]) ink else paper
        }
    }

    @Test
    fun a_code_is_read_whichever_side_of_it_is_dark() {
        assertEquals(code, codeIn(picture(DARK, LIGHT), WIDTH + PADDING, WIDTH))
        assertEquals(code, codeIn(picture(LIGHT, DARK), WIDTH + PADDING, WIDTH))
    }

    @Test
    fun a_picture_without_a_code_says_nothing() {
        assertNull(codeIn(ByteArray(WIDTH * HEIGHT) { LIGHT }, WIDTH, WIDTH))
    }
}
