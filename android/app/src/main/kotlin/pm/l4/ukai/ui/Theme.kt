package pm.l4.ukai.ui

import androidx.compose.foundation.isSystemInDarkTheme
import androidx.compose.foundation.text.selection.LocalTextSelectionColors
import androidx.compose.foundation.text.selection.TextSelectionColors
import androidx.compose.material3.LocalContentColor
import androidx.compose.material3.LocalTextStyle
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.darkColorScheme
import androidx.compose.material3.lightColorScheme
import androidx.compose.runtime.Composable
import androidx.compose.runtime.CompositionLocalProvider
import androidx.compose.runtime.Immutable
import androidx.compose.runtime.staticCompositionLocalOf
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.text.TextStyle
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.sp

/** From makima's default theme. `needs` is the one accent, and only for what waits for the user. */
@Immutable
data class Colors(
    val background: Color,
    val raised: Color,
    val high: Color,
    val line: Color,
    val text: Color,
    val dim: Color,
    /** Something runs. */
    val alive: Color,
    val link: Color,
    val needs: Color,
    val needsFill: Color,
    val onNeedsFill: Color,
    val needsTint: Color,
    val needsLine: Color,
    val failed: Color,
    val failedTint: Color,
)

private val DARK = Colors(
    background = Color(0xFF120C0C),
    raised = Color(0xFF1B1313),
    high = Color(0xFF281C1C),
    line = Color(0xFF3A2A2A),
    text = Color(0xFFE9DEDE),
    dim = Color(0xFFAB9191),
    alive = Color(0xFFFF8080),
    link = Color(0xFFFFB08A),
    needs = Color(0xFFFFB08A),
    needsFill = Color(0xFFFFB08A),
    onNeedsFill = Color(0xFF2A1208),
    needsTint = Color(0xFF241711),
    needsLine = Color(0xFF6B4634),
    failed = Color(0xFFFF6B6B),
    failedTint = Color(0xFF2B1212),
)

private val LIGHT = Colors(
    background = Color(0xFFFBF6F4),
    raised = Color(0xFFF4ECE9),
    high = Color(0xFFEBDFDB),
    line = Color(0xFFDCCBC6),
    text = Color(0xFF2A1A1A),
    dim = Color(0xFF735858),
    alive = Color(0xFFD13B3B),
    link = Color(0xFF9A4318),
    needs = Color(0xFF9A4318),
    needsFill = Color(0xFFFFAD85),
    onNeedsFill = Color(0xFF2A1208),
    needsTint = Color(0xFFFFEDE3),
    needsLine = Color(0xFFE9B597),
    failed = Color(0xFFB3261E),
    failedTint = Color(0xFFFBE4E1),
)

private val LocalColors = staticCompositionLocalOf { DARK }

object Look {
    val colors: Colors @Composable get() = LocalColors.current

    val screenTitle = TextStyle(fontSize = 24.sp, lineHeight = 30.sp, fontWeight = FontWeight.SemiBold)
    val title = TextStyle(fontSize = 17.sp, lineHeight = 23.sp, fontWeight = FontWeight.Medium)
    val body = TextStyle(fontSize = 16.sp, lineHeight = 24.sp)
    val small = TextStyle(fontSize = 14.sp, lineHeight = 20.sp)
    val label = TextStyle(fontSize = 13.sp, lineHeight = 18.sp, fontWeight = FontWeight.Medium)
    val action = TextStyle(fontSize = 16.sp, lineHeight = 22.sp, fontWeight = FontWeight.SemiBold)
    val mono = TextStyle(fontSize = 13.sp, lineHeight = 19.sp, fontFamily = FontFamily.Monospace)
}

@Composable
fun UkaiTheme(isDark: Boolean = isSystemInDarkTheme(), content: @Composable () -> Unit) {
    val colors = if (isDark) DARK else LIGHT
    val scheme = (if (isDark) darkColorScheme() else lightColorScheme()).copy(
        primary = colors.text,
        onPrimary = colors.background,
        background = colors.background,
        onBackground = colors.text,
        surface = colors.background,
        onSurface = colors.text,
        onSurfaceVariant = colors.dim,
        surfaceContainerLow = colors.raised,
        surfaceContainer = colors.raised,
        surfaceTint = Color.Transparent,
        outline = colors.line,
        error = colors.failed,
    )
    MaterialTheme(colorScheme = scheme) {
        CompositionLocalProvider(
            LocalColors provides colors,
            LocalContentColor provides colors.text,
            LocalTextStyle provides Look.body,
            LocalTextSelectionColors provides TextSelectionColors(colors.needs, colors.needs.copy(alpha = 0.3f)),
            content = content,
        )
    }
}
