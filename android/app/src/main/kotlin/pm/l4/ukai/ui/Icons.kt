package pm.l4.ukai.ui

import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.SolidColor
import androidx.compose.ui.graphics.StrokeCap
import androidx.compose.ui.graphics.StrokeJoin
import androidx.compose.ui.graphics.vector.ImageVector
import androidx.compose.ui.graphics.vector.addPathNodes
import androidx.compose.ui.unit.dp

private const val GRID = 24f

private fun icon(name: String, path: String, isFilled: Boolean = false, mirrors: Boolean = false): ImageVector =
    ImageVector.Builder(name, GRID.dp, GRID.dp, GRID, GRID, autoMirror = mirrors)
        .addPath(
            pathData = addPathNodes(path),
            fill = if (isFilled) SolidColor(Color.Black) else null,
            stroke = SolidColor(Color.Black),
            strokeLineWidth = 1.8f,
            strokeLineCap = StrokeCap.Round,
            strokeLineJoin = StrokeJoin.Round,
        )
        .build()

object Icons {
    val back = icon("back", "M15 5 L8 12 L15 19", mirrors = true)
    val up = icon("up", "M12 19 V5 M6 11 L12 5 L18 11")
    val down = icon("down", "M12 5 V19 M6 13 L12 19 L18 13")
    val open = icon("open", "M9 6 L15 12 L9 18", mirrors = true)
    val unfold = icon("unfold", "M6 9 L12 15 L18 9")
    val stop = icon("stop", "M8 8 H16 V16 H8 Z", isFilled = true)
    val plus = icon("plus", "M12 5 V19 M5 12 H19")
    val more = icon("more", "M12 5 V5.01 M12 12 V12.01 M12 19 V19.01")
    val close = icon("close", "M6 6 L18 18 M18 6 L6 18")
    val check = icon("check", "M5 12.5 L10 17.5 L19 7")
    val copy = icon("copy", "M9 9 H19 V19 H9 Z M15 9 V5 H5 V15 H9")
    val edit = icon("edit", "M5 19 L6 15 L16 5 L19 8 L9 18 Z M14 7 L17 10")
    val delete = icon("delete", "M5 7 H19 M9 7 V4.5 H15 V7 M7 7 L8 19.5 H16 L17 7 M10.5 10.5 V16 M13.5 10.5 V16")
    val folder = icon("folder", "M4 6 H10 L12 8.5 H20 V18.5 H4 Z")
    val machine = icon("machine", "M4 5 H20 V16 H4 Z M9 20 H15 M12 16 V20")
    val phone = icon("phone", "M7.5 3.5 H16.5 V20.5 H7.5 Z M11 17.5 H13")
    val model = icon("model", "M12 4 L13.8 10.2 L20 12 L13.8 13.8 L12 20 L10.2 13.8 L4 12 L10.2 10.2 Z")
}
