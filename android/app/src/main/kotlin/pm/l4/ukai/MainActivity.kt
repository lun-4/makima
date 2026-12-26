package pm.l4.ukai

import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.activity.viewModels
import androidx.lifecycle.createSavedStateHandle
import androidx.lifecycle.viewmodel.initializer
import androidx.lifecycle.viewmodel.viewModelFactory
import pm.l4.ukai.ui.App
import pm.l4.ukai.ui.UkaiTheme

class MainActivity : ComponentActivity() {
    private val client by lazy { (application as UkaiApp).client(fakeFor(intent)) }
    private val navigation by viewModels<Navigation> {
        viewModelFactory { initializer { Navigation(client, createSavedStateHandle()) } }
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        enableEdgeToEdge()
        if (savedInstanceState == null) begin(intent, navigation)
        setContent { UkaiTheme { App(navigation) } }
    }

    override fun onStart() {
        super.onStart()
        client.start()
    }

    override fun onStop() {
        super.onStop()
        if (!isChangingConfigurations) client.stop()
    }
}
