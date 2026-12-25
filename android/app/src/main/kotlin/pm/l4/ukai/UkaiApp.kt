package pm.l4.ukai

import android.app.Application
import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.os.Build
import kotlinx.coroutines.MainScope
import net.ln4.ukai.core.Core
import net.ln4.ukai.core.Native

class UkaiApp : Application() {
    private val scope = MainScope()
    private var made: Client? = null

    /** The one client of this process. A debug build can ask for a fake one, before any other was made. */
    fun client(makeFake: ((Context) -> Client)? = null): Client = made ?: (makeFake?.invoke(this) ?: real()).also {
        made = it
        watchNetwork(it)
    }

    private fun real(): Client {
        Native.installContext(this)
        return Client(scope) { Core(Build.MODEL, SealedStore(this), it) }
    }

    private fun watchNetwork(client: Client) {
        val changes = object : ConnectivityManager.NetworkCallback() {
            override fun onAvailable(network: Network) = client.network(true)

            override fun onLost(network: Network) = client.network(false)
        }
        val networks = getSystemService(ConnectivityManager::class.java)
        // Without a network there is no first call.
        if (networks.activeNetwork == null) client.network(false)
        networks.registerDefaultNetworkCallback(changes)
    }
}
