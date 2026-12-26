package pm.l4.ukai

import android.content.Context
import android.security.keystore.KeyGenParameterSpec
import android.security.keystore.KeyPermanentlyInvalidatedException
import android.security.keystore.KeyProperties
import android.util.AtomicFile
import android.util.Log
import java.io.File
import java.io.FileNotFoundException
import java.io.IOException
import java.security.GeneralSecurityException
import java.security.KeyStore
import javax.crypto.AEADBadTagException
import javax.crypto.Cipher
import javax.crypto.KeyGenerator
import javax.crypto.SecretKey
import javax.crypto.spec.GCMParameterSpec
import net.ln4.ukai.core.Store
import net.ln4.ukai.core.StoreException

private const val KEYS = "AndroidKeyStore"
private const val KEY = "ukai"
private const val CIPHER = "AES/GCM/NoPadding"
private const val KEY_BITS = 256
private const val TAG_BITS = 128
private const val NONCE_BYTES = 12

/** The slot without which this phone is nobody's. */
private const val CORE = "ukai.core"

/** Where each slot of the core is. The first one was all there was once, and still has its name. */
private val FILES = mapOf(CORE to "phone", "ukai.drafts" to "drafts")

/**
 * The key of this phone, what it knows of the machines and what was not sent, encrypted by a key that
 * does not leave the phone's key store. The files are in no backup, and would be of no use in one.
 */
class SealedStore(private val context: Context) : Store {
    override fun load(): Map<String, String> =
        FILES.keys.mapNotNull { slot -> opened(slot)?.let { slot to it.decodeToString() } }.toMap()

    /** Drafts that cannot be read do not keep the rest from the core. */
    private fun opened(slot: String): ByteArray? = try {
        read(file(slot))
    } catch (error: StoreException) {
        if (slot == CORE) throw error
        Log.w("ukai", "$slot cannot be read", error)
        null
    }

    override fun save(slot: String, text: String?) {
        val file = file(slot)
        if (text == null) file.delete() else write(file, text.encodeToByteArray())
    }

    private fun file(slot: String) = AtomicFile(File(context.noBackupFilesDir, FILES.getValue(slot)))

    private fun read(file: AtomicFile): ByteArray? {
        val sealed = try {
            file.readFully()
        } catch (_: FileNotFoundException) {
            return null
        }
        return failing {
            val key = known() ?: throw StoreException.Gone("The key that sealed it is gone")
            try {
                val cipher = Cipher.getInstance(CIPHER)
                cipher.init(Cipher.DECRYPT_MODE, key, GCMParameterSpec(TAG_BITS, sealed, 0, NONCE_BYTES))
                cipher.doFinal(sealed, NONCE_BYTES, sealed.size - NONCE_BYTES)
            } catch (_: AEADBadTagException) {
                throw StoreException.Gone("Another key sealed it")
            } catch (_: KeyPermanentlyInvalidatedException) {
                throw StoreException.Gone("The key that sealed it is not valid any more")
            }
        }
    }

    private fun write(file: AtomicFile, bytes: ByteArray) {
        failing {
            val cipher = Cipher.getInstance(CIPHER)
            cipher.init(Cipher.ENCRYPT_MODE, known() ?: made())
            val stream = file.startWrite()
            try {
                stream.write(cipher.iv + cipher.doFinal(bytes))
                file.finishWrite(stream)
            } catch (error: Exception) {
                file.failWrite(stream)
                throw error
            }
        }
    }

    private fun known(): SecretKey? = KeyStore.getInstance(KEYS).run {
        load(null)
        getKey(KEY, null) as SecretKey?
    }

    private fun made(): SecretKey = KeyGenerator.getInstance(KeyProperties.KEY_ALGORITHM_AES, KEYS).run {
        val uses = KeyProperties.PURPOSE_ENCRYPT or KeyProperties.PURPOSE_DECRYPT
        init(
            KeyGenParameterSpec.Builder(KEY, uses)
                .setKeySize(KEY_BITS)
                .setBlockModes(KeyProperties.BLOCK_MODE_GCM)
                .setEncryptionPaddings(KeyProperties.ENCRYPTION_PADDING_NONE)
                .build(),
        )
        generateKey()
    }

    private inline fun <T> failing(work: () -> T): T = try {
        work()
    } catch (error: GeneralSecurityException) {
        throw StoreException.Failed("The key store of this phone failed: ${textOf(error)}")
    } catch (error: IOException) {
        throw StoreException.Failed("This phone cannot store it: ${textOf(error)}")
    }
}
