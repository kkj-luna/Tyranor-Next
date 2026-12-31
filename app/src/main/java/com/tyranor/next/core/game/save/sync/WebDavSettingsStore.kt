package com.tyranor.next.core.game.save.sync

import android.content.Context
import android.security.keystore.KeyGenParameterSpec
import android.security.keystore.KeyProperties
import android.util.Base64
import okhttp3.HttpUrl.Companion.toHttpUrlOrNull
import org.json.JSONObject
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import java.security.KeyStore
import javax.crypto.Cipher
import javax.crypto.KeyGenerator
import javax.crypto.SecretKey
import javax.crypto.spec.GCMParameterSpec

/** One encrypted payload makes endpoint, credentials and mode changes an atomic settings update. */
object WebDavSettingsStore {
    private const val PREFS = "webdav_sync_secure"
    private const val ALIAS = "tyranor_webdav_sync"
    private const val TRANSFORMATION = "AES/GCM/NoPadding"
    private const val ENABLED = "enabled"
    private const val CONFIG = "config"
    private const val GENERATION = "disable_generation"
    private const val CONFIG_REVISION = "config_revision"
    private val GITHUB_REPO = Regex("[A-Za-z0-9._-]{1,100}")
    private val GITHUB_LOGIN = Regex("[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?")
    // Keystore work never holds enabledLock; combined operations take configLock first.
    private val configLock = Any()
    private val enabledLock = Any()
    private val enabledState = MutableStateFlow(false)
    val enabled = enabledState.asStateFlow()

    fun isEnabled(context: Context): Boolean = synchronized(enabledLock) {
        val value = context.applicationContext.getSharedPreferences(PREFS, Context.MODE_PRIVATE)
            .getBoolean(ENABLED, false)
        enabledState.value = value
        value
    }

    fun setEnabled(context: Context, value: Boolean): Unit = synchronized(configLock) {
        synchronized(enabledLock) {
            val prefs = context.applicationContext.getSharedPreferences(PREFS, Context.MODE_PRIVATE)
            val edit = prefs.edit().putBoolean(ENABLED, value)
            edit.putLong(GENERATION, saveSyncGenerationAfterToggle(
                prefs.getLong(GENERATION, 0L).takeIf { prefs.contains(GENERATION) },
                prefs.getBoolean(ENABLED, false), value))
            if (!edit.commit()) throw SaveSyncException(SaveSyncError.LOCAL_IO)
            enabledState.value = value
        }
        if (!value) {
            SaveSyncRuntime.onFeatureDisabled(context.applicationContext)
        }
    }

    internal fun enabledGeneration(context: Context): Long? = synchronized(configLock) {
        sessionGeneration(context).takeIf { isEnabled(context) }
    }

    internal fun sessionGeneration(context: Context): Long = synchronized(configLock) {
        context.applicationContext.getSharedPreferences(PREFS, Context.MODE_PRIVATE).getLong(GENERATION, 0L)
    }

    internal fun configurationRevision(context: Context): Long = synchronized(configLock) {
        context.applicationContext.getSharedPreferences(PREFS, Context.MODE_PRIVATE).getLong(CONFIG_REVISION, 0L)
    }

    internal fun <T> whileEnabled(
        context: Context,
        generation: Long,
        configurationRevision: Long? = null,
        action: () -> T,
    ): T? = synchronized(configLock) {
        if (sessionGeneration(context) != generation || !isEnabled(context) ||
            (configurationRevision != null && configurationRevision(context) != configurationRevision)) null else action()
    }

    internal fun disabledSessions(context: Context, store: SaveSyncStateStore): List<DisabledSaveSession> =
        synchronized(configLock) {
            if (isEnabled(context)) emptyList() else snapshotDisabledSaveSessions(store)
        }

    fun load(context: Context): WebDavConfig = synchronized(configLock) {
        val enabled = isEnabled(context)
        val encoded = context.applicationContext.getSharedPreferences(PREFS, Context.MODE_PRIVATE)
            .getString(CONFIG, null) ?: return@synchronized WebDavConfig(enabled = enabled, revision = configurationRevision(context))
        try {
            val json = decryptPayload(encoded)
            parseConfig(json, enabled, configurationRevision(context))
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (failure: SaveSyncException) {
            throw failure
        } catch (failure: Exception) {
            // Retain the encrypted payload. A temporarily unavailable key must not erase it.
            throw SaveSyncException(SaveSyncError.CREDENTIALS_UNAVAILABLE, cause = failure)
        }
    }

    private fun parseConfig(json: JSONObject, enabled: Boolean, revision: Long): WebDavConfig {
        val backend = when (val name = json.optString("backend", SaveSyncBackend.WEBDAV.name)) {
            SaveSyncBackend.WEBDAV.name -> SaveSyncBackend.WEBDAV
            SaveSyncBackend.GITHUB.name -> SaveSyncBackend.GITHUB
            else -> throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        }
        return validated(WebDavConfig(
            serverUrl = json.getString("url"),
            username = json.getString("username"),
            password = json.getString("password"),
            mode = SaveSyncMode.valueOf(json.getString("mode")),
            remoteLimit = SaveSyncRetention.fromLegacy(json.getInt("limit")),
            showSyncFeedback = json.optBoolean("showSyncFeedback", true),
            enabled = enabled,
            revision = revision,
            backend = backend,
            githubToken = json.optString("githubToken", ""),
            githubRepoName = json.optString("githubRepoName", WebDavConfig.DEFAULT_GITHUB_REPO),
            githubBranch = json.optString("githubBranch", WebDavConfig.DEFAULT_GITHUB_BRANCH),
            githubLogin = json.optString("githubLogin", ""),
        ))
    }

    private fun decryptPayload(encoded: String): JSONObject {
        val bytes = Base64.decode(encoded, Base64.NO_WRAP)
        if (bytes.size < 29) throw SaveSyncException(SaveSyncError.CREDENTIALS_UNAVAILABLE)
        val cipher = Cipher.getInstance(TRANSFORMATION)
        cipher.init(Cipher.DECRYPT_MODE, key(create = false), GCMParameterSpec(128, bytes, 0, 12))
        return JSONObject(String(cipher.doFinal(bytes, 12, bytes.size - 12), Charsets.UTF_8))
    }

    internal fun parseStoredConfigForTest(json: JSONObject, enabled: Boolean, revision: Long): WebDavConfig = parseConfig(json, enabled, revision)

    fun save(context: Context, config: WebDavConfig): Boolean = saveIfCurrent(context, config, null)

    /** Saves only while the persistent configuration is still the expected revision (or when [expectedRevision] is null). */
    fun saveIfCurrent(context: Context, config: WebDavConfig, expectedRevision: Long?): Boolean = synchronized(configLock) {
        if (!isEnabled(context)) throw SaveSyncException(SaveSyncError.NOT_CONFIGURED)
        if (expectedRevision != null && configurationRevision(context) != expectedRevision) return false
        val value = validated(config)
        try {
            val json = JSONObject().put("url", value.serverUrl).put("username", value.username)
                .put("password", value.password).put("mode", value.mode.name).put("limit", value.remoteLimit)
                .put("showSyncFeedback", value.showSyncFeedback)
                .put("backend", value.backend.name)
                .put("githubToken", value.githubToken)
                .put("githubRepoName", value.githubRepoName)
                .put("githubBranch", value.githubBranch)
                .put("githubLogin", value.githubLogin)
            val cipher = Cipher.getInstance(TRANSFORMATION)
            cipher.init(Cipher.ENCRYPT_MODE, key(create = true))
            if (cipher.iv.size != 12) throw SaveSyncException(SaveSyncError.CREDENTIALS_UNAVAILABLE)
            val data = cipher.iv + cipher.doFinal(json.toString().toByteArray(Charsets.UTF_8))
            if (!context.applicationContext.getSharedPreferences(PREFS, Context.MODE_PRIVATE).edit()
                    .putString(CONFIG, Base64.encodeToString(data, Base64.NO_WRAP))
                    .putLong(CONFIG_REVISION, configurationRevision(context) + 1L).commit()
            ) throw SaveSyncException(SaveSyncError.LOCAL_IO)
            true
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (failure: SaveSyncException) {
            throw failure
        } catch (failure: Exception) {
            throw SaveSyncException(SaveSyncError.CREDENTIALS_UNAVAILABLE, cause = failure)
        }
    }

    /**
     * Discards only this feature's encrypted settings payload and Keystore alias. The master switch,
     * local version archives, checkpoints and cloud objects are owned elsewhere and stay untouched.
     */
    fun reset(context: Context): Unit = synchronized(configLock) {
        if (!isEnabled(context)) throw SaveSyncException(SaveSyncError.NOT_CONFIGURED)
        try {
            KeyStore.getInstance("AndroidKeyStore").apply { load(null) }.deleteEntry(ALIAS)
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (failure: Exception) {
            throw SaveSyncException(SaveSyncError.CREDENTIALS_UNAVAILABLE, cause = failure)
        }
        if (!context.applicationContext.getSharedPreferences(PREFS, Context.MODE_PRIVATE).edit()
                .remove(CONFIG).putLong(CONFIG_REVISION, configurationRevision(context) + 1L).commit()
        ) throw SaveSyncException(SaveSyncError.LOCAL_IO)
    }

    internal fun validated(config: WebDavConfig): WebDavConfig {
        if (config.remoteLimit !in SaveSyncRetention.choices) throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        return when (config.backend) {
            SaveSyncBackend.WEBDAV -> validateWebDav(config)
            SaveSyncBackend.GITHUB -> validateGitHub(config)
        }
    }

    private fun validateWebDav(config: WebDavConfig): WebDavConfig {
        if (config.username.any { it == '\r' || it == '\n' } || ':' in config.username) throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        if (config.serverUrl.isBlank()) {
            return config.copy(serverUrl = "")
        }
        val url = config.serverUrl.trim().toHttpUrlOrNull() ?: throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        if (url.username.isNotEmpty() || url.password.isNotEmpty() || url.query != null || url.fragment != null) {
            throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        }
        return config.copy(serverUrl = url.newBuilder().apply {
            if (!url.encodedPath.endsWith('/')) addPathSegment("")
        }.build().toString())
    }

    private fun validateGitHub(config: WebDavConfig): WebDavConfig {
        val token = config.githubToken.trim()
        if (token.any { it.code <= 0x20 || it.code == 0x7f }) throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        val repo = config.githubRepoName.trim()
        if (repo.isNotEmpty() && (repo == "." || repo == ".." || !GITHUB_REPO.matches(repo))) {
            throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        }
        val branch = config.githubBranch.trim().ifEmpty { WebDavConfig.DEFAULT_GITHUB_BRANCH }
        if (!validBranch(branch)) throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        val login = config.githubLogin.trim()
        if (login.isNotEmpty() && !GITHUB_LOGIN.matches(login)) throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        return config.copy(githubToken = token, githubRepoName = repo, githubBranch = branch, githubLogin = login)
    }

    private fun validBranch(branch: String): Boolean {
        if (branch.isEmpty() || branch.length > 255) return false
        if (branch.startsWith("/") || branch.endsWith("/") || branch.endsWith(".") || branch.contains("..") ||
            branch.contains("@{") || branch == "@" || branch.endsWith(".lock")
        ) return false
        if (branch.any { it.code <= 0x20 || it.code == 0x7f || it in "~^:?*[\\" }) return false
        return branch.split('/').all { part -> part.isNotEmpty() && !part.startsWith(".") && !part.endsWith(".lock") }
    }

    private fun key(create: Boolean): SecretKey {
        val store = KeyStore.getInstance("AndroidKeyStore").apply { load(null) }
        (store.getKey(ALIAS, null) as? SecretKey)?.let { return it }
        if (!create) throw SaveSyncException(SaveSyncError.CREDENTIALS_UNAVAILABLE)
        return KeyGenerator.getInstance(KeyProperties.KEY_ALGORITHM_AES, "AndroidKeyStore").apply {
            init(KeyGenParameterSpec.Builder(ALIAS, KeyProperties.PURPOSE_ENCRYPT or KeyProperties.PURPOSE_DECRYPT)
                .setBlockModes(KeyProperties.BLOCK_MODE_GCM).setEncryptionPaddings(KeyProperties.ENCRYPTION_PADDING_NONE)
                .setKeySize(256).build())
        }.generateKey()
    }
}
