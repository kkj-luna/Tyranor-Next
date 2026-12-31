package com.tyranor.next.core.game.save.sync

import com.tyranor.next.core.diagnostics.AppDiagnosticOperation
import com.tyranor.next.core.diagnostics.AppDiagnostics
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withContext
import okhttp3.Call
import okhttp3.Callback
import okhttp3.HttpUrl
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.MediaType
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import okio.BufferedSink
import org.json.JSONArray
import org.json.JSONObject
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.FileInputStream
import java.io.IOException
import java.io.InputStream
import java.nio.file.Files
import java.nio.file.StandardCopyOption
import java.util.Base64
import java.util.UUID
import java.util.concurrent.TimeUnit
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

/**
 * GitHub private-repository save backend over the REST Contents API.
 * Every version is an immutable file under `TYN-saves/<engine>/<folder>/<version>.zip`.
 * Legacy `TYN-saves/v1/<gameKey>/` archives remain readable and deletable.
 */
class GitHubSaveClient internal constructor(
    config: WebDavConfig,
    private val temporaryDirectory: File?,
    private val enabledCheck: (() -> Boolean)?,
    private val apiBase: HttpUrl,
    private val downloadFileSystem: WebDavDownloadFileSystem,
) : AutoCloseable {
    constructor(
        config: WebDavConfig,
        temporaryDirectory: File? = null,
        enabledCheck: (() -> Boolean)? = null,
    ) : this(config, temporaryDirectory, enabledCheck, DEFAULT_API.toHttpUrl(), WebDavDownloadFileSystem())

    internal constructor(
        config: WebDavConfig,
        apiBase: HttpUrl,
        temporaryDirectory: File? = null,
        enabledCheck: (() -> Boolean)? = null,
        downloadFileSystem: WebDavDownloadFileSystem = WebDavDownloadFileSystem(),
    ) : this(config, temporaryDirectory, enabledCheck, apiBase, downloadFileSystem)

    private val config = WebDavSettingsStore.validated(config).also {
        if (it.backend != SaveSyncBackend.GITHUB) throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        if (!it.configured) throw SaveSyncException(SaveSyncError.NOT_CONFIGURED)
    }
    private val base: HttpUrl = if (apiBase.encodedPath.endsWith('/')) apiBase else apiBase.newBuilder().addPathSegment("").build()
    private val http = OkHttpClient.Builder().followRedirects(false).followSslRedirects(false)
        .connectTimeout(20, TimeUnit.SECONDS).readTimeout(60, TimeUnit.SECONDS).writeTimeout(120, TimeUnit.SECONDS)
        .callTimeout(30, TimeUnit.MINUTES).retryOnConnectionFailure(false).build()
    private var requestAdmission: suspend (() -> Unit) -> Unit = { dispatch -> dispatch() }
    private var owner: String? = null
    private var repositoryReady = false
    private var branchReady = false

    internal fun setRequestAdmission(admit: suspend (() -> Unit) -> Unit) {
        requestAdmission = admit
    }

    suspend fun list(game: RemoteSaveGame): List<RemoteSaveVersion> {
        val login = ensureOwner()
        val currentFolder = gameFolder(game)
        ensureRepository(create = true, ensureBranch = true)
        val current = listCurrent(login, currentFolder)
        val legacy = listLegacy(login, game)
        return (current + legacy).sortedWith(REMOTE_SORT)
    }

    private suspend fun listCurrent(login: String, folder: List<String>): List<RemoteSaveVersion> {
        val url = contentsUrl(login, folder, config.githubBranch)
        val parsed = exchange(request(url).get().build()) { response, check ->
            when (response.code) {
                404 -> null
                200 -> parseListing(readSmall(response, check))
                else -> { requireStatus(response, 200); null }
            }
        } ?: return emptyList()
        return if (parsed.rawCount >= CONTENTS_LIMIT) listViaTrees(login, folder) else parsed.versions
    }

    private suspend fun listLegacy(login: String, game: RemoteSaveGame): List<RemoteSaveVersion> {
        val url = contentsUrl(login, legacyFolder(game), config.githubBranch)
        return exchange(request(url).get().build()) { response, check ->
            when (response.code) {
                404 -> emptyList()
                200 -> parseListing(readSmall(response, check), legacy = true).versions
                else -> { requireStatus(response, 200); emptyList() }
            }
        }
    }

    suspend fun upload(game: RemoteSaveGame, version: SaveVersion, source: File): WebDavClient.UploadResult {
        val parsed = SaveVersionNames.parse(version.id) ?: throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        if (parsed.contentHash != version.contentHash || parsed.createdAt != version.createdAt) {
            throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        }
        if (source.length() > MAX_ARCHIVE_BYTES) throw SaveSyncException(SaveSyncError.FILE_TOO_LARGE)
        if (source.length() > SaveContentHash.MAX_BYTES) throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        ensureRepository(create = true, ensureBranch = true)
        val login = ensureOwner()
        val path = versionPath(game, version.id, legacy = false)
        return putWithConflictHandling(login, path, version, source)
    }

    private suspend fun putWithConflictHandling(
        login: String,
        path: List<String>,
        version: SaveVersion,
        source: File,
    ): WebDavClient.UploadResult {
        var repairSha: String? = null
        var attempts = 0
        while (attempts < MAX_CONFLICT_RETRIES) {
            attempts++
            val response = putContents(login, path, source, "tyn-save-sync: upload ${version.id}", repairSha)
            if (response.status == 200 || response.status == 201) return WebDavClient.UploadResult(true, source.length())
            if (response.status != 409 && response.status != 422) throw SaveSyncException(SaveSyncError.SERVER, response.status)
            val metadata = fetchContentMetadata(login, path, version.id)
            if (metadata == null) {
                if (repairSha != null) throw SaveSyncException(SaveSyncError.SERVER, response.status)
                continue
            }
            if (repairSha != null && metadata.sha == repairSha) {
                throw SaveSyncException(SaveSyncError.SERVER, response.status)
            }
            if (verifyArchivePath(login, path, metadata.version)) {
                return WebDavClient.UploadResult(false, metadata.size)
            }
            repairSha = metadata.sha
        }
        throw SaveSyncException(SaveSyncError.SERVER, 409)
    }

    suspend fun refresh(game: RemoteSaveGame, previous: RemoteSaveVersion, publication: SaveVersion, source: File): Long {
        val parsed = SaveVersionNames.parse(publication.id) ?: throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        if (!parsed.restored || parsed.contentHash != previous.contentHash ||
            parsed.contentHash != publication.contentHash || parsed.createdAt != publication.createdAt
        ) throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        if (source.length() > MAX_ARCHIVE_BYTES) throw SaveSyncException(SaveSyncError.FILE_TOO_LARGE)
        ensureRepository(create = true, ensureBranch = true)
        val login = ensureOwner()
        if (!previous.legacy && previous.name == publication.id) {
            val path = versionPath(game, previous.name, legacy = false)
            if (verifyArchivePath(login, path, previous)) return previous.size
            val sha = strongEtagSha(previous.etag) ?: throw SaveSyncException(SaveSyncError.CORRUPT_ARCHIVE)
            val response = putContents(login, path, source, "tyn-save-sync: repair ${publication.id}", sha)
            if (response.status != 200 && response.status != 201) throw SaveSyncException(SaveSyncError.SERVER, response.status)
            return source.length()
        }
        // GitHub has no server-side rename; upload the new publication and let cleanup prune the old copies.
        return upload(game, publication, source).size
    }

    suspend fun download(game: RemoteSaveGame, remote: RemoteSaveVersion, destination: File) {
        if (remote.size < 0 || remote.size > MAX_ARCHIVE_BYTES) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
        val login = ensureOwner()
        if (!ensureRepository(create = false, ensureBranch = false)) throw SaveSyncException(SaveSyncError.SERVER, 404)
        downloadPath(login, versionPath(game, remote.name, remote.legacy), remote, destination)
    }

    suspend fun delete(game: RemoteSaveGame, remote: RemoteSaveVersion) {
        val login = ensureOwner()
        val path = versionPath(game, remote.name, remote.legacy)
        if (!ensureRepository(create = false, ensureBranch = false)) return
        if (branchSha(login, config.githubBranch) == null) return
        val sha = strongEtagSha(remote.etag) ?: fetchContentMetadata(login, path, remote.name, remote.legacy)?.sha ?: return
        val body = JSONObject().put("message", "tyn-save-sync: delete ${remote.name}")
            .put("sha", sha).put("branch", config.githubBranch).toString().toRequestBody(JSON)
        exchange(request(contentsUrl(login, path)).delete(body).build()) { response, _ ->
            requireStatus(response, 200, 204, 404)
        }
    }

    internal suspend fun verifyVersion(game: RemoteSaveGame, remote: RemoteSaveVersion): Boolean {
        if (remote.size < 0 || remote.size > MAX_ARCHIVE_BYTES) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
        val login = ensureOwner()
        if (!ensureRepository(create = false, ensureBranch = false)) return false
        return verifyArchivePath(login, versionPath(game, remote.name, remote.legacy), remote)
    }

    internal suspend fun discardCorruptPublication(
        game: RemoteSaveGame,
        remote: RemoteSaveVersion,
        beforeDelete: suspend () -> Unit = {},
    ): Boolean {
        if (verifyVersion(game, remote)) return false
        if (!isStrongEtag(remote.etag)) throw SaveSyncException(SaveSyncError.CORRUPT_ARCHIVE)
        beforeDelete()
        delete(game, remote)
        return true
    }

    suspend fun testConnection(): String = AppDiagnostics.observeFailure(
        AppDiagnosticOperation.WEB_DAV, "TEST_CONNECTION",
        reason = { failure -> SaveSyncService.errorCode(failure).name },
    ) {
        val login = ensureOwner()
        ensureRepository(create = true, ensureBranch = true)
        probe(login)
        login
    }

    override fun close() {
        http.dispatcher.cancelAll()
        http.dispatcher.executorService.shutdown()
        http.connectionPool.evictAll()
    }

    private suspend fun probe(login: String) {
        val path = listOf(SAVE_SYNC_REMOTE_ROOT, ".probe-${UUID.randomUUID()}.tmp")
        val bytes = "TYN GitHub connection".toByteArray(Charsets.UTF_8)
        val body = JSONObject().put("message", "tyn-save-sync: connection probe")
            .put("content", Base64.getEncoder().encodeToString(bytes))
            .put("branch", config.githubBranch).toString().toRequestBody(JSON)
        var cleanupAllowed = false
        var sha: String? = null
        var primaryFailure: Exception? = null
        try {
            sha = exchange(request(contentsUrl(login, path)).put(body).build()) { response, check ->
                if (response.code == 422) throw SaveSyncException(SaveSyncError.SERVER, response.code)
                requireStatus(response, 200, 201)
                cleanupAllowed = true
                val json = parseJsonObject(response, check)
                val value = json.optJSONObject("content")?.optString("sha").orEmpty()
                if (value.isBlank()) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
                value
            }
            val read = exchange(request(contentsUrl(login, path, config.githubBranch), RAW_ACCEPT).get().build()) { response, check ->
                requireStatus(response, 200)
                readSmall(response, check)
            }
            if (!read.contentEquals(bytes)) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
        } catch (failure: Exception) {
            primaryFailure = failure
            throw failure
        } finally {
            val probeSha = sha
            if (cleanupAllowed && probeSha != null) {
                try {
                    withContext(NonCancellable) {
                        val deleteBody = JSONObject().put("message", "tyn-save-sync: remove connection probe")
                            .put("sha", probeSha).put("branch", config.githubBranch).toString().toRequestBody(JSON)
                        exchange(request(contentsUrl(login, path)).delete(deleteBody).build(), cleanup = true) { response, _ ->
                            requireStatus(response, 200, 204, 404)
                        }
                    }
                } catch (cleanupFailure: Exception) {
                    val original = primaryFailure
                    if (original == null) throw cleanupFailure
                    original.addSuppressed(cleanupFailure)
                }
            }
        }
    }

    private suspend fun ensureOwner(): String {
        owner?.let { return it }
        val url = apiUrl("user")
        val result = exchange(request(url).get().build()) { response, check ->
            requireStatus(response, 200)
            val json = parseJsonObject(response, check)
            val login = json.optString("login").trim()
            if (!LOGIN.matches(login)) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
            login
        }
        owner = result
        return result
    }

    private suspend fun ensureRepository(create: Boolean, ensureBranch: Boolean): Boolean {
        if (repositoryReady && (!ensureBranch || branchReady)) return true
        val login = ensureOwner()
        var repo = fetchRepo(login)
        if (repo == null) {
            if (!create) return false
            repo = createRepo(login)
        }
        validateRepo(repo)
        if (ensureBranch && !branchReady) {
            ensureBranchReady(login, repo.optString("default_branch").trim().ifBlank { config.githubBranch })
            branchReady = true
        }
        repositoryReady = true
        return true
    }

    private suspend fun fetchRepo(login: String): JSONObject? {
        val url = apiUrl("repos", login, config.githubRepoName)
        return exchange(request(url).get().build()) { response, check ->
            when (response.code) {
                404 -> null
                200 -> parseJsonObject(response, check)
                else -> { requireStatus(response, 200); null }
            }
        }
    }

    private suspend fun createRepo(login: String): JSONObject {
        val body = JSONObject().put("name", config.githubRepoName).put("private", true)
            .put("auto_init", true).toString().toRequestBody(JSON)
        val created = exchange(request(apiUrl("user", "repos")).post(body).build()) { response, check ->
            when (response.code) {
                201, 200 -> parseJsonObject(response, check)
                422 -> null
                else -> { requireStatus(response, 201, 200); null }
            }
        }
        return created ?: fetchRepo(login) ?: throw SaveSyncException(SaveSyncError.SERVER, 422)
    }

    private fun validateRepo(repo: JSONObject) {
        if (!repo.optBoolean("private", false)) throw SaveSyncException(SaveSyncError.GITHUB_REPO_NOT_PRIVATE)
        val ownerLogin = repo.optJSONObject("owner")?.optString("login").orEmpty().trim()
        if (ownerLogin.isNotEmpty() && !ownerLogin.equals(owner.orEmpty(), ignoreCase = true)) {
            throw SaveSyncException(SaveSyncError.AUTHENTICATION, 403)
        }
        val permissions = repo.optJSONObject("permissions")
        if (permissions != null && permissions.has("push") && !permissions.optBoolean("push", false)) {
            throw SaveSyncException(SaveSyncError.AUTHENTICATION, 403)
        }
    }

    private suspend fun ensureBranchReady(login: String, defaultBranch: String) {
        if (branchSha(login, config.githubBranch) != null) return
        val baseSha = if (defaultBranch.isNotBlank() && defaultBranch != config.githubBranch) {
            branchSha(login, defaultBranch)
        } else null
        if (baseSha != null) {
            createRef(login, config.githubBranch, baseSha)
            return
        }
        val treeSha = createEmptyTree(login)
        val commitSha = createInitialCommit(login, treeSha)
        createRef(login, config.githubBranch, commitSha)
    }

    private suspend fun branchSha(login: String, branch: String): String? {
        return exchange(request(refUrl(login, branch)).get().build()) { response, check ->
            when (response.code) {
                200 -> {
                    val json = parseJsonObject(response, check)
                    val sha = json.optJSONObject("object")?.optString("sha").orEmpty()
                    if (sha.isBlank()) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
                    sha
                }
                404, 409 -> null
                else -> { requireStatus(response, 200); null }
            }
        }
    }

    private suspend fun createRef(login: String, branch: String, sha: String) {
        val body = JSONObject().put("ref", "refs/heads/$branch").put("sha", sha).toString().toRequestBody(JSON)
        val created = exchange(request(apiUrl("repos", login, config.githubRepoName, "git", "refs")).post(body).build()) { response, _ ->
            when (response.code) {
                201, 200 -> true
                422 -> false
                else -> { requireStatus(response, 201, 200); false }
            }
        }
        if (!created && branchSha(login, branch) == null) throw SaveSyncException(SaveSyncError.SERVER, 422)
    }

    private suspend fun createEmptyTree(login: String): String {
        val body = JSONObject().put("tree", JSONArray()).toString().toRequestBody(JSON)
        return exchange(request(apiUrl("repos", login, config.githubRepoName, "git", "trees")).post(body).build()) { response, check ->
            requireStatus(response, 201)
            parseJsonObject(response, check).optString("sha").takeIf { it.isNotBlank() }
                ?: throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
        }
    }

    private suspend fun createInitialCommit(login: String, treeSha: String): String {
        val body = JSONObject().put("message", "tyn-save-sync: initialize repository")
            .put("tree", treeSha).put("parents", JSONArray()).toString().toRequestBody(JSON)
        return exchange(request(apiUrl("repos", login, config.githubRepoName, "git", "commits")).post(body).build()) { response, check ->
            requireStatus(response, 201)
            parseJsonObject(response, check).optString("sha").takeIf { it.isNotBlank() }
                ?: throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
        }
    }

    private data class ContentFile(val sha: String, val size: Long, val version: RemoteSaveVersion)
    private data class PutResponse(val status: Int)
    private data class ParsedListing(val rawCount: Int, val versions: List<RemoteSaveVersion>)

    private suspend fun fetchContentMetadata(
        login: String,
        path: List<String>,
        expectedName: String,
        legacy: Boolean = false,
    ): ContentFile? {
        val url = contentsUrl(login, path, config.githubBranch)
        return exchange(request(url).get().build()) { response, check ->
            when (response.code) {
                404 -> null
                200 -> {
                    val json = parseJsonObject(response, check)
                    if (json.optString("type") != "file" || json.optString("name") != expectedName) {
                        throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
                    }
                    val parsed = SaveVersionNames.parse(expectedName) ?: throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
                    val size = json.optLong("size", -1L)
                    if (size !in 0L..MAX_ARCHIVE_BYTES) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
                    val sha = json.optString("sha")
                    if (!SHA.matches(sha)) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
                    val version = RemoteSaveVersion(
                        expectedName, parsed.contentHash, parsed.createdAt, size, "\"$sha\"",
                        legacy = legacy, restored = parsed.restored, previousCreatedAt = parsed.previousCreatedAt,
                    )
                    ContentFile(sha, size, version)
                }
                else -> { requireStatus(response, 200); null }
            }
        }
    }

    private suspend fun putContents(
        login: String,
        path: List<String>,
        source: File,
        message: String,
        sha: String?,
    ): PutResponse {
        val body = GitHubContentBody(source, message, config.githubBranch, sha)
        val url = contentsUrl(login, path)
        return exchange(request(url).put(body).build()) { response, _ ->
            when (response.code) {
                200, 201, 409, 422 -> PutResponse(response.code)
                else -> { requireStatus(response, 200, 201); PutResponse(response.code) }
            }
        }
    }

    private suspend fun verifyArchivePath(login: String, path: List<String>, remote: RemoteSaveVersion): Boolean {
        val verification = SaveSyncTemporaryFiles.create("gh_collision_", ".zip", temporaryDirectory)
        try {
            downloadPath(login, path, remote, verification)
            val job = currentCoroutineContext()
            return SaveContentHash.archive(verification) { job.ensureActive() } == remote.contentHash
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (failure: SaveSyncException) {
            if (failure.code == SaveSyncError.CORRUPT_ARCHIVE || failure.status == 404) return false
            throw failure
        } finally {
            SaveSyncTemporaryFiles.release(verification)
        }
    }

    private suspend fun downloadPath(login: String, path: List<String>, remote: RemoteSaveVersion, destination: File) {
        if (remote.size < 0 || remote.size > MAX_ARCHIVE_BYTES) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
        val target = destination.absoluteFile
        val directory = target.parentFile ?: throw SaveSyncException(SaveSyncError.LOCAL_IO)
        if (!directory.isDirectory) throw SaveSyncException(SaveSyncError.LOCAL_IO)
        val temp = SaveSyncTemporaryFiles.create("github_download_", ".part", directory)
        try {
            requireSaveSyncTransientSpace(remote.size, directory, downloadFileSystem.usableSpace)
            val output = runSaveSyncStorageOperation(directory, remote.size, downloadFileSystem.usableSpace) {
                downloadFileSystem.openOutput(temp)
            }
            var primaryFailure: Throwable? = null
            var writtenBytes = 0L
            try {
                exchange(request(contentsUrl(login, path, config.githubBranch), RAW_ACCEPT).get().build()) { response, check ->
                    requireStatus(response, 200)
                    val body = response.body
                    val declaredLength = body.contentLength()
                    if (declaredLength > MAX_ARCHIVE_BYTES) throw SaveSyncException(SaveSyncError.CORRUPT_ARCHIVE)
                    if (declaredLength >= 0L && declaredLength != remote.size) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
                    var total = 0L
                    val buffer = ByteArray(64 * 1024)
                    body.byteStream().use { input ->
                        while (true) {
                            check()
                            val count = input.read(buffer)
                            if (count < 0) break
                            total += count
                            if (total > MAX_ARCHIVE_BYTES) throw SaveSyncException(SaveSyncError.CORRUPT_ARCHIVE)
                            if (total > remote.size) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
                            runSaveSyncStorageOperation(directory, remote.size - writtenBytes, downloadFileSystem.usableSpace) {
                                output.write(buffer, 0, count)
                            }
                            writtenBytes += count
                        }
                    }
                    if (total != remote.size) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
                }
                runSaveSyncStorageOperation(directory, remote.size - writtenBytes, downloadFileSystem.usableSpace) { output.flush() }
            } catch (failure: Throwable) {
                primaryFailure = failure
                throw failure
            } finally {
                try {
                    runSaveSyncStorageOperation(directory, remote.size - writtenBytes, downloadFileSystem.usableSpace) { output.close() }
                } catch (failure: SaveSyncException) {
                    val original = primaryFailure
                    if (original == null) throw failure else original.addSuppressed(failure)
                }
            }
            currentCoroutineContext().ensureActive()
            runSaveSyncStorageOperation(directory, 0, downloadFileSystem.usableSpace) {
                Files.move(temp.toPath(), target.toPath(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING)
            }
        } finally {
            SaveSyncTemporaryFiles.release(temp)
        }
    }

    private fun parseListing(bytes: ByteArray, legacy: Boolean = false): ParsedListing {
        val array = try {
            JSONArray(String(bytes, Charsets.UTF_8))
        } catch (failure: Exception) {
            throw SaveSyncException(SaveSyncError.INVALID_RESPONSE, cause = failure)
        }
        val now = System.currentTimeMillis().coerceAtLeast(0L)
        val maxCreatedAt = if (now >= Long.MAX_VALUE - REMOTE_FUTURE_TOLERANCE_MS) Long.MAX_VALUE else now + REMOTE_FUTURE_TOLERANCE_MS
        val out = LinkedHashMap<String, RemoteSaveVersion>()
        for (index in 0 until array.length()) {
            val item = array.optJSONObject(index) ?: throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
            if (item.optString("type") != "file") continue
            val name = item.optString("name")
            val named = SaveVersionNames.parse(name) ?: continue
            val size = item.optLong("size", -1L)
            if (size < 0L) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
            val sha = item.optString("sha")
            if (!SHA.matches(sha)) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
            if (named.createdAt !in 0L..maxCreatedAt) continue
            if (size > MAX_ARCHIVE_BYTES) continue
            val version = SaveVersionNames.parse(name, size, "\"$sha\"")?.copy(legacy = legacy) ?: continue
            if (out.put(name, version) != null) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
        }
        return ParsedListing(array.length(), out.values.toList())
    }

    private suspend fun listViaTrees(login: String, folder: List<String>): List<RemoteSaveVersion> {
        val sha = branchSha(login, config.githubBranch) ?: return emptyList()
        val url = apiUrl("repos", login, config.githubRepoName, "git", "trees", sha)
            .newBuilder().addQueryParameter("recursive", "1").build()
        val prefix = folder.joinToString("/") + "/"
        val versions = exchange(request(url).get().build()) { response, check ->
            when (response.code) {
                404, 409 -> null
                200 -> {
                    val json = parseJsonObject(response, check)
                    if (json.optBoolean("truncated", false)) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
                    val tree = json.optJSONArray("tree") ?: throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
                    parseTree(tree, prefix)
                }
                else -> { requireStatus(response, 200); null }
            }
        } ?: return emptyList()
        return versions.sortedWith(REMOTE_SORT)
    }

    private fun parseTree(tree: JSONArray, prefix: String): List<RemoteSaveVersion> {
        val now = System.currentTimeMillis().coerceAtLeast(0L)
        val maxCreatedAt = if (now >= Long.MAX_VALUE - REMOTE_FUTURE_TOLERANCE_MS) Long.MAX_VALUE else now + REMOTE_FUTURE_TOLERANCE_MS
        val out = LinkedHashMap<String, RemoteSaveVersion>()
        for (index in 0 until tree.length()) {
            val item = tree.optJSONObject(index) ?: throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
            if (item.optString("type") != "blob") continue
            val path = item.optString("path")
            if (!path.startsWith(prefix)) continue
            val name = path.substring(prefix.length)
            if (name.isEmpty() || '/' in name) continue
            val named = SaveVersionNames.parse(name) ?: continue
            val size = item.optLong("size", -1L)
            if (size < 0L) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
            val sha = item.optString("sha")
            if (!SHA.matches(sha)) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
            if (named.createdAt !in 0L..maxCreatedAt) continue
            if (size > MAX_ARCHIVE_BYTES) continue
            val version = SaveVersionNames.parse(name, size, "\"$sha\"") ?: continue
            if (out.put(name, version) != null) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
        }
        return out.values.toList()
    }

    private fun gameFolder(game: RemoteSaveGame): List<String> {
        if (!ENGINE.matches(game.engine) || game.folderName.isBlank()) throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        return listOf(SAVE_SYNC_REMOTE_ROOT, game.engine, game.folderName)
    }

    private fun legacyFolder(game: RemoteSaveGame): List<String> {
        if (!ENGINE.matches(game.engine) || game.folderName.isBlank()) throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        return listOf(SAVE_SYNC_REMOTE_ROOT, SAVE_SYNC_LEGACY_VERSION_DIR, game.key)
    }

    private fun versionPath(game: RemoteSaveGame, name: String, legacy: Boolean): List<String> {
        if (SaveVersionNames.parse(name) == null) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
        return (if (legacy) legacyFolder(game) else gameFolder(game)) + name
    }

    private fun apiUrl(vararg segments: String): HttpUrl {
        val builder = base.newBuilder()
        for (segment in segments) builder.addEncodedPathSegment(encodePathSegment(segment))
        return builder.build()
    }

    private fun refUrl(login: String, branch: String): HttpUrl {
        val builder = base.newBuilder()
            .addEncodedPathSegment("repos").addEncodedPathSegment(encodePathSegment(login))
            .addEncodedPathSegment(encodePathSegment(config.githubRepoName))
            .addEncodedPathSegment("git").addEncodedPathSegment("ref").addEncodedPathSegment("heads")
        for (segment in branch.split('/')) builder.addEncodedPathSegment(encodePathSegment(segment))
        return builder.build()
    }

    private fun contentsUrl(login: String, path: List<String>, ref: String? = null): HttpUrl {
        val builder = base.newBuilder()
            .addEncodedPathSegment("repos").addEncodedPathSegment(encodePathSegment(login))
            .addEncodedPathSegment(encodePathSegment(config.githubRepoName)).addEncodedPathSegment("contents")
        for (segment in path) builder.addEncodedPathSegment(encodePathSegment(segment))
        if (ref != null) builder.addQueryParameter("ref", ref)
        return builder.build()
    }

    private fun encodePathSegment(segment: String): String {
        val bytes = segment.toByteArray(Charsets.UTF_8)
        val out = StringBuilder(bytes.size + 8)
        for (byte in bytes) {
            val value = byte.toInt() and 0xff
            val ch = value.toChar()
            if ((ch in 'A'..'Z') || (ch in 'a'..'z') || (ch in '0'..'9') || ch == '-' || ch == '.' || ch == '_' || ch == '~') {
                out.append(ch)
            } else {
                out.append('%').append("0123456789ABCDEF"[value shr 4]).append("0123456789ABCDEF"[value and 0x0f])
            }
        }
        return out.toString()
    }

    private fun request(url: HttpUrl, accept: String = JSON_ACCEPT): Request.Builder {
        if (url.scheme != base.scheme || url.host != base.host || url.port != base.port ||
            !url.encodedPath.startsWith(base.encodedPath)
        ) throw SaveSyncException(SaveSyncError.INVALID_CONFIG)
        return Request.Builder().url(url)
            .header("Authorization", "Bearer ${config.githubToken}")
            .header("Accept", accept)
            .header("X-GitHub-Api-Version", API_VERSION)
            .header("Cache-Control", "no-cache")
            .header("User-Agent", "TYN-SaveSync/1")
    }

    private fun parseJsonObject(response: Response, check: () -> Unit): JSONObject {
        val bytes = readSmall(response, check)
        return try {
            JSONObject(String(bytes, Charsets.UTF_8))
        } catch (failure: Exception) {
            throw SaveSyncException(SaveSyncError.INVALID_RESPONSE, cause = failure)
        }
    }

    private fun readSmall(response: Response, check: () -> Unit): ByteArray {
        if (response.body.contentLength() > MAX_JSON_BYTES) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
        val output = ByteArrayOutputStream()
        val buffer = ByteArray(16 * 1024)
        response.body.byteStream().use { input ->
            while (true) {
                check()
                val count = input.read(buffer)
                if (count < 0) break
                if (output.size() + count > MAX_JSON_BYTES) throw SaveSyncException(SaveSyncError.INVALID_RESPONSE)
                output.write(buffer, 0, count)
            }
        }
        return output.toByteArray()
    }

    private fun requireStatus(response: Response, vararg allowed: Int) {
        if (response.code in allowed) return
        throw statusFailure(response)
    }

    private fun statusFailure(response: Response): SaveSyncException {
        val code = response.code
        val rateLimited = code == 429 || (code == 403 &&
            (response.header("X-RateLimit-Remaining") == "0" || response.header("Retry-After") != null))
        return when {
            rateLimited -> SaveSyncException(SaveSyncError.SERVER, code)
            code == 401 || code == 403 -> SaveSyncException(SaveSyncError.AUTHENTICATION, code)
            else -> SaveSyncException(SaveSyncError.SERVER, code)
        }
    }

    private fun strongEtagSha(etag: String?): String? {
        if (etag == null || !isStrongEtag(etag)) return null
        val sha = etag.substring(1, etag.length - 1)
        return sha.takeIf { SHA.matches(it) }
    }

    private suspend fun <T> exchange(
        request: Request,
        cleanup: Boolean = false,
        consume: (Response, () -> Unit) -> T,
    ): T = supervisorScope {
        currentCoroutineContext().ensureActive()
        var response: Deferred<T>? = null
        requestAdmission {
            check(response == null)
            response = async(start = CoroutineStart.UNDISPATCHED) {
                suspendCancellableCoroutine { continuation ->
                    if (!continuation.isActive) return@suspendCancellableCoroutine
                    if (!cleanup && enabledCheck?.invoke() == false) {
                        continuation.resumeWithException(SaveSyncException(SaveSyncError.DISABLED))
                        return@suspendCancellableCoroutine
                    }
                    val call = http.newCall(request)
                    if (cleanup) call.timeout().timeout(5, TimeUnit.SECONDS)
                    continuation.invokeOnCancellation { call.cancel() }
                    call.enqueue(object : Callback {
                        override fun onFailure(call: Call, e: IOException) {
                            if (continuation.isActive) {
                                continuation.resumeWithException(SaveSyncException(SaveSyncError.NETWORK, cause = e))
                            }
                        }

                        override fun onResponse(call: Call, response: Response) {
                            response.use {
                                try {
                                    val check = {
                                        if (!continuation.isActive) throw CancellationException()
                                        if (!cleanup && enabledCheck?.invoke() == false) throw SaveSyncException(SaveSyncError.DISABLED)
                                    }
                                    check()
                                    val value = consume(response, check)
                                    if (continuation.isActive) continuation.resume(value)
                                } catch (cancelled: CancellationException) {
                                    continuation.cancel(cancelled)
                                } catch (failure: Throwable) {
                                    if (continuation.isActive) {
                                        val terminal = when {
                                            failure is SaveSyncException -> failure
                                            failure is Exception -> SaveSyncException(SaveSyncError.NETWORK, cause = failure)
                                            else -> failure
                                        }
                                        continuation.resumeWithException(terminal)
                                    }
                                }
                            }
                        }
                    })
                }
            }
        }
        checkNotNull(response).await()
    }

    private class GitHubContentBody(
        private val file: File,
        message: String,
        branch: String,
        sha: String?,
    ) : RequestBody() {
        private val prefix: ByteArray
        private val suffix: ByteArray
        private val base64Length: Long

        init {
            val metadata = JSONObject().put("message", message).put("branch", branch).apply {
                if (sha != null) put("sha", sha)
            }
            prefix = (metadata.toString().dropLast(1) + ",\"content\":\"").toByteArray(Charsets.UTF_8)
            suffix = "\"}".toByteArray(Charsets.UTF_8)
            base64Length = 4L * ((file.length() + 2L) / 3L)
        }

        override fun contentType(): MediaType = JSON

        override fun contentLength(): Long = prefix.size.toLong() + base64Length + suffix.size.toLong()

        override fun isOneShot(): Boolean = true

        override fun writeTo(sink: BufferedSink) {
            val initialLength = file.length()
            sink.write(prefix)
            FileInputStream(file).use { input ->
                val buffer = ByteArray(48 * 1024)
                val encoder = Base64.getEncoder()
                var total = 0L
                while (true) {
                    val count = readChunk(input, buffer)
                    if (count <= 0) break
                    total += count
                    val encoded = if (count == buffer.size) encoder.encode(buffer) else encoder.encode(buffer.copyOf(count))
                    sink.write(encoded)
                }
                if (total != initialLength) throw IOException("Save archive changed during upload")
            }
            sink.write(suffix)
        }

        private fun readChunk(input: InputStream, buffer: ByteArray): Int {
            var total = 0
            while (total < buffer.size) {
                val read = input.read(buffer, total, buffer.size - total)
                if (read < 0) break
                total += read
            }
            return total
        }
    }

    companion object {
        private const val API_VERSION = "2022-11-28"
        private const val JSON_ACCEPT = "application/vnd.github+json"
        private const val RAW_ACCEPT = "application/vnd.github.raw+json"
        private const val MAX_JSON_BYTES = 16 * 1024 * 1024
        internal const val MAX_ARCHIVE_BYTES = 100L * 1024 * 1024
        private const val CONTENTS_LIMIT = 1_000
        private const val MAX_CONFLICT_RETRIES = 3
        private const val REMOTE_FUTURE_TOLERANCE_MS = 24L * 60 * 60 * 1000
        private const val DEFAULT_API = "https://api.github.com/"
        private val JSON: MediaType = "application/json; charset=utf-8".toMediaType()
        private val SHA = Regex("[0-9a-f]{40}")
        private val LOGIN = Regex("[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?")
        private val ENGINE = Regex("[A-Z0-9_]+")
        private val REMOTE_SORT = compareByDescending<RemoteSaveVersion> { it.createdAt }.thenByDescending { it.contentHash }
    }
}
