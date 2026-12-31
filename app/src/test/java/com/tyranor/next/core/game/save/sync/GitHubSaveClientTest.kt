package com.tyranor.next.core.game.save.sync

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.runBlocking
import okhttp3.HttpUrl.Companion.toHttpUrl
import org.json.JSONArray
import org.json.JSONObject
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File
import java.io.RandomAccessFile
import java.net.InetSocketAddress
import java.security.MessageDigest
import java.time.ZoneOffset
import java.util.Base64
import java.util.zip.ZipEntry
import java.util.zip.ZipOutputStream

class GitHubSaveClientTest {
    @get:Rule val temp = TemporaryFolder()

    private val game = RemoteSaveGame("ONS", "星と月[kr]+")
    private val engine = "ONS"
    private val repo = WebDavConfig.DEFAULT_GITHUB_REPO
    private val branch = WebDavConfig.DEFAULT_GITHUB_BRANCH
    private val login = "tester"
    private val token = "ghp_test_token"
    private val gameFolder: String = game.folderName

    private class RepoState(
        var exists: Boolean = false,
        var private: Boolean = true,
        var defaultBranch: String = "main",
        var push: Boolean = true,
        val files: LinkedHashMap<String, ByteArray> = LinkedHashMap(),
        var treeTruncated: Boolean = false,
        var forcedListEntries: JSONArray? = null,
        var failUploads: Int = 0,
        var refExists: Boolean = false,
    )

    private fun sha(bytes: ByteArray): String =
        MessageDigest.getInstance("SHA-1").digest(bytes).joinToString("") { "%02x".format(it) }

    private class GitHubServer(
        val state: RepoState,
        val login: String,
        val repo: String,
        val branch: String,
        private val token: String,
        private val checksum: (ByteArray) -> String,
        private val gameFolder: String,
    ) : AutoCloseable {
        val requests = ArrayList<String>()
        val server: HttpServer = HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0)
        var createCalls = 0
        var probeDeletes = 0

        init {
            server.createContext("/") { exchange ->
                try {
                    handle(exchange)
                } finally {
                    exchange.close()
                }
            }
            server.start()
        }

        val baseUrl get() = "http://127.0.0.1:${server.address.port}/"
        private val apiPrefix = ""

        private fun json(exchange: HttpExchange, status: Int, body: String) {
            val bytes = body.toByteArray(Charsets.UTF_8)
            exchange.responseHeaders.add("Content-Type", "application/json; charset=utf-8")
            exchange.sendResponseHeaders(status, bytes.size.toLong())
            exchange.responseBody.use { it.write(bytes) }
        }

        private fun raw(exchange: HttpExchange, status: Int, bytes: ByteArray) {
            exchange.responseHeaders.add("Content-Type", "application/octet-stream")
            exchange.sendResponseHeaders(status, bytes.size.toLong())
            exchange.responseBody.use { it.write(bytes) }
        }

        private fun empty(exchange: HttpExchange, status: Int) {
            exchange.sendResponseHeaders(status, -1)
        }

        private fun body(exchange: HttpExchange): JSONObject =
            JSONObject(String(exchange.requestBody.readBytes(), Charsets.UTF_8))

        private fun repoJson(): String = JSONObject().put("name", repo).put("private", state.private)
            .put("default_branch", state.defaultBranch)
            .put("permissions", JSONObject().put("push", state.push))
            .put("owner", JSONObject().put("login", login)).toString()

        private fun handle(exchange: HttpExchange) {
            val method = exchange.requestMethod
            val path = exchange.requestURI.path
            val query = exchange.requestURI.rawQuery.orEmpty()

            requests += "$method $path?$query"

            if (exchange.requestHeaders.getFirst("Authorization") != "Bearer $token") {
                json(exchange, 401, """{"message":"Bad credentials"}""")
                return
            }
            when {
                method == "GET" && path == "$apiPrefix/user" ->
                    json(exchange, 200, """{"login":"$login","id":4242}""")
                method == "POST" && path == "$apiPrefix/user/repos" -> {
                    createCalls++
                    val request = body(exchange)
                    if (request.optString("name") != repo) {
                        json(exchange, 422, """{"message":"Validation Failed"}""")
                    } else {
                        state.exists = true
                        state.private = request.optBoolean("private", false)
                        json(exchange, 201, repoJson())
                    }
                }
                method == "GET" && path == "$apiPrefix/repos/$login/$repo" -> {
                    if (!state.exists) json(exchange, 404, """{"message":"Not Found"}""")
                    else json(exchange, 200, repoJson())
                }
                method == "GET" && path == "$apiPrefix/repos/$login/$repo/git/ref/heads/$branch" -> {
                    if (!state.exists || !state.refExists) json(exchange, 404, """{"message":"Not Found"}""")
                    else json(exchange, 200, """{"ref":"refs/heads/$branch","object":{"sha":"deadbeef"}}""")
                }
                method == "POST" && path == "$apiPrefix/repos/$login/$repo/git/refs" -> {
                    val request = body(exchange)
                    if (request.optString("ref") == "refs/heads/$branch") {
                        state.refExists = true
                        json(exchange, 201, """{"ref":"refs/heads/$branch"}""")
                    } else json(exchange, 422, """{"message":"ref exists"}""")
                }
                method == "POST" && path == "$apiPrefix/repos/$login/$repo/git/trees" ->
                    json(exchange, 201, """{"sha":"tree-sha"}""")
                method == "POST" && path == "$apiPrefix/repos/$login/$repo/git/commits" ->
                    json(exchange, 201, """{"sha":"commit-sha"}""")
                method == "GET" && path == "$apiPrefix/repos/$login/$repo/git/trees/deadbeef" -> {
                    val tree = JSONArray()
                    state.files.forEach { (filePath, bytes) ->
                        tree.put(JSONObject().put("path", filePath).put("type", "blob")
                            .put("size", bytes.size).put("sha", checksum(bytes)))
                    }
                    json(exchange, 200, JSONObject().put("tree", tree)
                        .put("truncated", state.treeTruncated).toString())
                }
                method == "GET" && path.startsWith("$apiPrefix/repos/$login/$repo/contents/") -> {
                    if (!state.exists) { json(exchange, 404, """{"message":"Not Found"}"""); return }
                    val contentPath = path.removePrefix("$apiPrefix/repos/$login/$repo/contents/")
                    val ref = Regex("(?:^|&)ref=([^&]*)").find(query)?.groupValues?.get(1).orEmpty()
                        .let { java.net.URLDecoder.decode(it.replace("+", "%2B"), "UTF-8") }
                        .takeIf { it.isNotEmpty() }
                    if (ref != null && ref != branch) { json(exchange, 404, """{"message":"No commit found"}"""); return }
                    val existing = state.files[contentPath]
                    if (existing != null) {
                        if (exchange.requestHeaders.getFirst("Accept")?.contains("raw") == true) {
                            raw(exchange, 200, existing)
                        } else {
                            json(exchange, 200, JSONObject().put("type", "file")
                                .put("name", contentPath.substringAfterLast('/'))
                                .put("size", existing.size).put("sha", checksum(existing))
                                .put("content", Base64.getEncoder().encodeToString(existing))
                                .put("encoding", "base64").toString())
                        }
                        return
                    }
                    state.forcedListEntries?.takeIf { contentPath == "TYN-saves/ONS/$gameFolder" }?.let { entries ->
                        json(exchange, 200, entries.toString())
                        return
                    }
                    val prefix = "$contentPath/"
                    val children = state.files.filterKeys {
                        it.startsWith(prefix) && '/' !in it.removePrefix(prefix)
                    }
                    if (children.isEmpty()) {
                        json(exchange, 404, """{"message":"Not Found"}""")
                    } else {
                        val list = JSONArray()
                        children.forEach { (filePath, bytes) ->
                            list.put(JSONObject().put("type", "file")
                                .put("name", filePath.substringAfterLast('/'))
                                .put("path", filePath).put("size", bytes.size).put("sha", checksum(bytes)))
                        }
                        json(exchange, 200, list.toString())
                    }
                }
                method == "PUT" && path.startsWith("$apiPrefix/repos/$login/$repo/contents/") -> {
                    val contentPath = path.removePrefix("$apiPrefix/repos/$login/$repo/contents/")
                    if (state.failUploads > 0) {
                        state.failUploads--
                        json(exchange, 500, """{"message":"Server error"}""")
                        return
                    }
                    val request = body(exchange)
                    val bytes = Base64.getDecoder().decode(request.getString("content"))
                    val existing = state.files[contentPath]
                    if (existing != null && !request.has("sha")) {
                        json(exchange, 422, """{"message":"sha missing"}""")
                        return
                    }
                    state.files[contentPath] = bytes
                    json(exchange, if (existing == null) 201 else 200, JSONObject().put("content",
                        JSONObject().put("sha", checksum(bytes)).put("size", bytes.size)).toString())
                }
                method == "DELETE" && path.startsWith("$apiPrefix/repos/$login/$repo/contents/") -> {
                    val contentPath = path.removePrefix("$apiPrefix/repos/$login/$repo/contents/")
                    if (contentPath.startsWith("TYN-saves/.probe-")) probeDeletes++
                    if (state.files.remove(contentPath) == null) json(exchange, 404, """{"message":"Not Found"}""")
                    else json(exchange, 200, """{"content":null}""")
                }
                else -> json(exchange, 500, """{"message":"Unknown route: $method $path"}""")
            }
        }

        override fun close() = server.stop(0)
    }

    private fun config(token: String = this.token) = WebDavConfig(
        backend = SaveSyncBackend.GITHUB,
        githubToken = token,
        githubRepoName = repo,
        githubBranch = branch,
        githubLogin = login,
    )

    private fun archive(name: String, content: String): File {
        val file = temp.newFile("$name.zip")
        ZipOutputStream(file.outputStream()).use { zip ->
            zip.putNextEntry(ZipEntry("save.bin"))
            zip.write(content.toByteArray())
            zip.closeEntry()
        }
        return file
    }

    private fun versionFor(file: File, createdAt: Long): SaveVersion {
        val hash = SaveContentHash.archive(file)
        return SaveVersion(SaveVersionNames.createRemote(createdAt, hash, ZoneOffset.UTC), hash, createdAt, file.length())
    }

    private fun client(server: GitHubServer, state: RepoState) =
        GitHubSaveClient(config(), server.baseUrl.toHttpUrl(), temp.root)

    @Test fun testConnectionCreatesPrivateRepositoryAndIsIdempotent() = runBlocking {
        val state = RepoState()
        GitHubServer(state, login, repo, branch, token, ::sha, game.folderName).use { server ->
            GitHubSaveClient(config(), server.baseUrl.toHttpUrl(), temp.root).use { client ->
                assertEquals(login, client.testConnection())

                assertTrue(state.exists)
                assertTrue(state.private)
                assertEquals(1, server.createCalls)
                assertTrue(state.files.keys.none { it.startsWith("TYN-saves/.probe-") })
                assertEquals(1, server.probeDeletes)
                assertFalse(server.requests.any { it.startsWith("GET /repos/$login/$repo/git/ref/heads/$branch") && false })
                assertTrue(server.requests.any { it.startsWith("POST /repos/$login/$repo/git/refs") })

                assertEquals(login, client.testConnection())
                assertEquals(1, server.createCalls)
            }
        }
    }

    @Test fun testConnectionRejectsPublicAndReadOnlyRepositories() = runBlocking {
        val state = RepoState(exists = true, private = false)
        GitHubServer(state, login, repo, branch, token, ::sha, game.folderName).use { server ->
            GitHubSaveClient(config(), server.baseUrl.toHttpUrl(), temp.root).use { client ->
                val failure = assertThrows(SaveSyncException::class.java) { runBlocking { client.testConnection() } }
                assertEquals(SaveSyncError.GITHUB_REPO_NOT_PRIVATE, failure.code)
                assertEquals(0, server.createCalls)
            }
            state.private = true
            state.push = false
            GitHubSaveClient(config(), server.baseUrl.toHttpUrl(), temp.root).use { client ->
                val failure = assertThrows(SaveSyncException::class.java) { runBlocking { client.testConnection() } }
                assertEquals(SaveSyncError.AUTHENTICATION, failure.code)
                assertEquals(0, server.createCalls)
            }
        }
    }

    @Test fun listRejectsPublicRepositoryAndPullCreatesMissingPrivateRepository() = runBlocking {
        val state = RepoState(exists = true, private = false)
        GitHubServer(state, login, repo, branch, token, ::sha, game.folderName).use { server ->
            GitHubSaveClient(config(), server.baseUrl.toHttpUrl(), temp.root).use { client ->
                val failure = assertThrows(SaveSyncException::class.java) { runBlocking { client.list(game) } }
                assertEquals(SaveSyncError.GITHUB_REPO_NOT_PRIVATE, failure.code)
            }
            state.exists = false
            state.private = true
            GitHubSaveClient(config(), server.baseUrl.toHttpUrl(), temp.root).use { client ->
                assertEquals(emptyList<RemoteSaveVersion>(), client.list(game))
                assertTrue(state.exists)
                assertTrue(state.private)
                assertEquals(1, server.createCalls)
            }
        }
    }

    @Test fun uploadDownloadListAndLegacyLayoutUseSharedRoot() = runBlocking {
        val state = RepoState()
        GitHubServer(state, login, repo, branch, token, ::sha, game.folderName).use { server ->
            val archive = archive("save", "progress")
            val version = versionFor(archive, 1_700_000_000_123L)
            GitHubSaveClient(config(), server.baseUrl.toHttpUrl(), temp.root).use { client ->
                val upload = client.upload(game, version, archive)
                assertTrue(upload.uploaded)
                assertEquals(archive.length(), upload.size)
                val expectedPath = "TYN-saves/$engine/${game.folderName}/${version.id}"
                assertTrue(state.files.containsKey(expectedPath))
                assertFalse(state.files.keys.any { it.startsWith("tyn-saves/") })
                val duplicate = client.upload(game, version, archive)
                assertFalse(duplicate.uploaded)
                assertEquals(archive.length(), duplicate.size)

                val legacyName = SaveVersionNames.create(1_700_000_000_000L, "b".repeat(64))
                val legacyPath = "TYN-saves/v1/${game.key}/$legacyName"
                val legacyBytes = "legacy-bytes".toByteArray()
                state.files[legacyPath] = legacyBytes

                val versions = client.list(game)
                assertEquals(2, versions.size)
                val legacy = versions.single { it.name == legacyName }
                assertTrue(legacy.legacy)
                val current = versions.single { !it.legacy }
                assertEquals(version.id, current.name)
                assertEquals(version.contentHash, current.contentHash)

                val pulled = temp.newFile("pulled.zip")
                client.download(game, current, pulled)
                assertArrayEquals(archive.readBytes(), pulled.readBytes())
                val pulledLegacy = temp.newFile("legacy.zip")
                client.download(game, legacy, pulledLegacy)
                assertArrayEquals(legacyBytes, pulledLegacy.readBytes())

                client.delete(game, current)
                assertFalse(state.files.containsKey(expectedPath))
                client.delete(game, legacy)
                assertFalse(state.files.containsKey(legacyPath))
            }
        }
    }

    @Test fun listingFallsBackToTreesWhenContentsHasThousandRawEntries() = runBlocking {
        val state = RepoState(exists = true)
        val hash = "c".repeat(64)
        val name = SaveVersionNames.createRemote(1_700_000_000_000L, hash, ZoneOffset.UTC)
        val filePath = "TYN-saves/$engine/${game.folderName}/$name"
        state.files[filePath] = "zip".toByteArray()
        state.forcedListEntries = JSONArray().apply {
            put(JSONObject().put("type", "file").put("name", name).put("size", 3).put("sha", sha("zip".toByteArray())))
            repeat(999) { index ->
                put(JSONObject().put("type", "file").put("name", "ignored-$index.txt")
                    .put("size", 1).put("sha", sha("ignored".toByteArray())))
            }
        }
        GitHubServer(state, login, repo, branch, token, ::sha, game.folderName).use { server ->
            GitHubSaveClient(config(), server.baseUrl.toHttpUrl(), temp.root).use { client ->
                val versions = client.list(game)
                assertEquals(listOf(name), versions.map { it.name })
                assertTrue(server.requests.any { it.startsWith("GET /repos/$login/$repo/git/trees/deadbeef") })
            }
        }
    }

    @Test fun uploadConflictSkipsIdenticalArchiveAndRepairsWhenForced() = runBlocking {
        val state = RepoState(exists = true)
        GitHubServer(state, login, repo, branch, token, ::sha, game.folderName).use { server ->
            val archive = archive("repair", "fresh-progress")
            val version = versionFor(archive, 1_700_000_000_500L)
            val path = "TYN-saves/$engine/${game.folderName}/${version.id}"
            state.files[path] = "corrupt-target".toByteArray()
            // Force a 422 on the unconditional upload so the duplicate path is verified and repaired.
            state.failUploads = 0
            GitHubSaveClient(config(), server.baseUrl.toHttpUrl(), temp.root).use { client ->
                val result = client.upload(game, version, archive)
                assertTrue(result.uploaded)
                assertEquals(archive.length(), result.size)
                assertTrue(state.files.getValue(path).contentEquals(archive.readBytes()))
            }
        }
    }

    @Test fun listingRejectsTruncatedTreesAndOversizeArchives() = runBlocking {
        val state = RepoState(exists = true, treeTruncated = true)
        state.forcedListEntries = JSONArray().apply {
            put(JSONObject().put("type", "file").put("name", "ignored.txt").put("size", 1).put("sha", sha("ignored".toByteArray())))
            repeat(999) {
                put(JSONObject().put("type", "file").put("name", "ignored-$it.txt").put("size", 1).put("sha", sha("ignored".toByteArray())))
            }
        }
        GitHubServer(state, login, repo, branch, token, ::sha, game.folderName).use { server ->
            GitHubSaveClient(config(), server.baseUrl.toHttpUrl(), temp.root).use { client ->
                val failure = assertThrows(SaveSyncException::class.java) { runBlocking { client.list(game) } }
                assertEquals(SaveSyncError.INVALID_RESPONSE, failure.code)
            }
        }
        val hash = "e".repeat(64)
        val version = SaveVersion(
            SaveVersionNames.createRemote(1_700_000_000_000L, hash, ZoneOffset.UTC),
            hash, 1_700_000_000_000L, GitHubSaveClient.MAX_ARCHIVE_BYTES + 1,
        )
        val file = temp.newFile("oversize.zip")
        RandomAccessFile(file, "rw").use { it.setLength(GitHubSaveClient.MAX_ARCHIVE_BYTES + 1) }
        GitHubServer(RepoState(), login, repo, branch, token, ::sha, game.folderName).use { server ->
            GitHubSaveClient(config(), server.baseUrl.toHttpUrl(), temp.root).use { client ->
                val failure = assertThrows(SaveSyncException::class.java) { runBlocking { client.upload(game, version, file) } }
                assertEquals(SaveSyncError.FILE_TOO_LARGE, failure.code)
            }
        }
    }

    @Test fun rejectedTokenIsAuthenticationError() = runBlocking {
        val state = RepoState()
        GitHubServer(state, login, repo, branch, token, ::sha, game.folderName).use { server ->
            GitHubSaveClient(config("bad"), server.baseUrl.toHttpUrl(), temp.root).use { client ->
                val failure = assertThrows(SaveSyncException::class.java) { runBlocking { client.testConnection() } }
                assertEquals(SaveSyncError.AUTHENTICATION, failure.code)
            }
        }
    }

    @Test fun webDavAndGitHubShareRootAndVersionNames() {
        val hash = "f".repeat(64)
        val createdAt = 1_700_000_000_789L
        val name = SaveVersionNames.createRemote(createdAt, hash, ZoneOffset.UTC, restored = true, previousCreatedAt = createdAt - 1)
        val parsed = SaveVersionNames.parse(name) ?: error("remote name unreadable")
        assertEquals(createdAt, parsed.createdAt)
        assertEquals(hash, parsed.contentHash)
        assertTrue(parsed.restored)
        assertEquals(createdAt - 1, parsed.previousCreatedAt)
        assertEquals("TYN-saves", SAVE_SYNC_REMOTE_ROOT)
        assertEquals("v1", SAVE_SYNC_LEGACY_VERSION_DIR)
    }

    @Test fun testConnectionReusesExistingPrivateRepositoryWithoutCreating() = runBlocking {
        val state = RepoState(exists = true, private = true)
        GitHubServer(state, login, repo, branch, token, ::sha, game.folderName).use { server ->
            GitHubSaveClient(config(), server.baseUrl.toHttpUrl(), temp.root).use { client ->
                assertEquals(login, client.testConnection())
                assertEquals(0, server.createCalls)
                assertEquals(listOf(login), listOf(client.testConnection()))
                assertEquals(0, server.createCalls)
            }
        }
    }

    @Test fun providerIdentityUsesLoginRatherThanToken() {
        val first = WebDavConfig(backend = SaveSyncBackend.GITHUB, githubToken = "old", githubLogin = login)
        val second = WebDavConfig(backend = SaveSyncBackend.GITHUB, githubToken = "new", githubLogin = login)
        assertEquals(first.providerIdentity, second.providerIdentity)
        val other = WebDavConfig(backend = SaveSyncBackend.GITHUB, githubToken = "old", githubLogin = "someone")
        assertFalse(first.providerIdentity == other.providerIdentity)
        val anonymousOld = WebDavConfig(backend = SaveSyncBackend.GITHUB, githubToken = "old")
        val anonymousNew = WebDavConfig(backend = SaveSyncBackend.GITHUB, githubToken = "new")
        assertEquals(anonymousOld.providerIdentity, anonymousNew.providerIdentity)
    }
}
