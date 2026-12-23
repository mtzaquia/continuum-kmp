package sample.shared

import com.mtzaquia.continuum.*
import kotlin.test.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.MutableStateFlow

class SharedTest {
    @Test fun missingAvatarsDoNotHideAuthors() = runBlocking {
        val authors = Bucket(LocalSource.memory(listOf("Ada", "Grace")))
        var online = false
        val avatars = Bucket(RemoteSource.snapshot {
            check(online) { "offline" }
            mapOf("Ada" to "ada.png")
        })
        val pictures = Input(avatars, loadForwarding = LoadForwarding.IfUnavailable)
            .optional(ignoringErrors = true)
        Composition(authors, pictures) { names, images ->
            names.map { name -> name to images?.get(name) }
        }.use { rows ->
            rows.load()
            assertEquals("offline", avatars.error?.message)
            assertNull(rows.error)
            assertEquals(listOf("Ada" to null, "Grace" to null), rows.value.get())
            online = true
            rows.load()
            assertEquals(listOf("Ada" to "ada.png", "Grace" to null), rows.value.get())
        }
    }

    @Test fun relationshipResolversLeaveTheOwnerThread() = runBlocking {
        withTimeout(10_000) {
            val caller = Thread.currentThread()
            val owner = CoroutineScope(coroutineContext + SupervisorJob(coroutineContext.job))
            try {
                Bucket(LocalSource.memory(listOf("2", "1", "2"))).use { posts ->
                    val ids = Mapped(posts) { it.map(String::toInt) }
                    val input = ids.resolving(owner, { it }) { id ->
                        check(Thread.currentThread() !== caller) { "Resolver ran on the owner thread" }
                        "author $id"
                    }
                    Composition(input) { pair -> pair.root.map { pair.related.getValue(it) } }.use { rows ->
                        rows.load()
                        assertNull(rows.error)
                        assertEquals(listOf("author 2", "author 1", "author 2"), rows.value.get())
                    }
                }
            } finally {
                owner.cancel()
            }
        }
    }

    @Test fun migratePostEdits() = runBlocking {
        withTimeout(10_000) {
            val generation = MutableStateFlow(0)
            var disk: Availability<IdentifiedList<Int, Post>> = Availability.Unavailable
            val store = LocalSource.read({ disk }) { request ->
                if (request is LocalWrite.Replace) disk = request.value
                request.payload
            }
            postsBucket(
                fetch = { listOf(Post(7, "Draft")) },
                save = { Post(it.id, it.title.trim()) },
                local = store,
                invalidationKey = generation,
            ).use { posts ->
                val titles = Mapped(posts) { rows -> rows.map(Post::title) }
                posts.load()
                val saved = posts.rename(Rename(7, " Published "))
                assertEquals(Post(7, "Published"), saved)
                assertEquals(listOf(saved.title), titles.value.get())
                generation.value++
                assertFalse(titles.isLoaded)
                assertEquals(Availability.Unavailable, posts[7])
                titles.load(LoadPolicy.Local)
                assertSame(saved, posts[7].get())
            }
        }
    }

    @Test fun generatedCalls() = runBlocking { exerciseGeneratedCalls() }
}
