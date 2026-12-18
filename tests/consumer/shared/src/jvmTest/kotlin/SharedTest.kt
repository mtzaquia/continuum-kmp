package sample.shared

import com.mtzaquia.continuum.*
import kotlin.test.*
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.runBlocking

class SharedTest {
    @Test fun migratePostEdits() = runBlocking {
        withTimeout(10_000) {
            val events = MutableSharedFlow<Unit>()
            var disk: Availability<IdentifiedList<Int, Post>> = Availability.Unavailable
            val store = LocalSource.read({ disk }, invalidations = events) { request ->
                if (request is LocalWrite.Replace) disk = request.value
                request.payload
            }
            postsBucket(
                fetch = { listOf(Post(7, "Draft")) },
                save = { Post(it.id, it.title.trim()) },
                local = store,
            ).use { posts ->
                val titles = Mapped(posts) { rows -> rows.map(Post::title) }
                posts.load()
                val saved = posts.rename(Rename(7, " Published "))
                assertEquals(Post(7, "Published"), saved)
                assertEquals(listOf(saved.title), titles.value.get())
                events.emit(Unit)
                titles.snapshots.first { !it.value.isAvailable }
                titles.load(LoadPolicy.Local)
                assertSame(saved, posts[7].get())
            }
        }
    }

    @Test fun generatedCalls() = runBlocking { exerciseGeneratedCalls() }
}
