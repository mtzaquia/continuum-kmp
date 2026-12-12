package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlin.test.*
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TestTimeSource

class PaginationTest {
    private data class Message(val id: Int, val text: String)

    @Test fun nullItemIsDifferentFromMissingId() = scenario {
        val seed = IdentifiedList(listOf(null, 2)) { it ?: -1 }
        val bucket = Bucket(LocalSource.memory(seed)) { id: Int ->
            MutationPlan.updateItem(id) { it ?: 1 }
        }
        assertNull(bucket[-1].get())
        assertEquals(Unavailable, bucket[42])
        bucket.mutate(-1)
        assertEquals(listOf(1, 2), bucket.value.get().ids)
    }

    @Test fun indexedPagesUpdateInPlaceIncludingIntegerIds() = scenario {
        val a = Message(1, "first")
        val b = Message(0, "second")
        val edited = a.copy(text = "edited")
        fun items(vararg messages: Message) = IdentifiedList(messages.toList(), Message::id)
        val remote = RemoteSource.initial(
            first = { Page(items(a, b), 2) },
            next = { Page(items(edited, Message(3, "new")), null) },
        )
        val bucket = Bucket(remote)
        assertEquals(Unavailable, bucket[0])
        assertFailsWith<InitialPageNotLoaded> { bucket.loadNext() }
        bucket.load()
        val initial = bucket.value.get()
        assertEquals(a, initial[0])
        assertEquals(b, bucket[0].get())
        bucket.loadNext()
        assertEquals(listOf(1, 0, 3), bucket.value.get().ids)
        assertEquals(edited, bucket[1].get())
        assertEquals(a, initial.byId(1))
        assertEquals(listOf(edited, b), items(a, b, edited))
        assertFalse(bucket.pagination.hasNextPage)
        bucket.loadNext()
        bucket.reset()
        assertEquals(Unavailable, bucket[1])
    }

    @Test fun failedPageRetriesCursorAndSuccessfulPageDoesNotRenewFreshness() = scenario {
        val time = TestTimeSource()
        var loads = 0
        var fail = true
        val bucket = Bucket(remote = RemoteSource.initial(
            staleAfter = 5.seconds,
            first = { Page(listOf(++loads), 7) },
            next = { check(!fail); Page(listOf(it, it), null) },
        ))
        bucket.clock = time
        bucket.load()
        time += 6.seconds
        assertFails { bucket.loadNext() }
        assertTrue(bucket.pagination.hasNextPage)
        assertNotNull(bucket.error)
        fail = false
        bucket.loadNext()
        assertNull(bucket.error)
        assertEquals(listOf(1, 7, 7), bucket.value.get())
        bucket.load()
        assertEquals(listOf(2), bucket.value.get())
    }

    @Test fun nestedPageMergePreservesSiblings() = scenario {
        data class Feed(val title: String, val ids: List<Int>)
        val bucket = Bucket(
            remote = RemoteSource.initial(
                first = { Page(Feed("one", listOf(1)), 2) },
                next = { Page(Feed("two", listOf(it)), null) },
            ),
            local = PaginatedLocalSource.memory { a, b -> a.copy(ids = a.ids + b.ids) },
        )
        bucket.load()
        bucket.loadNext()
        assertEquals(Feed("one", listOf(1, 2)), bucket.value.get())
    }

    @Test fun unsavedConfirmationIsRetriedBeforeMergingIntoStorage() = scenario {
        val writes = mutableListOf<LocalWrite<List<Int>>>()
        var disk: Availability<List<Int>> = Unavailable
        var rejectReplace = true
        var rejectPage = true
        val bucket = Bucket(
            remote = RemoteSource.initial(first = { Page(listOf(1), 2) }, next = { Page(listOf(it), null) }),
            local = PaginatedLocalSource.read({ disk }) { change ->
                writes += change
                disk = when (change) {
                    is LocalWrite.NextPage -> { check(!rejectPage); Available(disk.get() + change.value) }
                    is LocalWrite.Replace -> { check(!rejectReplace); Available(change.value + 8) }
                    else -> change.payload
                }
                disk
            },
            mutate = { value: Int -> MutationPlan.remote({ value }) { _, v ->
                MutationApplication.Update(Available(listOf(v)))
            } },
        )
        bucket.load()
        assertIs<MutationResult.CompletedWithPersistenceFailure>(bucket.mutate(5))
        bucket.load(LoadPolicy.Local)
        assertFails { bucket.loadNext() }
        assertEquals(Available(listOf(5)), bucket.value)
        assertTrue(writes.last() is LocalWrite.Replace)
        rejectReplace = false
        assertFails { bucket.loadNext() }
        assertEquals(Available(listOf(5, 8)), bucket.value)
        rejectPage = false
        bucket.loadNext()
        assertEquals(Available(listOf(5, 8, 2)), disk)
        assertEquals(disk, bucket.value)
        assertIs<LocalWrite.InitialPage<*>>(writes.first())
        assertEquals(3, writes.count { it is LocalWrite.Replace })
    }
}
