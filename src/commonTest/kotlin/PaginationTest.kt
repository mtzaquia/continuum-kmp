package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TestTimeSource

class PaginationTest {
    private data class Message(val id: Int, val text: String)

    @Test fun customPageStoreInvalidationDropsRowsAndRestartsRemotePaging() = bucketScenario {
        val generation = MutableStateFlow(0)
        var disk: Availability<List<Int>> = Unavailable
        var resets = 0
        val local = PaginatedLocalSource.read({ disk }) { request ->
            disk = when (request) {
                is PaginatedLocalWrite.InitialPage -> Available(request.value)
                is PaginatedLocalWrite.NextPage -> Available(disk.get() + request.value)
                is PaginatedLocalWrite.Replace -> error("Unexpected replacement")
                PaginatedLocalWrite.Reset -> {
                    resets++
                    Unavailable
                }
            }
            disk
        }
        val remote = RemoteSource.initial(
            first = { Page(listOf(1), 2) },
            next = { Page(listOf(it), it + 1) },
        )
        Bucket(remote, local, invalidationKey = generation).use { owner ->
            val bucket = owner.tested(::Mapped)
            bucket.load()
            bucket.loadNext()
            val updates = bucket.updates.take(2).produceIn(this)
            assertEquals(Available(listOf(1, 2)), updates.receive().value)
            assertTrue(bucket.pagination.hasNextPage)

            generation.value++
            assertTrue(updates.receive().idle)
            assertFalse(bucket.pagination.hasNextPage)
            bucket.load(LoadPolicy.Local)
            assertEquals(1, resets)
            assertEquals(Unavailable, disk)
            assertFalse(bucket.isLoaded)

            bucket.load()
            assertEquals(listOf(1), bucket.value.get())
            assertTrue(bucket.pagination.hasNextPage)
        }
    }

    @Test fun nullItemIsDifferentFromMissingId() = bucketScenario {
        val seed = IdentifiedList(listOf(null, 2)) { it ?: -1 }
        val bucket = Bucket(LocalSource.memory(seed)) {
            updateItem({ id: Int -> id }) { item, _ -> item ?: 1 }
        }.tested(::Mapped)
        assertNull(bucket[-1].get())
        assertEquals(Unavailable, bucket[42])
        bucket.mutate(-1)
        assertEquals(listOf(1, 2), bucket.value.get().ids)
    }

    @Test fun indexedPagesUpdateInPlaceIncludingIntegerIds() = bucketScenario {
        val a = Message(1, "first")
        val b = Message(0, "second")
        val edited = a.copy(text = "edited")
        fun items(vararg messages: Message) = IdentifiedList(messages.toList(), Message::id)
        val remote = RemoteSource.initial(
            first = { Page(items(a, b), 2) },
            next = { Page(items(edited, Message(3, "new")), null) },
        )
        val bucket = Bucket(remote).tested(::Mapped)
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

    @Test fun failedPageRetriesCursorAndSuccessfulPageDoesNotRenewFreshness() = bucketScenario {
        val time = TestTimeSource()
        var loads = 0
        var fail = true
        val original = Bucket(remote = RemoteSource.initial(
            staleAfter = 5.seconds,
            first = { Page(listOf(++loads), 7) },
            next = { check(!fail); Page(listOf(it, it), null) },
        ))
        val bucket = original.tested(::Mapped)
        original.clock = time
        bucket.load()
        time += 6.seconds
        assertFails { bucket.loadNext() }
        assertTrue(bucket.pagination.hasNextPage)
        assertNull(bucket.error)
        fail = false
        bucket.loadNext()
        assertNull(bucket.error)
        assertEquals(listOf(1, 7, 7), bucket.value.get())
        bucket.load()
        assertEquals(listOf(2), bucket.value.get())
    }

    @Test fun cancelledPageSourceThrowsAndLeavesCursorForRetry() = bucketScenario {
        var attempts = 0
        val bucket = Bucket(remote = RemoteSource.initial(first = { Page(listOf(1), 2) }) {
            if (++attempts == 1) throw CancellationException("page")
            Page(listOf(it), null)
        }).tested(::Mapped)
        bucket.load()
        assertFailsWith<CancellationException> { bucket.loadNext() }
        assertEquals(Update(Available(listOf(1))), bucket.snapshots.value)
        assertTrue(bucket.pagination.hasNextPage)
        assertFalse(bucket.pagination.isLoadingNextPage)
        bucket.loadNext()
        assertEquals(listOf(1, 2), bucket.value.get())
    }

    @Test fun pageRechecksCursorAfterFailedInitialReadOrFetch() = bucketScenario {
        for (failLocally in listOf(true, false)) {
            val entered = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            val problem = IllegalStateException("initial")
            suspend fun failInitial(): Nothing {
                entered.complete(Unit)
                release.await()
                throw problem
            }
            val bucket = Bucket(
                local = PaginatedLocalSource.read<List<Int>>({
                    if (failLocally) failInitial() else Unavailable
                }) { fail("Unexpected write") },
                remote = RemoteSource.initial<List<Int>, Int>(
                    first = { assertFalse(failLocally); failInitial() },
                    next = { fail("Unexpected page") },
                ),
            ).tested(::Mapped)
            val initial = async { bucket.load() }
            entered.await()
            val page = async(start = CoroutineStart.UNDISPATCHED) {
                assertFailsWith<InitialPageNotLoaded> { bucket.loadNext() }
            }
            assertFalse(page.isCompleted)
            release.complete(Unit)
            initial.await()
            page.await()
            assertSame(problem, bucket.error)
            assertFalse(bucket.pagination.hasNextPage)
        }
    }

    @Test fun pageWaitingForFailedRefreshCanUsePreviousCursor() = bucketScenario {
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val problem = IllegalStateException("refresh")
        var loads = 0
        val bucket = Bucket(remote = RemoteSource.initial(first = {
            if (++loads == 1) Page(listOf(1), 2) else {
                entered.complete(Unit)
                release.await()
                throw problem
            }
        }) { Page(listOf(it), null) }).tested(::Mapped)
        bucket.load()
        val refresh = async { bucket.load(LoadPolicy.Remote) }
        entered.await()
        val page = async(start = CoroutineStart.UNDISPATCHED) { bucket.loadNext() }
        assertFalse(page.isCompleted)
        release.complete(Unit)
        refresh.await()
        page.await()
        assertEquals(Update(Available(listOf(1, 2)), problem), bucket.snapshots.value)
        assertFalse(bucket.pagination.hasNextPage)
    }

    @Test fun pageFailureAndRecoveryPreserveTheSnapshotFailure() = bucketScenario {
        val refreshError = IllegalStateException("refresh")
        val pageError = IllegalStateException("page")
        var loads = 0
        var attempts = 0
        val bucket = Bucket(remote = RemoteSource.initial(
            first = { if (++loads == 2) throw refreshError else Page(listOf(1), 2) },
            next = { if (++attempts == 1) throw pageError else Page(listOf(it), null) },
        )).tested(::Mapped)
        bucket.load()
        bucket.load(LoadPolicy.Remote)
        val before = Update(Available(listOf(1)), refreshError)
        val observed = mutableListOf<Update<List<Int>>>()
        val watcher = launch(Dispatchers.Unconfined) { bucket.updates.collect { observed += it } }
        Composition(Input(bucket)) { it.size }.use { count ->
            val mapped = assertIs<CompositionError>(count.error)
            assertSame(refreshError, mapped.errors.single())
            assertSame(pageError, assertFails { bucket.loadNext() })
            assertSame(mapped, count.error)
            assertEquals(before, bucket.snapshots.value)
            assertTrue(bucket.pagination.hasNextPage)
            assertFalse(bucket.pagination.isLoadingNextPage)
            bucket.loadNext()
            count.snapshots.first { it.value == Available(2) }
            assertSame(refreshError, assertIs<CompositionError>(count.error).errors.single())
            watcher.cancelAndJoin()
            assertEquals(listOf(before, Update(Available(listOf(1, 2)), refreshError)), observed)
            bucket.load(LoadPolicy.Remote)
            assertNull(bucket.error)
            count.snapshots.first { it.error == null }
        }
    }

    @Test fun pageWriteFailureAndRetryKeepLocalErrorUntilSuccessfulRead() = bucketScenario {
        var disk: Availability<List<Int>> = Unavailable
        var failRead = true
        var attempts = 0
        val bucket = Bucket(
            remote = RemoteSource.initial(first = { Page(listOf(1), 2) }) { Page(listOf(it), null) },
            local = PaginatedLocalSource.read({ check(!failRead); disk }) { change ->
                disk = if (change is PaginatedLocalWrite.NextPage) {
                    check(++attempts > 1) { "write" }
                    Available(disk.get() + change.value)
                } else change.payload
                disk
            },
        ).tested(::Mapped)
        bucket.load(LoadPolicy.Remote)
        bucket.load(LoadPolicy.Local)
        val problem = assertNotNull(bucket.error)
        assertEquals("write", assertFails { bucket.loadNext() }.message)
        assertSame(problem, bucket.error)
        bucket.loadNext()
        assertEquals(listOf(1, 2), bucket.value.get())
        assertSame(problem, bucket.error)
        failRead = false
        bucket.load(LoadPolicy.Local)
        assertNull(bucket.error)
    }

    @Test fun nestedPageMergePreservesSiblings() = bucketScenario {
        data class Feed(val title: String, val ids: List<Int>)
        val bucket = Bucket(
            remote = RemoteSource.initial(
                first = { Page(Feed("one", listOf(1)), 2) },
                next = { Page(Feed("two", listOf(it)), null) },
            ),
            local = PaginatedLocalSource.memory { a, b -> a.copy(ids = a.ids + b.ids) },
        ).tested(::Mapped)
        bucket.load()
        bucket.loadNext()
        assertEquals(Feed("one", listOf(1, 2)), bucket.value.get())
    }

    @Test fun unsavedConfirmationIsRetriedBeforeMergingIntoStorage() = bucketScenario {
        val writes = mutableListOf<PaginatedLocalWrite<List<Int>>>()
        var disk: Availability<List<Int>> = Unavailable
        var rejectReplace = true
        var rejectPage = true
        val bucket = Bucket(
            remote = RemoteSource.initial(first = { Page(listOf(1), 2) }, next = { Page(listOf(it), null) }),
            local = PaginatedLocalSource.read({ disk }) { change ->
                writes += change
                disk = when (change) {
                    is PaginatedLocalWrite.NextPage -> { check(!rejectPage); Available(disk.get() + change.value) }
                    is PaginatedLocalWrite.Replace -> if (change.value == disk) disk else {
                        check(!rejectReplace)
                        Available(change.value.get() + 8)
                    }
                    else -> change.payload
                }
                disk
            },
            mutations = { updateValue({ current, _: Int -> current }) { value ->
                MutationConfirmation.updated(listOf(value))
            } },
        ).tested(::Mapped)
        bucket.load()
        assertEquals(listOf(5), bucket.mutate(5))
        bucket.load(LoadPolicy.Local)
        assertFails { bucket.loadNext() }
        assertEquals(Available(listOf(5)), bucket.value)
        assertTrue(writes.last() is PaginatedLocalWrite.Replace)
        rejectReplace = false
        assertFails { bucket.loadNext() }
        assertEquals(Available(listOf(5, 8)), bucket.value)
        rejectPage = false
        bucket.loadNext()
        assertEquals(Available(listOf(5, 8, 2)), disk)
        assertEquals(disk, bucket.value)
        assertIs<PaginatedLocalWrite.InitialPage<*>>(writes.first())
        assertEquals(4, writes.count { it is PaginatedLocalWrite.Replace })
        // Repairing storage while paging still leaves the first page stale.
        bucket.load()
        assertEquals(listOf(1), bucket.value.get())
        assertTrue(bucket.pagination.hasNextPage)
    }
}
