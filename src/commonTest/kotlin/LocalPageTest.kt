package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*

class LocalPageTest {
    @Test fun localQueryCanBeLoadedAndPagedIndependently() = bucketScenario {
        var reads = 0
        val bucket = Bucket(local = LocalPageSource.initial(
            first = { Page(listOf(++reads), 3) },
            next = { Page(listOf(it), null) },
        )).tested(::Mapped)
        val loader: LocalLoading = bucket
        val pages: Paginating = bucket
        loader.load(LoadPolicy.Automatic)
        pages.loadNext()
        assertEquals(listOf(1, 3), bucket.value.get())
        assertFalse(pages.paginationStates.value.hasNextPage)
        loader.load(LoadPolicy.Local)
        assertEquals(listOf(2), bucket.value.get())
        assertTrue(pages.pagination.hasNextPage)
    }

    @Test fun automaticLoadsReuseRowsAndExplicitLoadsRestartTheQuery() = bucketScenario {
        var reads = 0
        var pages = 0
        val bucket = Bucket(local = LocalPageSource.initial(
            first = { Page(listOf(++reads), 1) },
            next = { pages++; Page(listOf(it), null) },
        )).tested(::Mapped)
        val source: PaginatedSource<List<Int>> = bucket
        assertFailsWith<InitialPageNotLoaded> { source.loadNext() }
        Composition(Input(source)) { it }.use { derived ->
            derived.load()
            source.loadNext()
            source.loadNext()
            derived.load()
            assertEquals(1, pages)
            assertEquals(listOf(1, 1), derived.value.get())
            assertFalse(source.pagination.hasNextPage)
            derived.load(CompositionLoadPolicy.Local)
            assertEquals(listOf(2), derived.value.get())
            derived.load(CompositionLoadPolicy.RemoteWhenAvailable)
            assertEquals(listOf(3), derived.value.get())
        }
        bucket.reset()
        assertFalse(source.isLoaded)
        assertFalse(source.pagination.hasNextPage)
        source.load()
        assertEquals(listOf(4), source.value.get())
    }

    @Test fun failedAndCancelledRestartsRetainTheCursorAndPageRetryKeepsTheError() = bucketScenario {
        var reads = 0
        var attempts = 0
        val problem = IllegalStateException("query")
        val bucket = Bucket(local = LocalPageSource.initial(first = {
            when (++reads) {
                2 -> throw problem
                3 -> throw CancellationException("cancelled")
                else -> Page(listOf(1), 2)
            }
        }) {
            check(++attempts > 1) { "page" }
            Page(listOf(it), null)
        }).tested(::Mapped)
        bucket.load()
        repeat(2) { bucket.load(LoadPolicy.Local) }
        assertEquals(Update(Available(listOf(1)), problem), bucket.snapshots.value)
        assertEquals("page", assertFails { bucket.loadNext() }.message)
        assertTrue(bucket.pagination.hasNextPage)
        bucket.loadNext()
        assertEquals(Update(Available(listOf(1, 2)), problem), bucket.snapshots.value)
        bucket.load(LoadPolicy.Local)
        assertEquals(Update(Available(listOf(1))), bucket.snapshots.value)
    }

    @Test fun indexedPagesMergeIntoEditsWithoutChangingTheDatabase() = bucketScenario {
        data class Row(val id: Int, val title: String)
        fun rows(vararg rows: Row) = IdentifiedList(rows.toList(), Row::id)
        val initial = rows(Row(1, "one"), Row(2, "two"))
        val bucket = Bucket(local = LocalPageSource.identified(
            first = { Page(initial, 3) },
            next = { Page(rows(Row(2, "updated"), Row(it, "three")), null) },
        )) { updateItem(Row::id) { _, row -> row } }.tested(::Mapped)
        bucket.load()
        bucket.mutate(Row(1, "edited"))
        bucket.loadNext()
        assertEquals(listOf("edited", "updated", "three"), bucket.value.get().map { it.title })
        bucket.load(LoadPolicy.Local)
        assertEquals(initial, bucket.value.get())
    }

    @Test fun nestedPagesKeepSiblingsAndInvalidateTogether() = bucketScenario {
        data class Feed(val title: String, val rows: List<Int>)
        val events = MutableSharedFlow<Unit>()
        val query = LocalPageSource.initial(
            { Page(Feed("first", listOf(1)), 2) },
            append = { current, page -> current.copy(rows = current.rows + page.rows) },
            invalidations = events,
            next = { Page(Feed("next", listOf(it)), 3) },
        )
        Bucket(local = query).use { original ->
            val bucket = original.tested(::Mapped)
            bucket.load()
            bucket.loadNext()
            assertEquals(Feed("first", listOf(1, 2)), bucket.value.get())
            assertTrue(bucket.pagination.hasNextPage)
            events.emit(Unit)
            bucket.snapshots.first { it.idle }
            assertFalse(bucket.pagination.hasNextPage)
            bucket.load()
            assertEquals(Feed("first", listOf(1)), bucket.value.get())
            assertTrue(bucket.pagination.hasNextPage)
        }
    }

    @Test fun localRestartSupersedesPageAndFencesItsLateResult() = bucketScenario {
        val started = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val bucket = Bucket(local = LocalPageSource.initial(first = { Page(listOf(1), 2) }) {
            started.complete(Unit)
            withContext(NonCancellable) { release.await() }
            Page(listOf(it), null)
        }).tested(::Mapped)
        bucket.load()
        val pending = async { bucket.loadNext() }
        started.await()
        assertFalse(bucket.isLoading)
        assertTrue(bucket.pagination.isLoadingNextPage)
        try { bucket.load(LoadPolicy.Local) } finally { release.complete(Unit) }
        assertFailsWith<CancellationException> { pending.await() }
        assertEquals(listOf(1), bucket.value.get())
        assertEquals(PaginationState(hasNextPage = true), bucket.pagination)
    }
}
