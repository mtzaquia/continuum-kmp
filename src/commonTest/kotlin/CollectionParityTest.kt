package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlin.test.*

class CollectionParityTest {
    private data class Card(val id: Int, val code: Int)
    private val cards = listOf(Card(1, 10), Card(2, 20))

    @Test fun sourcesOwnTheirIndexesAndReplacementCanReindexEqualElements() = bucketScenario {
        val byId = IdentifiedList(cards, Card::id)
        val byCode = IdentifiedList(cards, Card::code)
        val a = Bucket(LocalSource.memory(byId), name = "cards") {
            updateValue { _, list: IdentifiedList<Int, Card> -> list }
        }.tested(::Mapped)
        val b = Bucket(LocalSource.memory(byId), name = "cards").tested(::Mapped)
        a.mutations(byCode)
        assertEquals(cards.first(), a[10].get())
        assertEquals(Unavailable, a[1])
        assertEquals(cards.first(), b[1].get())
        assertEquals(Unavailable, b[10])
        assertEquals(listOf(10, 20), a.snapshots.first().value.get().ids)
    }

    @Test fun changedIdentifierIsVisibleOptimisticallyAndRevertedOnRejection() = bucketScenario {
        val entered = CompletableDeferred<Unit>()
        val finish = CompletableDeferred<Unit>()
        val seed = IdentifiedList(cards, Card::id)
        val bucket = Bucket(RemoteSource.snapshot { seed }, LocalSource.memory(seed)) {
            updateItem<Int, Card, Int, Unit>({ id -> id }, { card, _ -> card.copy(id = 3) }) {
                entered.complete(Unit)
                finish.await()
                error("rejected")
            }
        }.tested(::Mapped)
        val edit = async { runCatching { bucket.mutations(1) } }
        entered.await()
        assertEquals(Unavailable, bucket[1])
        assertEquals(listOf(3, 2), bucket.value.get().ids)
        assertEquals(10, bucket[3].get().code)
        finish.complete(Unit)
        assertTrue(edit.await().isFailure)
        assertSame(seed, bucket.value.get())
        assertEquals(Unavailable, bucket[3])
    }

    @Test fun inlineIndexedPageRetainsCustomLookupThroughObservationAndReset() = bucketScenario {
        val bucket = Bucket(remote = RemoteSource.initial(
            first = { Page(IdentifiedList(cards, Card::code), 2) },
            next = { Page(IdentifiedList(listOf(Card(3, 10)), Card::code), null) },
        )).tested(::Mapped)
        repeat(2) {
            bucket.load()
            assertEquals(1, bucket[10].get().id)
            bucket.loadNext()
            val latest = bucket.updates.first().value.get()
            assertEquals(listOf(10, 20), latest.ids)
            assertEquals(3, latest.lookup(10).get().id)
            bucket.reset()
        }
    }

    @Test fun inlineEditablePagesKeepTheIndexEvenForWholeSnapshotEdits() = bucketScenario {
        val bucket = Bucket(remote = RemoteSource.initial(
            first = { Page(IdentifiedList(cards, Card::id), 2) },
            next = { Page(IdentifiedList(listOf(Card(it, 30)), Card::id), null) },
        )) { update { it, card: Card -> Available(it.appending(listOf(card))) } }.tested(::Mapped)
        bucket.load()
        bucket.loadNext()
        assertEquals(30, bucket[2].get().code)
        bucket.mutations(Card(1, 40))
        assertEquals(listOf(Card(1, 40), Card(2, 30)), bucket.value.get())
    }

    @Test fun bothPageProvidersCanIndexOrdinaryListsWithOneSelector() = bucketScenario {
        val first = suspend { Page(cards, "next") }
        val next: suspend (String) -> Page<List<Card>, String> = { cursor ->
            assertEquals("next", cursor)
            Page(listOf(Card(3, 10), Card(4, 30)))
        }
        val local = Bucket(local = LocalPageSource.identified(Card::code, first = first, next = next)).tested(::Mapped)
        val remote = Bucket(remote = RemoteSource.identified(Card::code, first = first, next = next)).tested(::Mapped)
        for (feed in listOf<PaginatedSource<IdentifiedList<Int, Card>>>(local, remote)) {
            feed.load()
            assertEquals(1, feed[10].get().id)
            feed.loadNext()
            assertEquals(listOf(10, 20, 30), feed.value.get().ids)
            assertEquals(3, feed[10].get().id)
            assertFalse(feed.pagination.hasNextPage)
        }
    }

    @Test fun paginatedStoreReceivesEachWriteKindAndOwnsMergedValues() = bucketScenario {
        val changes = mutableListOf<PaginatedLocalWrite<List<Int>>>()
        var disk: Availability<List<Int>> = Unavailable
        val remote = RemoteSource.initial(first = { Page(listOf(1), 2) }) { Page(listOf(it), null) }
        val bucket = Bucket(
            remote = remote,
            local = PaginatedLocalSource.read({ disk }) { change ->
                changes += change
                disk = when (change) {
                    is PaginatedLocalWrite.InitialPage -> Available(change.value + 10)
                    is PaginatedLocalWrite.NextPage -> Available(disk.get() + change.value + 20)
                    else -> change.payload
                }
                disk
            },
            mutations = { updateValue { old, value: Int -> old + value } },
        ).tested(::Mapped)
        bucket.load()
        assertEquals(listOf(1, 10), bucket.value.get())
        bucket.loadNext()
        assertEquals(listOf(1, 10, 2, 20), bucket.value.get())
        bucket.mutations(3)
        bucket.reset()
        assertEquals(listOf<PaginatedLocalWrite<List<Int>>>(
            PaginatedLocalWrite.InitialPage(listOf(1)), PaginatedLocalWrite.NextPage(listOf(2)),
            PaginatedLocalWrite.Replace(Available(listOf(1, 10, 2, 20, 3))), PaginatedLocalWrite.Reset,
        ), changes)
        assertEquals(Unavailable, disk)
    }

    @Test fun seededNestedPagesAndRepeatedInvalidationsClearBothCursorAndValue() = bucketScenario {
        data class Feed(val name: String, val items: IdentifiedList<Int, Card>)
        val events = MutableSharedFlow<Unit>()
        val local = PaginatedLocalSource.memory(
            initial = Available(Feed("seed", IdentifiedList(emptyList(), Card::id))),
            invalidations = events,
        ) { old, page -> old.copy(items = old.items.appending(page.items)) }
        val original = Bucket(
            local = local,
            remote = RemoteSource.initial(
                first = { Page(Feed("first", IdentifiedList(cards, Card::id)), 2) },
                next = { Page(Feed("second", IdentifiedList(listOf(Card(2, 50)), Card::id)), null) },
            ),
        )
        val bucket = original.tested(::Mapped)
        assertEquals("seed", bucket.value.get().name)
        assertFailsWith<InitialPageNotLoaded> { bucket.loadNext() }
        repeat(2) { pass ->
            bucket.load(LoadPolicy.Remote)
            if (pass == 1) {
                bucket.loadNext()
                assertEquals("first", bucket.value.get().name)
                assertEquals(50, bucket.value.get().items.lookup(2).get().code)
            }
            events.emit(Unit)
            bucket.snapshots.first { it.idle }
            assertFalse(bucket.pagination.hasNextPage)
        }
        original.close()
        events.subscriptionCount.first { it == 0 }
    }

    @Test fun removalLeavesAnAvailableEmptyCollection() = bucketScenario {
        val bucket = Bucket(LocalSource.memory(IdentifiedList(cards, Card::id))) {
            updateValue<Unit> { _, _ -> IdentifiedList(emptyList(), Card::id) }
        }.tested(::Mapped)
        bucket.mutations(Unit)
        assertTrue(bucket.value.get().isEmpty())
        assertFalse(bucket[1].isAvailable)
        assertTrue(bucket.isLoaded)
    }
}
