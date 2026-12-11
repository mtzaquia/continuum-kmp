package com.mtzaquia.continuum

import kotlin.experimental.ExperimentalObjCRefinement
import kotlin.native.HiddenFromObjC

/** Publishes immutable collections in insertion order, with lookup by stable ID. */
@OptIn(ExperimentalObjCRefinement::class)
@HiddenFromObjC
class IndexedBucket<ID, Item>(private val id: (Item) -> ID) {
    class Items<ID, Item> internal constructor(input: List<Item>, id: (Item) -> ID) : Iterable<Item> {
        private val byID = input.associateBy(id)
        private val ordered = buildList(byID.size) { addAll(byID.values) }

        val size: Int get() = ordered.size
        fun at(index: Int): Item = ordered[index]
        operator fun get(id: ID): Item? = byID[id]
        override fun iterator(): Iterator<Item> = ordered.iterator()
    }

    private val bucket = Bucket<Items<ID, Item>>()
    val snapshots get() = bucket.snapshots

    internal fun receiveValue(items: List<Item>) = bucket.receiveValue(Items(items, id))
    internal fun receiveError(error: Throwable) = bucket.receiveError(error)
    internal fun reset() = bucket.reset()
}
