package com.mtzaquia.continuum

import kotlin.experimental.ExperimentalObjCRefinement
import kotlin.native.HiddenFromObjC

/** Publishes immutable collections in insertion order, with lookup by stable ID. */
@OptIn(ExperimentalObjCRefinement::class)
@HiddenFromObjC
class IndexedBucket<ID, Item>(private val id: (Item) -> ID) {
    class Items<ID, Item> internal constructor(input: List<Item>, id: (Item) -> ID) : AbstractList<Item>() {
        private val itemsById = input.associateBy(id)
        private val ordered = itemsById.values.toList()

        override val size: Int get() = ordered.size
        override fun get(index: Int): Item = ordered[index]

        fun byId(id: ID): Item? = itemsById[id]
    }

    private val bucket = Bucket<Items<ID, Item>>()
    val snapshots get() = bucket.snapshots

    internal fun receiveValue(items: List<Item>) = bucket.receiveValue(Items(items, id))
    internal fun receiveError(error: Throwable) = bucket.receiveError(error)
    internal fun reset() = bucket.reset()
}
