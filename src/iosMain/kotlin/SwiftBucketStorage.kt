package com.mtzaquia.continuum.swiftbridge

import com.mtzaquia.continuum.Bucket
import com.mtzaquia.continuum.IndexedBucket

// Keep Swift-owned objects intact while the shared StateFlow holds the snapshot.
open class Payload

class Key(private val value: Payload, private val hash: Int, private val matches: (Payload) -> Boolean) {
    override fun equals(other: Any?) = other is Key && matches(other.value)
    override fun hashCode() = hash
}

class BucketStorage {
    private val bucket = Bucket<Payload>()
    val snapshots get() = bucket.snapshots
    fun receive(value: Payload) = bucket.receiveValue(value)
    fun receiveError(error: Throwable) = bucket.receiveError(error)
    fun reset() = bucket.reset()
}

class Entry(val key: Key, val value: Payload)

class OrderedItems(input: List<Entry>) {
    private val items = IndexedBucket.Items(input, Entry::key)
    val size get() = items.size
    fun at(index: Int): Payload = items[index].value
    fun find(id: Key): Payload? = items.byId(id)?.value
}
