package com.mtzaquia.continuum

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull

class IndexedBucketTest {
    private data class Message(val id: String, val text: String)

    @Test
    fun snapshotPreservesOrderAndLooksUpTheLatestItemForEachId() {
        val bucket = IndexedBucket(Message::id)
        val a = Message("a", "first")
        val b = Message("b", "second")
        val edited = a.copy(text = "edited")
        bucket.receiveValue(listOf(a, b, edited))
        val items = (bucket.snapshots.value.value as SnapshotValue.Available).value

        bucket.reset()
        assertEquals(listOf(edited, b), items)
        assertEquals(edited, items.byId("a"))
        assertNull(items.byId("missing"))
        assertEquals(SnapshotValue.Unavailable, bucket.snapshots.value.value)
    }

    @Test
    fun integerIdsAreIndependentOfListPositions() {
        val items = IndexedBucket.Items(listOf(1, 0)) { it }

        assertEquals(1, items[0])
        assertEquals(0, items.byId(0))
    }
}
