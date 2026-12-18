package com.mtzaquia.continuum

import kotlinx.atomicfu.locks.SynchronizedObject
import kotlinx.atomicfu.locks.synchronized

// The view owns the current result. The bucket must not keep discarded views alive.
internal expect fun <T : Any> weakReference(value: T): () -> T?

internal class Slot<V> {
    val key = Any()
    var current: Lazy<Availability<V>>? = null
}

// Reads and collectors share a conversion, even if a collector falls behind.
// An error-only publication shares this cache with its last successful value.
internal class ValueCache : SynchronizedObject() {
    private var readers: MutableList<() -> Slot<*>?>? = null
    private var retired = false
    private var backlog: MutableMap<Any, Lazy<Availability<*>>>? = null

    fun retire() = synchronized(this) {
        retired = true
        // Move old results out of live views. Only outstanding frames can retain them now.
        readers?.forEach { ref ->
            val slot = ref() ?: return@forEach
            history()[slot.key] = checkNotNull(slot.current)
            slot.current = null
        }
        readers = null
    }

    private fun history() = backlog ?: mutableMapOf<Any, Lazy<Availability<*>>>().also { backlog = it }

    fun <T, V> map(slot: Slot<V>, value: Availability<T>, transform: (T) -> V): Availability<V> {
        if (!value.isAvailable) return Availability.Unavailable
        val result = synchronized(this) {
            if (retired) {
                // A slot's unique key always denotes the same result type.
                @Suppress("UNCHECKED_CAST")
                history().getOrPut(slot.key) { lazy { value.map(transform) } } as Lazy<Availability<V>>
            } else {
                slot.current ?: lazy { value.map(transform) }.also {
                    val refs = readers ?: mutableListOf<() -> Slot<*>?>().also { readers = it }
                    refs.removeAll { ref -> ref() == null }
                    refs.add(weakReference(slot))
                    slot.current = it
                }
            }
        }
        return result.value
    }
}
