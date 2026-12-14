package com.mtzaquia.continuum

import kotlinx.atomicfu.locks.SynchronizedObject
import kotlinx.atomicfu.locks.synchronized

/** Creates a value on first access to each key and retains it for the life of this container. */
class Partitioned<Key, out Value>(private val create: (Key) -> Value) {
    private val lock = SynchronizedObject()
    private val partitions = mutableMapOf<Key, Lazy<Value>>()

    operator fun get(key: Key): Value {
        val partition = synchronized(lock) {
            partitions.getOrPut(key) { lazy { create(key) } }
        }
        // Each lazy value synchronizes its own factory, independently of other keys.
        return partition.value
    }
}
