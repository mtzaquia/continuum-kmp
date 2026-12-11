package com.mtzaquia.continuum

import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.update
import kotlin.experimental.ExperimentalObjCRefinement
import kotlin.native.HiddenFromObjC

/** Publishes the latest snapshot to new and existing observers. */
@OptIn(ExperimentalObjCRefinement::class)
@HiddenFromObjC
class Bucket<T> {
    private val state = MutableStateFlow(BucketSnapshot<T>())
    val snapshots: StateFlow<BucketSnapshot<T>> = state.asStateFlow()

    internal fun receiveValue(value: T) {
        state.value = BucketSnapshot(SnapshotValue.Available(value))
    }

    internal fun receiveError(error: Throwable) {
        state.update { it.copy(error = error) }
    }

    internal fun reset() {
        state.value = BucketSnapshot()
    }
}
