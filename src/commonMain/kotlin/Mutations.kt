package com.mtzaquia.continuum

import kotlinx.coroutines.*
import kotlinx.coroutines.selects.select

/** Each reset starts a new lane. Endpoints in older lanes may finish but have lost publication rights. */
internal class Mutations<T>(private val state: BucketState<T>, private val loads: Loading<T>) {
    suspend fun <O> run(name: String, action: suspend MutationExecution<T>.() -> O): O {
        currentCoroutineContext().ensureActive()
        state.scope.ensureActive()
        val done = CompletableDeferred<Unit>()
        val (lane, previous) = state.locked {
            val lane = state.lane
            (lane to lane.tail).also { lane.tail = done }
        }
        state.log("mutation") { "requested $name queued=${previous != null}" }
        // A cancelled waiter must not let its successor jump over an unfinished predecessor.
        if (previous != null) withContext(NonCancellable) {
            select<Unit> {
                lane.revoked.onAwait { throw CancellationException("Mutation superseded") }
                previous.onAwait { }
            }
        }
        return try {
            currentCoroutineContext().ensureActive()
            state.locked { requireOwner(lane) }
            val result = Execution(lane, name).action()
            currentCoroutineContext().ensureActive()
            state.locked {
                lane.rollback = null
                state.log("mutation") { "completed $name ${state.published.summary()}" }
            }
            result
        } catch (failure: Throwable) {
            rollback(lane)
            currentCoroutineContext().ensureActive()
            throw failure
        } finally {
            finish(lane, done)
        }
    }

    private suspend fun finish(lane: Lane<T>, done: CompletableDeferred<Unit>) = withContext(NonCancellable) {
        state.locked {
            if (lane.tail === done) lane.tail = null
            lane.editRead = null
            lane.rollback = null
            done.complete(Unit)
        }
    }

    private fun requireOwner(lane: Lane<T>) {
        if (state.lane !== lane) throw CancellationException("Mutation superseded")
        state.scope.ensureActive()
    }

    suspend fun reset() {
        val reset = state.explicitReset {
            state.log("mutation") { "requested reset" }
            beginReset()
        }
        completeReset(reset)
    }

    // Called with the state lock held. Clearing is synchronous even for a
    // getter. The new lane holds later operations behind asynchronous cleanup.
    fun invalidate() {
        val reset = beginReset()
        state.scope.launch {
            try {
                state.perform("invalidation") { completeReset(reset) }
            } catch (_: Exception) {
                ensureActive()
            }
        }
    }

    private class Reset<T>(val lane: Lane<T>, val done: CompletableDeferred<Unit>, val mark: StaleMark?)

    private fun beginReset(): Reset<T> {
        val old = state.lane
        val reset = Reset(Lane(old.rollback), CompletableDeferred(), state.staleMark)
        reset.lane.tail = reset.done
        state.lane = reset.lane
        state.invalidate {
            loads.supersede("reset")
            old.editRead?.cancel()
        }
        old.revoked.complete(Unit)
        return reset
    }

    private suspend fun completeReset(reset: Reset<T>) {
        val lane = reset.lane
        try {
            if (state.store != null) resetStorage(lane)
            currentCoroutineContext().ensureActive()
            state.locked {
                requireOwner(lane)
                state.clearMark(reset.mark)
                state.log("mutation") { "completed reset" }
            }
        } finally {
            finish(lane, reset.done)
        }
    }

    private suspend fun resetStorage(lane: Lane<T>) {
        // A cancelled caller still owes the store an undo. A newer reset can take
        // over before reservation, or wait for our protected undo to finish.
        withContext(NonCancellable) {
            state.afterCommit(verify = { requireOwner(lane) }) { state.beginCommit() }
        }
        try {
            withContext(NonCancellable) {
                lane.rollback?.let { checkpoint ->
                    checkpoint.stored?.let { restore(it) }
                    checkpoint.stored = null
                }
            }
            currentCoroutineContext().ensureActive()
            state.locked { requireOwner(lane) }
            state.write(PaginatedLocalWrite.Reset)
        } finally {
            withContext(NonCancellable) { state.locked { state.finishCommit() } }
        }
    }

    private suspend fun restore(stored: Availability<T>) {
        try {
            state.write(PaginatedLocalWrite.Replace(stored), rollback = true)
        } catch (failure: Exception) {
            state.persistenceFailure("rollback", failure)
            throw failure
        }
    }

    private suspend fun rollback(lane: Lane<T>) = withContext(NonCancellable) {
        val stored = state.locked {
            if (state.lane !== lane) return@withContext
            val previous = lane.rollback ?: return@withContext
            lane.rollback = null
            state.publish(previous.published)
            state.log("mutation", trace = true) { "restored prior publication" }
            if (previous.stored != null) state.beginCommit()
            previous.stored
        }
        if (stored != null) {
            try {
                restore(stored)
            } catch (_: Exception) {
                // The store failure has been reported. Preserve the original mutation error.
            } finally {
                state.locked { state.finishCommit() }
            }
        }
    }

    private inner class Execution(private val lane: Lane<T>, private val name: String) : MutationExecution<T> {
        private suspend inline fun step(message: String) = state.log("mutation", trace = true) { message }
        override suspend fun noChange() = step("skipped edit reason=no-change")

        override suspend fun <O> endpoint(operation: suspend () -> O): O = commitCallback {
            // A reset may have revoked this edit while the worker was waiting to start.
            currentCoroutineContext().ensureActive()
            state.locked { requireOwner(lane) }
            state.log("mutation", trace = true) { "endpoint started operation=$name" }
            operation()
        }

        override suspend fun reload() = loads.afterMutation(lane, name)

        override suspend fun optimistic(edit: (T) -> Availability<T>?) {
            val proposed = state.afterCommit(verify = { requireOwner(lane) }) {
                val current = state.published.update.value
                if (current !is Availability.Available) return step("skipped edit reason=missing-snapshot")
                val result = edit(current.value) ?: return step("skipped edit reason=missing-entry")
                loads.supersede(name, currentCoroutineContext()[OperationId])
                requireOwner(lane)
                result
            }
            val stored = if (state.store == null) null else coroutineScope {
                state.locked {
                    requireOwner(lane)
                    lane.editRead = coroutineContext.job
                }
                state.read()
            }
            currentCoroutineContext().ensureActive()
            state.locked {
                requireOwner(lane)
                lane.rollback = Rollback(state.published)
                publish(proposed, confirmed = false)
                step("published optimistic edit")
            }
            persist(proposed, stored)
            state.locked { requireOwner(lane) }
        }

        override suspend fun acknowledge() = withContext(NonCancellable) {
            state.locked {
                if (state.lane !== lane) return@locked
                lane.rollback = null
                step("acknowledged optimistic edit")
            }
        }

        override suspend fun confirm(edit: (Availability<T>) -> Availability<T>) {
            // Once the endpoint has returned a confirmation, caller cancellation can no
            // longer reject that edit. A reset still revokes this lane's right to publish.
            val proposed = withContext(NonCancellable) {
                state.ifOwnedAfterCommit(lane) {
                    val result = edit(state.published.update.value)
                    loads.supersede(name, currentCoroutineContext()[OperationId])
                    if (state.lane !== lane) return@ifOwnedAfterCommit null
                    publish(result, confirmed = true)
                    step("published confirmation")
                    lane.rollback = null
                    result
                }
            } ?: return
            persist(proposed, null, confirmed = true)
        }

        private fun publish(value: Availability<T>, confirmed: Boolean) {
            val old = state.published
            val pending = confirmed || old.unsaved
            if (value.isAvailable) {
                // A server replacement after an optimistic clear inherits the original checkpoint.
                val base = if (old.update.value.isAvailable) old else lane.rollback?.published ?: old
                state.publish(base.copy(update = base.update.copy(value = value), unsaved = pending))
            } else {
                state.publish(Published(Update(), unsaved = pending), reset = true)
            }
            state.beginCommit()
        }

        private suspend fun persist(value: Availability<T>, prior: Availability<T>?, confirmed: Boolean = false) {
            var committed: Availability<T>? = null
            try {
                committed = if (state.store == null) value else state.write(PaginatedLocalWrite.Replace(value), owner = lane)
            } catch (failure: Exception) {
                if (!confirmed) throw failure
                if (state.locked { state.lane !== lane }) return
                withContext(NonCancellable) {
                    state.locked { if (state.lane === lane) state.markStale() }
                }
                state.persistenceFailure("persist-confirmation", failure)
                currentCoroutineContext().ensureActive()
            } finally {
                withContext(NonCancellable) {
                    state.locked {
                        committed?.let {
                            lane.rollback?.stored = prior
                            if (state.lane === lane) state.adoptStored(it)
                        }
                        state.finishCommit()
                    }
                }
            }
        }
    }
}
