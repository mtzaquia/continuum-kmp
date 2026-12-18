package com.mtzaquia.continuum

import kotlinx.coroutines.*
import kotlinx.coroutines.sync.withLock

/** Each reset starts a new lane. Endpoints in older lanes may finish but have lost publication rights. */
internal class Mutations<T>(private val state: BucketState<T>, private val loads: Loading<T>) {
    suspend fun <O> run(name: String, action: suspend MutationExecution<T>.() -> O): O {
        currentCoroutineContext().ensureActive()
        state.scope.ensureActive()
        val done = CompletableDeferred<Unit>()
        val (lane, previous) = state.gate.withLock {
            val lane = state.lane
            (lane to lane.tail).also { lane.tail = done }
        }
        state.log("mutation") { "requested $name queued=${previous != null}" }
        // A cancelled waiter must not let its successor jump over an unfinished predecessor.
        withContext(NonCancellable) { previous?.await() }
        return try {
            currentCoroutineContext().ensureActive()
            state.gate.withLock { requireOwner(lane) }
            val result = Execution(lane, name).action()
            currentCoroutineContext().ensureActive()
            state.gate.withLock {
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
        state.gate.withLock {
            if (lane.tail === done) lane.tail = null
            lane.reset = null
            done.complete(Unit)
        }
    }

    private fun requireOwner(lane: Lane<T>) {
        if (state.lane !== lane) throw CancellationException("Mutation superseded")
        state.scope.ensureActive()
    }

    suspend fun reset(): Unit = coroutineScope {
        val done = CompletableDeferred<Unit>()
        val job = currentCoroutineContext().job
        val (lane, mark) = state.afterCommit {
            state.scope.ensureActive()
            state.log("mutation") { "requested reset" }
            loads.supersede("reset")
            val mark = state.staleMark
            val old = state.lane
            val next = Lane(old.rollback ?: Rollback(state.published))
            next.reset = job
            next.tail = done
            state.lane = next
            old.reset?.cancel()
            state.clear()
            next to mark
        }
        var committing = false
        try {
            if (state.store != null) {
                val previous = checkNotNull(lane.rollback)
                val stored = previous.stored ?: try { state.read() } catch (failure: Exception) {
                    state.failure("read-before-reset", failure)
                    null
                }
                ensureActive()
                state.gate.withLock {
                    requireOwner(lane)
                    state.beginCommit()
                    committing = true
                }
                // A retaining store must see the committed snapshot before reset.
                if (previous.stored != null) {
                    restore(previous.stored)
                    lane.rollback = previous.copy(stored = null)
                    ensureActive()
                }
                state.write(PaginatedLocalWrite.Reset)
                lane.rollback = previous.copy(stored = stored)
            }
            ensureActive()
            state.gate.withLock {
                requireOwner(lane)
                state.clearMark(mark)
                state.publish(state.published.copy(unsaved = false))
                state.log("mutation") { "completed reset" }
                lane.rollback = null
                if (committing) state.finishCommit()
            }
        } catch (failure: Throwable) {
            rollback(lane, committing)
            ensureActive()
            throw failure
        } finally {
            finish(lane, done)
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

    private suspend fun rollback(lane: Lane<T>, committing: Boolean = false) = withContext(NonCancellable) {
        val stored = state.gate.withLock {
            if (state.lane !== lane) return@withContext
            val previous = lane.rollback ?: return@withContext
            lane.rollback = null
            state.publish(previous.published)
            state.log("mutation", trace = true) { "restored prior publication" }
            if (previous.stored != null && !committing) state.beginCommit()
            if (previous.stored == null && committing) state.finishCommit()
            previous.stored
        }
        if (stored != null) {
            try {
                restore(stored)
            } catch (_: Exception) {
                // The store failure has been reported. Preserve the original mutation error.
            } finally {
                state.gate.withLock { state.finishCommit() }
            }
        }
    }

    private inner class Execution(private val lane: Lane<T>, private val name: String) : MutationExecution<T> {
        private suspend fun step(message: String) = state.log("mutation", trace = true) { message }
        override suspend fun noChange() = step("skipped edit reason=no-change")

        override suspend fun beforeRemote() {
            currentCoroutineContext().ensureActive()
            state.gate.withLock { requireOwner(lane) }
            state.log("mutation", trace = true) { "endpoint started operation=$name" }
        }

        override suspend fun reload() = loads.afterMutation(lane, name)

        override suspend fun optimistic(edit: (T) -> Availability<T>?) {
            val proposed = state.afterCommit(verify = { requireOwner(lane) }) {
                val current = state.published.update.value
                if (current !is Availability.Available) return step("skipped edit reason=missing-snapshot")
                val result = edit(current.value) ?: return step("skipped edit reason=missing-entry")
                loads.supersede(name)
                result
            }
            val stored = if (state.store == null) null else state.read()
            currentCoroutineContext().ensureActive()
            state.gate.withLock {
                requireOwner(lane)
                lane.rollback = Rollback(state.published)
                publish(proposed, confirmed = false)
                step("published optimistic edit")
            }
            persist(proposed, stored)
        }

        override suspend fun acknowledge() = withContext(NonCancellable) {
            state.gate.withLock {
                if (state.lane !== lane) return@withLock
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
                    loads.supersede(name)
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
                committed = if (state.store == null) value else state.write(PaginatedLocalWrite.Replace(value))
            } catch (failure: Exception) {
                if (!confirmed) throw failure
                // The commit barrier still protects this lane. Keep the confirmed publication
                // and request validation before a waiting reset or load can proceed.
                state.markStale()
                state.persistenceFailure("persist-confirmation", failure)
                currentCoroutineContext().ensureActive()
            } finally {
                withContext(NonCancellable) {
                    state.gate.withLock {
                        committed?.let {
                            val current = state.published
                            lane.rollback = lane.rollback?.copy(stored = prior)
                            val saved = current.copy(update = current.update.copy(value = it), unsaved = false)
                            state.publish(saved, keepValue = it === value)
                        }
                        state.finishCommit()
                    }
                }
            }
        }
    }
}
