package com.mtzaquia.continuum

import kotlinx.coroutines.*
import kotlinx.coroutines.sync.withLock

// Only page callers receive the source exception. Keep its identity across shared waits.
private typealias Load = Deferred<Result<Unit>>

private class Read(var mayPublish: Boolean, val operation: String?) {
    lateinit var task: Load
    var automatic = false
    var refresh: Load? = null
}

private class Fetching(val page: Boolean, val operation: String?, val mark: StaleMark?) {
    lateinit var task: Load
}

// Work belongs to the bucket scope. Cancelling an await only releases this caller.
private suspend fun awaitLoad(task: Load?, read: Read?) {
    task?.await()?.getOrThrow()
    read?.refresh?.await()?.getOrThrow()
    currentCoroutineContext().ensureActive()
}

internal class Loading<T>(private val state: BucketState<T>) {
    private var local: Read? = null
    private var activeFetch: Fetching? = null

    private fun progress() {
        state.loading.value = local != null || activeFetch?.page == false
        state.pagination.value = state.pagination.value.copy(isLoadingNextPage = activeFetch?.page == true)
    }

    // Called with the gate held. An old task cannot publish after it loses its slot.
    suspend fun supersede(replacement: String) {
        local?.let { state.log("operation") { "superseded local active=${it.operation} replacement=$replacement" } }
        activeFetch?.let { state.log("operation") { "superseded active=${it.operation} replacement=$replacement" } }
        local?.task?.cancel()
        activeFetch?.task?.cancel()
        local = null
        activeFetch = null
        progress()
    }

    private fun stale(): Boolean {
        if (state.staleMark != null) return true
        val interval = state.remote?.staleAfter ?: return false
        val validated = state.published.checkpoint?.validated ?: return true
        return validated.elapsedNow() >= interval
    }

    private fun freshness(): String {
        if (state.staleMark != null) return "freshness=stale reason=explicit"
        val interval = state.remote?.staleAfter ?: return "freshness=unlimited"
        val age = state.published.checkpoint?.validated?.elapsedNow()
        val status = when {
            age == null -> "unvalidated"
            age >= interval -> "stale"
            else -> "fresh"
        }
        val elapsed = if (age == null) "" else " age=${age.secondsText()}"
        return "freshness=$status$elapsed stale-after=${interval.secondsText()}"
    }

    // Page callers handle active fetches themselves. Snapshot callers wait out a
    // pre-mark fetch, then recheck the queue and share the next validation.
    private fun pendingLoad(policy: LoadPolicy?): Deferred<*>? {
        if (policy == null) return null
        val active = activeFetch
        val mark = state.staleMark
        if (policy != LoadPolicy.Local && mark != null && active?.page == false && active.mark !== mark) {
            return active.task
        }
        return state.commit?.takeIf { policy != LoadPolicy.Automatic || active?.page == true }
    }

    private suspend inline fun <V> ready(policy: LoadPolicy? = null, decide: () -> V): V {
        val lane = state.gate.withLock { state.lane }
        while (true) {
            currentCoroutineContext().ensureActive()
            state.scope.ensureActive()
            state.gate.withLock {
                if (state.lane !== lane) throw CancellationException("Reset")
                lane.tail ?: pendingLoad(policy) ?: return decide()
            }.await()
        }
    }

    suspend fun load(policy: LoadPolicy) {
        state.log("load") { "requested policy=${policy.toString().lowercase()} established=${state.publication.snapshots.value.value.isAvailable}" }
        var read: Read? = null
        val automatic = policy == LoadPolicy.Automatic
        val task = ready(policy) {
            val current = state.published
            val established = current.update.value.isAvailable || current.unsaved
            val fetching = activeFetch?.takeUnless { it.page }
            when {
                policy == LoadPolicy.Remote || (policy == LoadPolicy.Local && state.localPages) -> refresh()
                automatic && fetching != null -> {
                    state.log("load") { "joined active=${fetching.operation}" }
                    fetching.task
                }
                policy == LoadPolicy.Local ||
                    (!established && state.store != null) ||
                    (local != null && activeFetch == null && !stale() && !current.unsaved) -> {
                    if (state.store == null) {
                        when {
                            established -> state.log("load") { "returned memory ${current.summary()} ${freshness()}" }
                            activeFetch != null -> state.log("load") { "skipped local read" }
                            else -> miss()
                        }
                        null
                    } else {
                        val active = local?.also {
                            state.log("load") { "joined local active=${it.operation}" }
                        } ?: startRead()
                        if (automatic) active.automatic = true
                        read = active
                        active.task
                    }
                }
                established && !stale() -> {
                    state.log("load") { "returned memory ${current.summary()} ${freshness()}" }
                    null
                }
                state.fetch != null -> {
                    if (!state.localPages) state.log("load") { "requires remote validation ${freshness()}" }
                    refresh()
                }
                else -> { miss(); null }
            }
        }
        awaitLoad(task, if (automatic) read else null)
    }

    private suspend fun miss() {
        state.log("load") { "local unavailable" }
        if (state.published.update.value.isAvailable) state.clear()
        else state.publish(state.published.copy(update = Update(), localError = false))
    }

    private suspend fun startRead(): Read {
        val context = operationContext()
        val read = Read(activeFetch?.page != true && !state.published.unsaved, context[OperationId]?.id)
        local = read
        progress()
        read.task = state.scope.async(context) {
            val result = runCatching { state.read() }
            val job = currentCoroutineContext().job
            withContext(NonCancellable) {
                state.gate.withLock {
                    if (local !== read) throw CancellationException("Read superseded")
                    try {
                        job.ensureActive()
                        if (read.mayPublish && state.commit == null && activeFetch?.page != true) {
                            publishRead(read, result)
                        } else state.log("load") { "skipped local read" }
                    } finally {
                        // Keep loading true across the handoff to automatic validation.
                        local = null
                        progress()
                    }
                }
            }
            Result.success(Unit)
        }
        return read
    }

    private suspend fun publishFailure(error: Throwable, local: Boolean) {
        if (error is Error) throw error
        if (DIAGNOSTICS) state.failure("load", error)
        // A source can cancel its own request while the shared load is still active.
        if (error is CancellationException) return
        val old = state.published
        state.publish(old.copy(update = old.update.copy(error = error), localError = local), keepValue = true)
    }

    private suspend fun publishRead(read: Read, result: Result<Availability<T>>) {
        val old = state.published
        val value = result.getOrElse {
            publishFailure(it, local = true)
            return
        }
        val validate = read.automatic && state.remote != null && (!value.isAvailable || stale())
        if (value.isAvailable) {
            val error = if (old.localError) null else old.update.error
            state.publish(old.copy(update = Update(value, error), localError = false))
            state.log("load") { "published local ${state.published.summary()}" }
        } else if (!validate) miss()
        if (validate && read.refresh == null) {
            state.log("load") { "requires remote validation ${freshness()}" }
            read.refresh = refresh()
        }
    }

    // The caller owns the mutation queue slot. A public load would wait on that same slot.
    suspend fun afterMutation(lane: Lane<T>, name: String) = withContext(NonCancellable) {
        val task = state.ifOwnedAfterCommit(lane) {
            if (!state.scope.isActive) return@ifOwnedAfterCommit null
            state.log("mutation", trace = true) { "refreshing after endpoint success" }
            supersede(name)
            state.markStale()
            startFetch(checkNotNull(state.remote).fetch)
        }
        // A successful endpoint keeps its result even if reset cancels this refresh.
        task?.join()
        Unit
    }

    private suspend fun refresh(): Load {
        val active = activeFetch
        if (active != null && !active.page) {
            state.log("load") { "joined active=${active.operation}" }
            return active.task
        }
        if (active != null) state.log("operation") { "superseded page active=${active.operation} replacement=load" }
        active?.task?.cancel()
        val task = startFetch(checkNotNull(state.fetch))
        local?.let { if (it.automatic && it.refresh == null) it.refresh = task }
        return task
    }

    suspend fun next() {
        state.log("pagination") { "requested" }
        while (true) {
            var wait: Read? = null
            var retry = false
            val task = ready {
                val fetching = activeFetch
                val read = local
                val current = state.published
                val checkpoint = current.checkpoint
                when {
                    fetching != null -> {
                        retry = !fetching.page
                        state.log("pagination") { (if (retry) "waiting" else "joined") + " active=${fetching.operation}" }
                        fetching.task
                    }
                    read != null && read.automatic && !current.update.value.isAvailable -> {
                        wait = read
                        retry = true
                        read.task
                    }
                    checkpoint == null || !current.update.value.isAvailable -> throw InitialPageNotLoaded(state.name)
                    checkpoint.next == null -> {
                        state.log("pagination") { "exhausted ${current.summary()}" }
                        null
                    }
                    else -> startFetch(checkpoint.next, current)
                }
            }
            awaitLoad(task, wait)
            if (!retry) return
        }
    }

    private suspend fun startFetch(fetch: Fetch<T>, base: Published<T>? = null): Load {
        val context = operationContext()
        val current = Fetching(base != null, context[OperationId]?.id, state.staleMark)
        activeFetch = current
        progress()
        current.task = state.scope.async(context) {
            val job = currentCoroutineContext().job
            val result = runCatching {
                state.log("load", trace = true) { if (state.localPages) "local read started" else "fetch started" }
                val response = coroutineScope { runCatching { fetch() } }.getOrThrow()
                state.gate.withLock {
                    job.ensureActive()
                    if (activeFetch !== current) throw CancellationException("Fetch superseded")
                    if (state.store != null) state.beginCommit()
                }
                val committed = store(response.value, base)
                val checkpoint = Checkpoint(base?.checkpoint?.validated ?: state.clock.markNow(), response.next)
                Published(
                    Update(Availability.Available(committed), base?.update?.error),
                    localError = base?.localError ?: false,
                    checkpoint = checkpoint,
                )
            }
            withContext(NonCancellable) {
                state.gate.withLock {
                    if (activeFetch !== current) throw CancellationException("Fetch superseded")
                    try {
                        job.ensureActive()
                        result.fold(onSuccess = {
                            if (!current.page) state.clearMark(current.mark)
                            local?.mayPublish = false
                            state.publish(it, refresh = base == null)
                            state.log(if (current.page) "pagination" else "load") {
                                val origin = if (state.localPages) "local" else "remote"
                                "completed $origin ${it.summary()}"
                            }
                        }, onFailure = {
                            if (!current.page) publishFailure(it, local = state.localPages)
                        })
                    } finally {
                        activeFetch = null
                        progress()
                        state.finishCommit()
                    }
                }
            }
            // A waiting page rechecks the cursor after any snapshot outcome.
            if (current.page) result.map { Unit } else Result.success(Unit)
        }
        return current.task
    }

    private suspend fun store(incoming: T, base: Published<T>?): T {
        if (state.store == null) {
            return if (base == null) incoming else checkNotNull(state.append)(base.update.value.get(), incoming)
        }
        if (base == null) {
            val change = if (state.remote?.kind == LoadingKind.RemotePaginated) PaginatedLocalWrite.InitialPage(incoming)
                         else PaginatedLocalWrite.Replace(Availability.Available(incoming))
            return state.write(change).get()
        }
        // A confirmed edit must reach disk before a store can merge a page into it.
        if (base.unsaved) {
            val stored = state.write(PaginatedLocalWrite.Replace(base.update.value))
            state.gate.withLock {
                state.publish(base.copy(update = base.update.copy(value = stored), unsaved = false))
            }
        }
        return state.write(PaginatedLocalWrite.NextPage(incoming)).get()
    }
}
