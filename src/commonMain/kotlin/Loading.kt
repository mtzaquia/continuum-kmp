package com.mtzaquia.continuum

import kotlinx.coroutines.*
import kotlinx.coroutines.sync.withLock

// Carry source failures as data so each waiter sees the exact error in the publication.
private typealias Load = Deferred<Result<Unit>>

private class Read(var mayPublish: Boolean) {
    lateinit var task: Load
    var automatic = false
    var refresh: Load? = null
}

private class Fetching(val page: Boolean) {
    lateinit var task: Load
}

// A caller owns its wait, never the fetch. Report cancellation after shared work settles.
private suspend fun awaitLoad(task: Load?, read: Read?) {
    val result = withContext(NonCancellable) {
        runCatching {
            task?.await()?.getOrThrow()
            read?.refresh?.await()?.getOrThrow()
        }
    }
    currentCoroutineContext().ensureActive()
    result.exceptionOrNull()?.let { throw it }
}

internal class Loading<T>(private val state: BucketState<T>) {
    private var local: Read? = null
    private var remote: Fetching? = null

    private fun progress() {
        state.loading.value = local != null || remote?.page == false
        state.pagination.value = state.pagination.value.copy(isLoadingNextPage = remote?.page == true)
    }

    // Called with the gate held. An old task cannot publish after it loses its slot.
    fun supersede() {
        local?.task?.cancel()
        remote?.task?.cancel()
        local = null
        remote = null
        progress()
    }

    private fun stale(): Boolean {
        val interval = state.remote?.staleAfter ?: return false
        val validated = state.published.checkpoint?.validated ?: return true
        return validated.elapsedNow() >= interval
    }

    private suspend inline fun <V> ready(waitForCommit: () -> Boolean, decide: () -> V): V {
        val lane = state.gate.withLock { state.lane }
        while (true) {
            currentCoroutineContext().ensureActive()
            state.scope.ensureActive()
            state.gate.withLock {
                if (state.lane !== lane) throw CancellationException("Reset")
                lane.tail ?: state.commit?.takeIf { waitForCommit() } ?: return decide()
            }.await()
        }
    }

    suspend fun load(policy: LoadPolicy) {
        state.log("load $policy")
        var read: Read? = null
        val automatic = policy == LoadPolicy.Automatic
        val task = ready({ !automatic || remote?.page == true }) {
            val current = state.published
            val established = current.update.value.isAvailable || current.unsaved
            val fetching = remote?.takeUnless { it.page }
            when {
                policy == LoadPolicy.Remote -> refresh()
                automatic && fetching != null -> fetching.task
                policy == LoadPolicy.Local ||
                    (!established && state.local.store != null) ||
                    (local != null && remote == null && !stale() && !current.unsaved) -> {
                    if (state.local.store == null) {
                        if (!established && remote == null) miss()
                        null
                    } else {
                        val active = local ?: startRead()
                        if (automatic) active.automatic = true
                        read = active
                        active.task
                    }
                }
                established && !stale() -> null
                state.remote != null -> refresh()
                else -> { miss(); null }
            }
        }
        awaitLoad(task, if (automatic) read else null)
    }

    private fun miss() {
        if (state.published.update.value.isAvailable) state.clear()
        else state.publish(state.published.copy(update = Update(), localError = false))
    }

    private fun startRead(): Read {
        val read = Read(remote?.page != true && !state.published.unsaved)
        local = read
        progress()
        read.task = state.scope.async {
            val result = runCatching { state.read() }
            val job = currentCoroutineContext().job
            withContext(NonCancellable) {
                state.gate.withLock {
                    if (local !== read) throw CancellationException("Read superseded")
                    try {
                        job.ensureActive()
                        if (read.mayPublish && state.commit == null && remote?.page != true) publishRead(read, result)
                    } finally {
                        // Keep loading true across the handoff to automatic validation.
                        local = null
                        progress()
                    }
                }
            }
            result.map { Unit }
        }
        return read
    }

    private fun publishRead(read: Read, result: Result<Availability<T>>) {
        val old = state.published
        val value = result.getOrElse {
            state.publish(old.copy(update = old.update.copy(error = it), localError = true))
            state.log("local load failed")
            return
        }
        val validate = read.automatic && state.remote != null && (!value.isAvailable || stale())
        if (value.isAvailable) {
            val error = if (old.localError) null else old.update.error
            state.publish(old.copy(update = Update(value, error), localError = false))
        } else if (!validate) miss()
        if (validate && read.refresh == null) read.refresh = refresh()
    }

    private fun refresh(): Load {
        val active = remote
        if (active != null && !active.page) return active.task
        active?.task?.cancel()
        val task = startFetch(checkNotNull(state.remote).fetch)
        local?.let { if (it.automatic && it.refresh == null) it.refresh = task }
        return task
    }

    suspend fun next() {
        state.log("next page")
        while (true) {
            var wait: Read? = null
            var retry = false
            val task = ready({ false }) {
                val fetching = remote
                val read = local
                val current = state.published
                val checkpoint = current.checkpoint
                when {
                    fetching != null -> {
                        retry = !fetching.page
                        fetching.task
                    }
                    read != null && read.automatic && !current.update.value.isAvailable -> {
                        wait = read
                        retry = true
                        read.task
                    }
                    checkpoint == null || !current.update.value.isAvailable -> throw InitialPageNotLoaded(state.name)
                    checkpoint.next == null -> null
                    else -> startFetch(checkpoint.next, current)
                }
            }
            awaitLoad(task, wait)
            if (!retry) return
        }
    }

    private fun startFetch(fetch: Fetch<T>, base: Published<T>? = null): Load {
        val current = Fetching(base != null)
        remote = current
        progress()
        current.task = state.scope.async {
            val job = currentCoroutineContext().job
            val result = runCatching {
                state.log("fetch started", trace = true)
                val response = coroutineScope { runCatching { fetch() } }.getOrThrow()
                state.gate.withLock {
                    job.ensureActive()
                    if (remote !== current) throw CancellationException("Fetch superseded")
                    if (state.local.store != null) state.beginCommit()
                }
                val committed = store(response.value, base)
                val checkpoint = Checkpoint(base?.checkpoint?.validated ?: state.clock.markNow(), response.next)
                Published(Update(Availability.Available(committed)), checkpoint = checkpoint)
            }
            withContext(NonCancellable) {
                state.gate.withLock {
                    if (remote !== current) throw CancellationException("Fetch superseded")
                    try {
                        job.ensureActive()
                        result.fold(onSuccess = {
                            local?.mayPublish = false
                            state.publish(it, refresh = base == null)
                            state.log("fetch completed")
                        }, onFailure = {
                            val old = state.published
                            state.publish(old.copy(update = old.update.copy(error = it), localError = false))
                            state.log("fetch failed")
                        })
                    } finally {
                        remote = null
                        progress()
                        state.finishCommit()
                    }
                }
            }
            result.map { Unit }
        }
        return current.task
    }

    private suspend fun store(incoming: T, base: Published<T>?): T {
        if (state.local.store == null) {
            return if (base == null) incoming else checkNotNull(state.local.append)(base.update.value.get(), incoming)
        }
        if (base == null) {
            val change = if (state.remote?.kind == RemoteKind.Paginated) LocalWrite.InitialPage(incoming)
                         else LocalWrite.Replace(incoming)
            return state.write(change).get()
        }
        // A confirmed edit must reach disk before a store can merge a page into it.
        if (base.unsaved) {
            val stored = state.write(base.update.value.write())
            state.gate.withLock {
                state.publish(base.copy(update = base.update.copy(value = stored), unsaved = false))
            }
        }
        return state.write(LocalWrite.NextPage(incoming)).get()
    }
}
