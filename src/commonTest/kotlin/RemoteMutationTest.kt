package com.mtzaquia.continuum

import com.mtzaquia.continuum.Availability.*
import kotlinx.coroutines.*
import kotlin.test.*

class RemoteMutationTest {
    private data class Post(val id: Int, val title: String)
    private data class Rename(val id: Int, val title: String)

    private class PostEdits(scope: RemoteMutationScope<IdentifiedList<Int, Post>>) {
        val create = scope.remote { post: Post -> post.id }
        val rename = scope.updateItem(Rename::id, { post, input -> post.copy(title = input.title) }) {
            MutationConfirmation.updated(Post(it.id, it.title.trim()))
        }
        val clear = scope.update<Unit> { _, _ -> Unavailable }
    }

    private val Mutating<PostEdits>.create get() = mutation(PostEdits::create)
    private val Mutating<PostEdits>.rename get() = mutation(PostEdits::rename)
    private val Mutating<PostEdits>.clear get() = mutation(PostEdits::clear)

    @Test fun savedAdaptersConvertUnitAndKeepTheirOwnerAcrossReset() = bucketScenario {
        val bucket = Bucket(RemoteSource.snapshot { 1 }) {
            remote { input: Int -> assertEquals(42, input) }
        }.tested(::Mapped)
        val submit = bucket.mutate.mapInput { _: Unit -> 42 }.mapOutput { "Done" }
        bucket.reset()
        assertEquals("Done", submit())
        assertEquals(1, bucket.value.get())
    }

    @Test fun adaptersRunOutsideTheQueueAndSkipFailedOutputs() = bucketScenario {
        val started = CompletableDeferred<Unit>()
        val finish = CompletableDeferred<Unit>()
        val bucket = Bucket(RemoteSource.snapshot { 1 }) {
            remote { input: Int ->
                if (input == 1) { started.complete(Unit); finish.await() }
                check(input != 2)
                input
            }
        }.tested(::Mapped)
        val first = async { bucket.mutate(1) }
        started.await()
        val inputs = mutableListOf<String>()
        val outputs = mutableListOf<Int>()
        val submit = bucket.mutate
            .mapInput { input: String -> inputs += input; input.length }
            .mapOutput { output -> outputs += output; output.toString() }
        val queued = async(start = CoroutineStart.UNDISPATCHED) { runCatching { submit("ab") } }
        assertEquals(listOf("ab"), inputs)
        assertFalse(queued.isCompleted)
        finish.complete(Unit)
        first.await()
        assertIs<IllegalStateException>(queued.await().exceptionOrNull())
        assertTrue(outputs.isEmpty())
        assertEquals("3", submit("abc"))
        assertEquals(listOf(3), outputs)
    }

    @Test fun savedOperationsRemainBoundAcrossResetAndIndependentAcrossKeys() = bucketScenario {
        val feeds = Partitioned { key: String ->
            val posts = IdentifiedList(listOf(Post(1, key)), Post::id)
            Bucket(RemoteSource.snapshot { posts }, LocalSource.memory(posts), mutations = ::PostEdits)
        }.tested(::Mapped)
        val editor: Mutating<PostEdits> = feeds["a"]
        val rename = editor.rename
        assertEquals(Post(1, "new"), rename(Rename(1, " new ")))
        assertEquals("new", feeds["a"][1].get().title)
        assertEquals("b", feeds["b"][1].get().title)
        feeds["a"].reset()
        assertEquals(1, editor.create(Post(1, "a")))
        rename(Rename(1, "again"))
        assertEquals("again", feeds["a"][1].get().title)
        editor.clear()
        assertFalse(feeds["a"].isLoaded)
        assertTrue(feeds["b"].isLoaded)
    }

    @Test fun optimisticCreationReturnsOnlyTheServerIdBeforeLocalNormalization() = bucketScenario {
        val disk = mutableListOf<List<Post>>()
        val bucket = Bucket(
            remote = RemoteSource.snapshot { emptyList<Post>() },
            local = LocalSource.read({ Available(emptyList<Post>()) }) { write ->
                write.payload.map { posts ->
                    posts.map { it.copy(title = it.title.trim()) }.also { disk += it }
                }
            },
        ) {
            update({ posts, title: String -> Available(posts + Post(-1, title)) }) { title ->
                assertEquals(Post(-1, "draft"), disk.single().single())
                assertEquals(" draft ", title)
                MutationConfirmation.updated(Available(listOf(Post(7, title))), returning = 7)
            }
        }.tested(::Mapped)
        bucket.load()
        val id: Int = bucket.mutate(" draft ")
        assertEquals(7, id)
        assertEquals(Post(7, "draft"), bucket.value.get().single())
        assertEquals(2, disk.size)
    }

    @Test fun serverOutputIsIndependentOfStoredValue() = bucketScenario {
        val bucket = Bucket(
            remote = RemoteSource.snapshot { 1 },
            local = LocalSource.read({ Available(1) }) { change -> change.payload.map { it * 10 } },
        ) {
            updateValue({ _, n: Int -> n }) { MutationConfirmation.updated(it + 1) }
        }.tested(::Mapped)
        bucket.load()
        assertEquals(3, bucket.mutate(2))
        assertEquals(30, bucket.value.get())
    }

    @Test fun successfulEndpointRefreshesFirstPageAndFailureKeepsPriorCursor() = bucketScenario {
        for (fails in listOf(false, true)) {
            val failure = IllegalStateException("refresh")
            var changed = false
            val bucket = Bucket(RemoteSource.initial(
                first = {
                    if (changed && fails) throw failure
                    if (changed) Page(listOf(10), 11) else Page(listOf(1), 2)
                },
                next = { Page(listOf(it), it + 1) },
            )) {
                remote { _: Unit -> changed = true; "receipt" }
            }.tested(::Mapped)
            bucket.load()
            bucket.loadNext()
            assertEquals("receipt", bucket.mutate())
            assertSame(if (fails) failure else null, bucket.error)
            assertEquals(if (fails) listOf(1, 2) else listOf(10), bucket.value.get())
            bucket.loadNext()
            assertEquals(if (fails) listOf(1, 2, 3) else listOf(10, 11), bucket.value.get())
        }
    }

    @Test fun failureSavingTheRefreshIsALoadError() = bucketScenario {
        val failure = IllegalStateException("store")
        val bucket = Bucket(
            remote = RemoteSource.snapshot { 2 },
            local = LocalSource.read({ Available(1) }) { throw failure },
        ) { remote { _: Unit -> "receipt" } }.tested(::Mapped)
        bucket.load()
        assertEquals("receipt", bucket.mutate())
        assertSame(failure, bucket.error)
        assertEquals(1, bucket.value.get())
    }

    @Test fun rejectedEndpointLeavesInflightLoadAlone() = bucketScenario {
        val started = CompletableDeferred<Unit>()
        val reply = CompletableDeferred<Int>()
        val bucket = Bucket(RemoteSource.snapshot { started.complete(Unit); reply.await() }) {
            remote<Unit, Unit> { error("rejected") }
        }.tested(::Mapped)
        val loading = async { bucket.load() }
        started.await()
        assertFailsWith<IllegalStateException> { bucket.mutate() }
        assertTrue(bucket.isLoading)
        reply.complete(1)
        loading.await()
        assertEquals(Update(Available(1)), bucket.snapshots.value)
    }

    @Test fun refreshSupersedesAnUncommittedPage() = bucketScenario {
        val started = CompletableDeferred<Unit>()
        val finish = CompletableDeferred<Unit>()
        var loads = 0
        val bucket = Bucket(RemoteSource.initial(
            first = { Page(listOf(++loads), 3) },
            next = {
                started.complete(Unit)
                withContext(NonCancellable) { finish.await() }
                Page(listOf(it), null)
            },
        )) { remote { _: Unit -> Unit } }.tested(::Mapped)
        bucket.load()
        val page = async { bucket.loadNext() }
        started.await()
        try {
            bucket.mutate()
            assertFalse(bucket.pagination.isLoadingNextPage)
        } finally { finish.complete(Unit) }
        assertFailsWith<CancellationException> { page.await() }
        assertEquals(listOf(2), bucket.value.get())
        assertTrue(bucket.pagination.hasNextPage)
    }

    @Test fun resetRevokesRefreshWithoutDiscardingEndpointOutput() = bucketScenario {
        for (duringRefresh in listOf(false, true)) {
            val started = CompletableDeferred<Unit>()
            val finish = CompletableDeferred<Int>()
            var loads = 0
            val bucket = Bucket(
                remote = RemoteSource.snapshot {
                    loads++
                    started.complete(Unit)
                    withContext(NonCancellable) { finish.await() }
                },
                local = LocalSource.memory(1),
            ) {
                remote { _: Unit ->
                    if (duringRefresh) 42 else { started.complete(Unit); finish.await() }
                }
            }.tested(::Mapped)
            val edit = async { bucket.mutate() }
            started.await()
            assertEquals(duringRefresh, bucket.isLoading)
            bucket.reset()
            finish.complete(42)
            assertEquals(42, edit.await())
            assertEquals(if (duringRefresh) 1 else 0, loads)
            assertTrue(bucket.snapshots.value.idle)
        }
    }

    @Test fun revokedEndpointReturnsWithoutWaitingForNewerWrites() = bucketScenario {
        val started = CompletableDeferred<Unit>()
        val endpoint = CompletableDeferred<Int>()
        val writing = CompletableDeferred<Unit>()
        val commit = CompletableDeferred<Unit>()
        val bucket = Bucket(
            remote = RemoteSource.snapshot { 2 },
            local = LocalSource.read({ Unavailable }) { request ->
                if (request is LocalWrite.Replace) { writing.complete(Unit); commit.await() }
                request.payload
            },
        ) { remote { _: Unit -> started.complete(Unit); endpoint.await() } }.tested(::Mapped)
        val first = async { bucket.mutate() }
        started.await()
        bucket.reset()
        val newer = async { bucket.load(LoadPolicy.Remote) }
        writing.await()
        endpoint.complete(1)
        try { assertEquals(1, first.await()) } finally { commit.complete(Unit) }
        newer.await()
        assertEquals(2, bucket.value.get())
    }

    @Test fun queuedEditWaitsForRefreshEvenWhenCallerCancels() = bucketScenario {
        class Edits(scope: RemoteMutationScope<Int>) {
            val submit = scope.remote { _: Unit -> Unit }
            val increment = scope.updateValue<Unit, Unit>({ n, _ -> n + 1 }) { error("denied") }
        }
        for (cancel in listOf(false, true)) {
            val started = CompletableDeferred<Unit>()
            val reply = CompletableDeferred<Int>()
            val writes = mutableListOf<Int>()
            val bucket = Bucket(
                remote = RemoteSource.snapshot { started.complete(Unit); reply.await() },
                local = LocalSource.read({ writes.lastOrNull()?.let { Available(it) } ?: Unavailable }) {
                    writes += it.payload.get()
                    it.payload
                },
                mutations = ::Edits,
            ).tested(::Mapped)
            val first = async { bucket.mutation(Edits::submit)() }
            started.await()
            if (cancel) first.cancel()
            val second = async(start = CoroutineStart.UNDISPATCHED) {
                assertFailsWith<IllegalStateException> { bucket.mutation(Edits::increment)() }
            }
            assertFalse(second.isCompleted)
            assertTrue(bucket.isLoading)
            reply.complete(2)
            if (cancel) assertFailsWith<CancellationException> { first.await() } else first.await()
            second.await()
            assertEquals(2, bucket.value.get())
            assertEquals(listOf(2, 3, 2), writes)
        }
    }
}
