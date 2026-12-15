package consumer

import com.mtzaquia.continuum.*

private suspend fun invalid() {
    val local = Bucket<Int>()
    val snapshot = Bucket(remote = RemoteSource.snapshot { 1 })
    val remote = RemoteSource.initial(first = { Page(1, "key") }, next = { Page(2, null) })
    val pages = RemoteSource.initial(first = { Page(listOf(1), 1) }, next = { Page(listOf(it), null) })
    val byId = RemoteSource.identified(id = String::length, first = { Page(listOf("a"), 1) }, next = { Page(listOf("b")) })
    Bucket(byId) { key: String -> MutationPlan.updateItem(key) { it } } // reject
    val wrongCursor: Page<Int, String> = Page(1, 2) // reject
    val paged = Bucket(pages)
    val query = LocalPageSource.initial(first = { Page(listOf(1), 2) }) { Page(listOf(it), null) }
    Bucket(local = query, remote = pages) // reject
    Bucket(local = query, remote = RemoteSource.snapshot { listOf(1) }) // reject
    Bucket(local = query).load(LoadPolicy.Remote) // reject
    Bucket(local = query).mutate(1) // reject
    val mutable = Bucket(LocalSource.memory(3)) { add: Int -> MutationPlan.update { Availability.Available(it + add) } }
    val text = LocalSource.memory("text")
    val indexed = Bucket(LocalSource.memory(IdentifiedList(listOf(1)) { it }))

    val localLoader: LocalLoading = local
    localLoader.load(LoadPolicy.Remote) // reject
    val remoteLoader: RemoteLoading = snapshot
    remoteLoader.load() // reject
    remoteLoader.error // reject
    val pager: Paginating = paged
    pager.load() // reject
    pager.value // reject
    val editor: Mutating<Int> = mutable
    editor.mutate("wrong") // reject
    editor.reset() // reject
    val noEditor: Mutating<Int> = local // reject
    val wrongLoader: RemoteLoading = Bucket(query) // reject
    val wrongRemote: LocalLoading = paged // reject
    val derived = Composition(Input(local)) { it }
    Composition(local, snapshot) { a: String, b: Int -> a + b } // reject
    Composition(local, snapshot) { a, b -> a + b }.reset() // reject
    val noPages: Paginating = derived // reject
    val noRefresh: RemoteLoading = derived // reject
    val noLocal: LocalLoading = derived // reject
    val noEdits: Mutating<Int> = derived // reject
    val noReset: Resetting = derived // reject
    val resetter: Resetting = local
    resetter.load() // reject
    resetter.value // reject
    resetter.close() // reject
    val source: Source<Int> = local
    source.reset() // reject
    val view: PaginatedSource<List<Int>> = paged
    view.mutate(1) // reject
    view.reset() // reject
    source.loadNext() // reject
    val invalidSource: PaginatedSource<Int> = snapshot // reject
    source.latest // reject
    local.latest // reject
    Composition(Input(snapshot)) { it }.latest // reject
    local.load(LoadPolicy.Remote) // reject
    local.loadNext() // reject
    local.pagination // reject
    local.paginationStates // reject
    local.mutate(1) // reject
    snapshot.loadNext() // reject
    snapshot.pagination // reject
    snapshot.mutate(1) // reject
    paged.mutate(1) // reject
    paged[1] // reject
    indexed["wrong key"] // reject
    indexed.mutate(1) // reject
    mutable.load(LoadPolicy.Remote) // reject
    mutable.mutate("wrong operation") // reject
    local.value = Availability.Available(1) // reject
    local.snapshots.value = Update() // reject
    local.snapshots.emit(Update()) // reject
    local.request(LoadPolicy.Remote) // reject
    snapshot.requestPage() // reject
    Bucket(remote) // reject
    Bucket(remote, text) // reject
    Bucket(remote, LocalSource.memory(1)) // reject
    Bucket(pages, LocalSource.memory(listOf(1))) // reject
    Bucket(RemoteSource.snapshot { 1 }, PaginatedLocalSource.list<Int>()) // reject
    Bucket(RemoteSource.snapshot<Int> { 1 }, text) // reject
    val invalidKind: Bucket<Int, Nothing, LoadingKind.Local> = snapshot // reject
    val invalidOp: Bucket<Int, String, LoadingKind.Local> = mutable // reject
    val invalidPage: Bucket<Int, Nothing, LoadingKind.RemotePaginated> = local // reject
    val wrong: Availability<String> = indexed[1] // reject
    val mixed: Update<Int> = text // reject
    MutationPlan.update<Int> { "wrong" } // reject
    MutationPlan.updateValue<Int> { null } // reject
    MutationPlan.updateValue<Int> { Availability.Unavailable } // reject
    RemoteSource.initial<Int, String>(first = { Page(1, 2) }, next = { Page(1, null) }) // reject
    mutable.reset("key") // reject
    local.loadForComposition(CompositionLoadPolicy.Local) // reject
    Composition(Input(snapshot)) { it }.mutate(0) // reject
    Partitioned { _: String -> local }[1] // reject
}
