package consumer

import com.mtzaquia.continuum.*

private class Edits(scope: MutationScope<Int>) {
    val add = scope.updateValue { value, n: Int -> value + n }
    val label = "not a mutation"
}

private val Mutating<Edits>.add get() = mutation(Edits::add)

private suspend fun invalid() {
    val events = kotlinx.coroutines.flow.MutableSharedFlow<Unit>()
    Bucket<Int>(invalidationKey = events) // reject
    LocalSource.memory(1, invalidations = events) // reject
    LocalSource.read({ Availability.Available(1) }, invalidations = events) { Availability.Unavailable } // reject
    PaginatedLocalSource.list<Int>(invalidations = events) // reject
    val local = Bucket<Int>()
    Input(local, loads = false) // reject
    Input(local, true) // reject
    Input(local, ignoringErrors = true) // reject
    Composition(local, ignoringErrors = true) { it } // reject
    val named = Bucket(LocalSource.memory(0), mutations = ::Edits)
    val mapped = Mapped(named) { it.toString() }
    val readOnly: Source<Int> = named
    val namedEditor: Mutating<Edits> = mapped
    local.add(2) // reject
    Mapped(local) { it }.add(2) // reject
    readOnly.add(2) // reject
    readOnly.mutation(Edits::add) // reject
    named.mutations // reject
    mapped.mutations // reject
    namedEditor.mutations // reject
    named.mutation(Edits::label) // reject
    namedEditor.reset() // reject
    named.add("wrong") // reject
    mapped.add("wrong") // reject
    val invalidCall: Mutation<Int, String> = namedEditor.add // reject
    val snapshot = Bucket(remote = RemoteSource.snapshot { 1 })
    val customPages = RemoteSource.initial(first = { Page(1, "key") }, next = { Page(2, null) })
    val pages = RemoteSource.initial(first = { Page(listOf(1), 1) }, next = { Page(listOf(it), null) })
    val byId = RemoteSource.identified(id = String::length, first = { Page(listOf("a"), 1) }, next = { Page(listOf("b")) })
    Bucket(byId) { updateItem({ key: String -> key }) { item, _ -> item } } // reject
    val wrongCursor: Page<Int, String> = Page(1, 2) // reject
    val paged = Bucket(pages)
    val query = LocalPageSource.initial(first = { Page(listOf(1), 2) }) { Page(listOf(it), null) }
    Bucket(local = query, remote = pages) // reject
    Bucket(local = query, remote = RemoteSource.snapshot { listOf(1) }) // reject
    Bucket(local = query).load(LoadPolicy.Remote) // reject
    Bucket(local = query).mutate(1) // reject
    val mutable = Bucket(LocalSource.memory(3)) { updateValue { old, add: Int -> old + add } }
    val text = LocalSource.memory("text")
    val indexed = Bucket(LocalSource.memory(IdentifiedList(listOf(1)) { it }))

    val narrowed: Source<Int> = local
    Mapped(narrowed) { it } // reject
    Mapped(local) { it }.close() // reject
    Mapped(mutable) { it.toString() }.mutate("edit") // reject
    val localLoader: LocalLoading = local
    localLoader.markStale() // reject
    local.markStale() // reject
    Bucket(query).markStale() // reject
    localLoader.load(LoadPolicy.Remote) // reject
    val remoteLoader: RemoteLoading = snapshot
    remoteLoader.load() // reject
    remoteLoader.error // reject
    val pager: Paginating = paged
    pager.load() // reject
    pager.value // reject
    val editor: Mutating<Mutation<Int, Unit>> = mutable
    editor.mutate("wrong") // reject
    editor.reset() // reject
    val noEditor: Mutating<Mutation<Int, Unit>> = local // reject
    val wrongLoader: RemoteLoading = Bucket(query) // reject
    val wrongRemote: LocalLoading = paged // reject
    val derived = Composition(Input(local)) { it }
    Composition(local, snapshot) { a: String, b: Int -> a + b } // reject
    Composition(local, snapshot) { a, b -> a + b }.reset() // reject
    val noPages: Paginating = derived // reject
    val noRefresh: RemoteLoading = derived // reject
    val noLocal: LocalLoading = derived // reject
    val noEdits: Mutating<Mutation<Int, Unit>> = derived // reject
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
    source.markStale() // reject
    derived.markStale() // reject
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
    Bucket(customPages) // reject
    Bucket(customPages, text) // reject
    Bucket(customPages, LocalSource.memory(1)) // reject
    Bucket(pages, LocalSource.memory(listOf(1))) // reject
    Bucket(RemoteSource.snapshot { 1 }, PaginatedLocalSource.list<Int>()) // reject
    Bucket(RemoteSource.snapshot<Int> { 1 }, text) // reject
    val invalidKind: Bucket<Int, LoadingKind.Local> = snapshot // reject
    val invalidOp: MutableLocalBucket<Int, Mutation<String, Unit>> = mutable // reject
    val invalidPage: Bucket<Int, LoadingKind.RemotePaginated> = local // reject
    val wrong: Availability<String> = indexed[1] // reject
    val mixed: Update<Int> = text // reject
    val seed = LocalSource.memory(1)
    Bucket(seed) { update<Int> { _, _ -> "wrong" } } // reject
    Bucket(seed) { updateValue<Int> { _, _ -> null } } // reject
    Bucket(seed) { updateValue<Int> { _, _ -> Availability.Unavailable } } // reject
    Bucket(seed) { remote { _: Unit -> 2 } } // reject
    Bucket(query) { remote { _: Unit -> 2 } } // reject
    Bucket(seed) { updateValue({ old, _: Unit -> old }) { MutationConfirmation.Acknowledged } } // reject
    Bucket(query) { update({ _, _: Unit -> Availability.Unavailable }) { MutationConfirmation.Acknowledged } } // reject
    Bucket(LocalSource.memory(IdentifiedList(listOf(1)) { it })) { updateItem({ i: Int -> i }, { i, _ -> i }) { MutationConfirmation.Acknowledged } } // reject
    Bucket(RemoteSource.snapshot { 1 }) { updateValue<Int, Int>({ _, v -> v }) { MutationConfirmation.Acknowledged } } // reject
    Bucket(RemoteSource.snapshot { 1 }) { updateValue<Int, Int>({ _, v -> v }) { MutationConfirmation.updated("wrong", returning = 1) } } // reject
    val wrongResult: Int = mutable.mutate(1) // reject
    mutable.mutate() // reject
    mutable.mutate.mapInput { _: String -> "wrong" } // reject
    mutable.mutate.mapOutput { _: Int -> true } // reject
    RemoteSource.initial<Int, String>(first = { Page(1, 2) }, next = { Page(1, null) }) // reject
    mutable.reset("key") // reject
    local.loadForComposition(CompositionLoadPolicy.Local) // reject
    Composition(Input(snapshot)) { it }.mutate(0) // reject
    Partitioned { _: String -> local }[1] // reject
}
