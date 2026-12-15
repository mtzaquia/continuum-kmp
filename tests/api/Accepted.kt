package consumer

import com.mtzaquia.continuum.*
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.flow.StateFlow

private data class Post(val id: Int, val title: String)
private data class Rename(val key: Int, val title: String)
private data class Screen(val posts: List<Post>, val header: String)

private suspend fun <Feed> editFeed(feed: Feed)
    where Feed : Source<IdentifiedList<Int, Post>>, Feed : Paginating,
          Feed : RemoteLoading, Feed : Mutating<Rename> {
    feed.load(LoadPolicy.Remote)
    val post: Availability<Post> = feed[7]
    if (feed.pagination.hasNextPage) feed.loadNext()
    val result: MutationResult = feed.mutate(Rename(7, "edited"))
}

private suspend fun consumer(scope: CoroutineScope) {
    val counter = Bucket(LocalSource.memory(0)) { delta: Int -> MutationPlan.updateValue { it + delta } }
    counter.mutate(1)
    val count: Int = counter.value.getOrElse { 0 }
    val optionalCount: Int? = counter.value.getOrNull()
    val changed = Bucket(LocalSource.memory("draft")) { title: String ->
        MutationPlan.updateValue({ title }) { RemoteOutcome.Updated(title.trim()) }
    }
    changed.mutate(" edited ")
    val local: Bucket<String?, Nothing, LoadingKind.Local> = Bucket(LocalSource.memory(initialValue = null))
    local.load(LoadPolicy.Local)
    val source: Source<String?> = local
    val value: String? = source.value.get()
    val length: Availability<Int?> = source.value.map { it?.length }
    val failure: Throwable? = source.error
    val snapshot: Update<String?> = source.snapshots.value
    val nullable: Input<String?> = Input(local).optional()
    val single: Bucket<String?, Nothing, LoadingKind.Remote> = Bucket(remote = RemoteSource.snapshot { value })
    single.load(LoadPolicy.Remote)

    val query = Bucket(local = LocalPageSource.initial(
        first = { Page(listOf(1), 2) },
        next = { Page(listOf(it), null) },
    ))
    val localLoader: LocalLoading = query
    localLoader.load(LoadPolicy.Automatic)
    val pager: Paginating = query
    pager.loadNext()
    val owner: PaginatedBucket<List<Int>, Nothing, LoadingKind.LocalPaginated> = query
    val localFeed: PaginatedSource<List<Int>> = owner
    query.load(LoadPolicy.Local)
    localFeed.loadNext()
    val localPosts = Bucket(local = LocalPageSource.identified(
        first = { Page(IdentifiedList(listOf(Post(7, "first")), Post::id), "cursor") },
        next = { Page(IdentifiedList(listOf(Post(8, it)), Post::id), null) },
    )) { op: Rename -> MutationPlan.updateItem(op.key) { it.copy(title = op.title) } }
    val localPost: Availability<Post> = localPosts[7]
    localPosts.mutate(Rename(7, "new"))
    val pages = RemoteSource.initial(
        first = { Page(IdentifiedList(listOf(Post(7, "a")), Post::id), "cursor") },
        next = { Page(IdentifiedList(listOf(Post(7, it)), Post::id), null) },
    )
    val indexed: Bucket<IdentifiedList<Int, Post>, Nothing, LoadingKind.RemotePaginated> = Bucket(pages)
    val stream: StateFlow<Update<IdentifiedList<Int, Post>>> = indexed.snapshots
    val found: Availability<Post> = indexed[7]
    val position: Post = stream.value.value.get()[0]
    val editable = Bucket(pages) { op: Rename -> MutationPlan.updateItem(op.key) { it.copy(title = op.title) } }
    editFeed(editable)
    val feeds = Partitioned { _: String -> Bucket(pages) { op: Rename ->
        MutationPlan.updateItem(op.key) { it.copy(title = op.title) }
    } }
    val loaders: Partitioned<String, RemoteLoading> = feeds
    val editors: Partitioned<String, Mutating<Rename>> = feeds
    val resetters: Partitioned<String, Resetting> = feeds
    val session: List<Resetting> = listOf(local, single, query, resetters["a"])
    for (target in session) target.reset()
    loaders["a"].load(LoadPolicy.Remote)
    editors["a"].mutate(Rename(7, "new"))
    editFeed(feeds["a"])
    val partitions: Partitioned<String, Bucket<IdentifiedList<Int, Post>, Rename, LoadingKind.RemotePaginated>> =
        Partitioned { editable }
    partitions["a"].mutate(Rename(7, "published"))
    editable.loadNext()
    val view: PaginatedSource<IdentifiedList<Int, Post>> = editable
    val readOnly: PaginatedSource<IdentifiedList<Int, Post>> = Bucket(pages)
    val selection: Availability<Post> = view[7]
    view.load()
    if (view.pagination.hasNextPage) view.loadNext()
    Composition(Input(readOnly)) { it.size }.use { composition ->
        val derived: Source<Int> = composition
        derived.load()
        val progress: StateFlow<Boolean> = derived.loading
    }
    val observed = Input(id = view, update = view.snapshots) { policy ->
        if (policy == CompositionLoadPolicy.Automatic) view.load()
    }
    val relation = Input(indexed).resolving(scope, Post::id) { it.toString() }
    Composition(relation, nullable) { pair, title -> pair.root.filter { it.title == title } }.close()
    val joined = view.resolving(scope, Post::id) { it.toString() }
    Composition(view, source.optional(), joined) { posts, title, pair ->
        posts.filter { it.title == title && it.id in pair.related }
    }.close()
    Composition(view.combine(source)) { (posts, title) -> posts.count { it.title == title } }.close()
    Composition(view, counter) { posts, limit -> posts.take(limit) }.close()

    val nested = RemoteSource.initial(
        first = { Page(Screen(listOf(position), "first"), 2) },
        next = { Page(Screen(listOf(found.get()), "next"), null) },
    )
    Bucket(nested, PaginatedLocalSource.memory { previous, page ->
        previous.copy(posts = previous.posts + page.posts)
    }).loadNext()
    val list = Bucket(remote = RemoteSource.initial(
        first = { Page(listOf(1), 2) }, next = { Page(listOf(it), null) },
    ))
    val pagination: PaginationState = list.pagination
    val items: List<Int> = list.value.get()
    val inlineIndexed = Bucket(remote = RemoteSource.initial(
        first = { Page(IdentifiedList(listOf(Post(7, "a")), Post::id), "cursor") },
        next = { Page(IdentifiedList(listOf(Post(7, it)), Post::id), null) },
    ))
    val inlinePost: Availability<Post> = inlineIndexed[7]
    val inlineEditable = Bucket(remote = RemoteSource.initial(
        first = { Page(IdentifiedList(listOf(Post(7, "a")), Post::id), "cursor") },
        next = { Page(IdentifiedList(listOf(Post(7, it)), Post::id), null) },
    )) { op: Rename -> MutationPlan.updateItem(op.key) { it.copy(title = op.title) } }
    editFeed(inlineEditable)
    val inlineList = Bucket(remote = RemoteSource.initial(
        first = { Page(listOf(1), 2) }, next = { Page(listOf(it), null) },
    )) { n: Int -> MutationPlan.update { Availability.Available(it + n) } }
    val editableList: RemotePaginatedBucket<List<Int>, Int> = inlineList
    val last = Page(listOf(Post(7, "last")))
    val feed = Bucket(remote = RemoteSource.identified(
        id = Post::id, first = { Page(listOf(Post(7, "a")), "next") }, next = { last },
    )) { op: Rename -> MutationPlan.updateItem(op.key) { it.copy(title = op.title) } }
    editFeed(feed)
    val offline = Bucket(local = LocalPageSource.identified(
        Post::id, first = { Page(listOf(Post(7, "a")), 2) }, next = { last },
    ))
    val item: Availability<Post> = offline[7]
}
