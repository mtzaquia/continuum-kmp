package consumer

import com.mtzaquia.continuum.*
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.flow.StateFlow

private data class Post(val id: Int, val title: String)
private data class Rename(val key: Int, val title: String)
private data class Screen(val posts: List<Post>, val header: String)

private class PostEdits(scope: RemoteMutationScope<IdentifiedList<Int, Post>>) {
    val create by scope.remote { title: String -> Post(8, title) }
    val rename by scope.updateItem(Rename::key, { post, change -> post.copy(title = change.title) }) {
        MutationConfirmation.updated(Post(it.key, it.title.trim()), returning = it.key)
    }
    val clear by scope.update<Unit> { _, _ -> Availability.Unavailable }
}

private val Mutating<PostEdits>.create get() = mutation(PostEdits::create)
private val Mutating<PostEdits>.rename get() = mutation(PostEdits::rename)
private val Mutating<PostEdits>.clear get() = mutation(PostEdits::clear)

private class Editor(bucket: Mutating<PostEdits>) : Mutating<PostEdits> by bucket

private suspend fun <Feed> editFeed(feed: Feed)
    where Feed : Source<IdentifiedList<Int, Post>>, Feed : Paginating,
          Feed : RemoteLoading, Feed : Mutating<PostEdits> {
    feed.load(LoadPolicy.Remote)
    val post: Availability<Post> = feed[7]
    if (feed.pagination.hasNextPage) feed.loadNext()
    val create: Mutation<String, Post> = feed.create
    val created: Post = create("hello")
    val submit: Mutation<Rename, Int> = create.mapInput(Rename::title).mapOutput(Post::id)
    val id: Int = submit(Rename(7, "hello"))
    val result: Int = feed.rename(Rename(7, "edited"))
    feed.clear()
}

private fun customStores(
    session: StateFlow<Int?>,
    read: suspend () -> Availability<List<Post>>,
    write: suspend (LocalWrite<List<Post>>) -> Availability<List<Post>>,
    writePage: suspend (PaginatedLocalWrite<List<Post>>) -> Availability<List<Post>>,
) {
    LocalSource.read(read, write)
    Bucket(LocalSource.read(read, write), invalidationKey = session)
    PaginatedLocalSource.read(read, writePage)
    val pages = RemoteSource.initial({ Page(emptyList<Post>(), 1) }) { Page(emptyList<Post>()) }
    Bucket(pages, PaginatedLocalSource.read(read, writePage), invalidationKey = session)
    Bucket(pages, invalidationKey = session.invalidationKey { it != null }) { noChange<Int>() }
    Bucket<Int>(invalidationKey = session)
    Bucket(LocalPageSource.initial({ Page(emptyList<Post>(), 1) }) { Page(emptyList<Post>()) },
        invalidationKey = session)
}

private suspend fun mappedFeeds() {
    val feeds = Partitioned { key: Int ->
        val pages = RemoteSource.initial(
            first = { Page(listOf(Post(key, "a")), key + 1) },
            next = { Page(listOf(Post(it, "b"))) },
        )
        Bucket(pages) { updateValue { _, posts: List<Post> -> posts } }
    }
    val mapped = Mapped(feeds) { IdentifiedList(it, Post::id) }
    val first: PaginatedSource<IdentifiedList<Int, Post>> = mapped[1]
    val post: Availability<Post> = first[1]
    mapped[1].mutate(listOf(Post(3, "edited")))
    mapped[1].markStale()
}

private suspend fun consumer(scope: CoroutineScope) {
    val counter = Bucket(LocalSource.memory(0)) { updateValue { old, delta: Int -> old + delta } }
    counter.mutate(1)
    val count: Int = counter.value.getOrElse { 0 }
    val optionalCount: Int? = counter.value.getOrNull()
    val changed = Bucket(RemoteSource.snapshot { "draft" }) {
        updateValue({ _, title: String -> title }) { MutationConfirmation.updated(it.trim()) }
    }
    val title: String = changed.mutate(" edited ")
    val local: Bucket<String?, LoadingKind.Local> = Bucket(LocalSource.memory(initialValue = null))
    local.load(LoadPolicy.Local)
    val source: Source<String?> = local
    val value: String? = source.value.get()
    val length: Availability<Int?> = source.value.map { it?.length }
    val failure: Throwable? = source.error
    val snapshot: Update<String?> = source.snapshots.value
    val nullable: Input<String?> = Input(local).optional()
    val quiet: Input<String?> = source.optional(ignoringErrors = true)
    val single: Bucket<String?, LoadingKind.Remote> = Bucket(remote = RemoteSource.snapshot { value })
    single.load(LoadPolicy.Remote)

    val query = Bucket(LocalPageSource.initial(
        { Page(listOf(1), 2) },
        next = { Page(listOf(it)) },
    ))
    val localLoader: LocalLoading = query
    localLoader.load(LoadPolicy.Automatic)
    val pager: Paginating = query
    pager.loadNext()
    val owner: PaginatedBucket<List<Int>, LoadingKind.LocalPaginated> = query
    val localFeed: PaginatedSource<List<Int>> = owner
    query.load(LoadPolicy.Local)
    localFeed.loadNext()
    val localPosts = Bucket(local = LocalPageSource.identified(
        first = { Page(IdentifiedList(listOf(Post(7, "first")), Post::id), "cursor") },
        next = { Page(IdentifiedList(listOf(Post(8, it)), Post::id), null) },
    )) { updateItem(Rename::key) { post, change -> post.copy(title = change.title) } }
    val localPost: Availability<Post> = localPosts[7]
    localPosts.mutate(Rename(7, "new"))
    val pages = RemoteSource.initial(
        first = { Page(IdentifiedList(listOf(Post(7, "a")), Post::id), "cursor") },
        next = { Page(IdentifiedList(listOf(Post(7, it)), Post::id), null) },
    )
    val indexed: Bucket<IdentifiedList<Int, Post>, LoadingKind.RemotePaginated> = Bucket(pages)
    val stream: StateFlow<Update<IdentifiedList<Int, Post>>> = indexed.snapshots
    val found: Availability<Post> = indexed[7]
    val position: Post = stream.value.value.get()[0]
    val editable = Bucket(pages, mutations = ::PostEdits)
    editFeed(editable)
    val feeds = Partitioned { _: String -> Bucket(pages, mutations = ::PostEdits) }
    val loaders: Partitioned<String, RemoteLoading> = feeds
    val editors: Partitioned<String, Mutating<PostEdits>> = feeds
    val resetters: Partitioned<String, Resetting> = feeds
    val session: List<Resetting> = listOf(local, single, query, resetters["a"])
    for (target in session) target.reset()
    loaders["a"].markStale()
    loaders["a"].load(LoadPolicy.Remote)
    editors["a"].rename(Rename(7, "new"))
    editFeed(feeds["a"])
    val titles = Mapped(feeds) { posts -> posts.map(Post::title) }
    val create: Mutation<String, Post> = titles["a"].create
    val createId: Mutation<Rename, Int> = create.mapInput(Rename::title).mapOutput(Post::id)
    val forwarded: Mutation<String, Post> = Editor(titles["a"]).create
    val explicit: Mutation<Rename, Int> = editable.mutation(PostEdits::rename)
    titles["a"].clear()
    val partitions: Partitioned<String, MutableRemotePaginatedBucket<IdentifiedList<Int, Post>, PostEdits>> =
        Partitioned { editable }
    partitions["a"].rename(Rename(7, "published"))
    editable.loadNext()
    val view: PaginatedSource<IdentifiedList<Int, Post>> = editable
    val readOnly: PaginatedSource<IdentifiedList<Int, Post>> = Bucket(pages)
    val selection: Availability<Post> = view[7]
    view.load()
    if (view.pagination.hasNextPage) view.loadNext()
    Composition(Input(readOnly, loadForwarding = LoadForwarding.Always)) { it.size }.use { composition ->
        val derived: Source<Int> = composition
        derived.load()
        val progress: StateFlow<Boolean> = derived.loading
        val count: Input<Int?> = Input(derived, loadForwarding = LoadForwarding.IfUnavailable)
            .optional(ignoringErrors = true)
    }
    val observed = Input(id = view, update = view.snapshots) { policy ->
        if (policy == CompositionLoadPolicy.Automatic) view.load()
    }
    val relation = Input(indexed, loadForwarding = LoadForwarding.Skip).resolving(scope, Post::id) { it.toString() }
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
    val list = Bucket(RemoteSource.initial({ Page(listOf(1), 2) }) { Page(listOf(it)) })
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
    ), mutations = ::PostEdits)
    editFeed(inlineEditable)
    val inlineList = Bucket(remote = RemoteSource.initial(
        first = { Page(listOf(1), 2) }, next = { Page(listOf(it), null) },
    )) { updateValue { items, n: Int -> items + n } }
    val editableList: MutableRemotePaginatedBucket<List<Int>, Mutation<Int, Unit>> = inlineList
    val last = Page(listOf(Post(7, "last")))
    val feed = Bucket(remote = RemoteSource.identified(
        Post::id, { Page(listOf(Post(7, "a")), "next") }, next = { last },
    ), mutations = ::PostEdits)
    editFeed(feed)
    val offline = Bucket(local = LocalPageSource.identified(
        Post::id, { Page(listOf(Post(7, "a")), 2) }, next = { last },
    ))
    val item: Availability<Post> = offline[7]
}
