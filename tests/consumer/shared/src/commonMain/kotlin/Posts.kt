package sample.shared

import com.mtzaquia.continuum.*

data class Post(val id: Int, val title: String)
data class Rename(val id: Int, val title: String)

@MutationSet
class PostEdits(
    scope: RemoteMutationScope<IdentifiedList<Int, Post>>,
    save: suspend (Rename) -> Post,
) {
    val rename by scope.updateItem(
        Rename::id,
        edit = { post, change -> post.copy(title = change.title) },
    ) { change -> MutationConfirmation.updated(save(change)) }
}

fun postsBucket(
    fetch: suspend () -> List<Post>,
    save: suspend (Rename) -> Post,
    local: LocalSource<IdentifiedList<Int, Post>> = LocalSource.memory(),
) = Bucket(
    remote = RemoteSource.snapshot { IdentifiedList(fetch(), Post::id) },
    local = local,
    mutations = { PostEdits(this, save) },
)
