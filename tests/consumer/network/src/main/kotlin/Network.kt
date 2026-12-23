package sample

import com.mtzaquia.continuum.*
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.runBlocking

data class ProfileDTO(val name: String)

@MutationSet
class ProfileEdits internal constructor(
    scope: RemoteMutationScope<ProfileDTO>,
    save: suspend (String) -> ProfileDTO,
) {
    val rename by scope.updateValue({ _, name: String -> ProfileDTO(name) }) {
        MutationConfirmation.updated(save(it))
    }
}

class Repository : AutoCloseable {
    // Stand in for a server that normalizes names on write.
    private val server = MutableStateFlow(ProfileDTO("Ada"))
    val profile = Bucket(RemoteSource.snapshot { server.value }) {
        ProfileEdits(this) { name -> ProfileDTO(name.trim()).also { server.value = it } }
    }

    override fun close() = profile.close()
}

fun main() = runBlocking {
    for (mapped in listOf(false, true)) Repository().use { repository ->
        val owner = repository.profile
        val source = if (mapped) Mapped(owner) { it } else owner
        source.load()
        check(source.snapshots.value.value.getOrElse { error("Missing profile") }.name == "Ada")
        val name = Mapped(owner, ProfileDTO::name)
        val rename = source.rename.mapInput(ProfileDTO::name).mapOutput(ProfileDTO::name)
        val saved = rename(ProfileDTO(" Grace "))
        check(saved == "Grace")
        check(source.value.get().name == saved)
        source.markStale()
        check(name.value.get() == saved)
        val currentName = Input(name, loadForwarding = LoadForwarding.IfUnavailable)
        Composition(source, currentName) { dto, current -> dto.name == current }.use { consistent ->
            consistent.load()
            check(consistent.value.get())
            check(name.value.get() == saved)
        }
        source.reset()
        check(!name.isLoaded)
    }
}
