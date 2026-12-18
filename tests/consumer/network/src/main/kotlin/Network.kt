package sample

import com.mtzaquia.continuum.*
import kotlinx.coroutines.runBlocking

data class Profile(val name: String)

class ProfileEdits(scope: RemoteMutationScope<String>) {
    val rename by scope.updateValue({ _, name: String -> name }) {
        MutationConfirmation.updated(it.trim())
    }
}

fun profile() = Bucket(RemoteSource.snapshot { "Ada" }, mutations = ::ProfileEdits)

fun main() = runBlocking {
    for (mapped in listOf(false, true)) profile().use { owner ->
        val source = if (mapped) Mapped(owner) { it } else owner
        source.load()
        check(source.snapshots.value.value.getOrElse { error("Missing name") } == "Ada")
        val profile = Mapped(owner, ::Profile)
        val rename = source.mutations.rename.mapInput(Profile::name).mapOutput(::Profile)
        val saved = rename(Profile(" Grace "))
        check(saved == Profile("Grace"))
        check(source.value.get() == saved.name)
        source.markStale()
        check(profile.value.get() == saved)
        Composition(source, profile) { name, current -> name == current.name }.use { consistent ->
            consistent.load()
            check(consistent.value.get())
            check(profile.value.get() == Profile("Ada"))
        }
        source.reset()
        check(!profile.isLoaded)
    }
}
