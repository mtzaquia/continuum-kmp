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
    profile().use { source ->
        source.load()
        check(source.snapshots.value.value.getOrElse { error("Missing name") } == "Ada")
        val profile = Mapped(source, ::Profile)
        val rename = profile.mutations.rename.mapInput(Profile::name).mapOutput(::Profile)
        val saved = rename(Profile(" Grace "))
        check(saved == Profile("Grace"))
        check(source.value.get() == saved.name)
        profile.markStale()
        check(profile.value.get() == saved)
        profile.load()
        check(profile.value.get() == Profile("Ada"))
    }
}
