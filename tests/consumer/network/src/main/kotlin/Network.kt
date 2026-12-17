package sample

import com.mtzaquia.continuum.*
import kotlinx.coroutines.runBlocking

class ProfileEdits(scope: RemoteMutationScope<String>) {
    val rename = scope.updateValue({ _, name: String -> name }) {
        MutationConfirmation.updated(it.trim())
    }
}

fun profile() = Bucket(RemoteSource.snapshot { "Ada" }, mutations = ::ProfileEdits)

fun main() = runBlocking {
    profile().use { source ->
        source.load()
        check(source.snapshots.value.value.getOrElse { error("Missing name") } == "Ada")
        val (name, failure) = source.mutations.rename(" Grace ")
        check(name == "Grace" && failure == null)
        check(source.value.get() == name)
        source.markStale()
        check(source.value.get() == name)
        source.load()
        check(source.value.get() == "Ada")
    }
}
