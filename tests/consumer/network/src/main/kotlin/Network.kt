package sample

import com.mtzaquia.continuum.*
import kotlinx.coroutines.runBlocking

fun profile() = Bucket(RemoteSource.snapshot { "Ada" })

fun main() = runBlocking {
    profile().use { source ->
        source.load()
        check(source.snapshots.value.value.getOrElse { error("Missing name") } == "Ada")
    }
}
