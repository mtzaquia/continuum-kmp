package sample.app

import com.mtzaquia.continuum.*
import sample.profile

suspend fun displayName(): String = profile().use { name ->
    name.load()
    name.value.getOrElse { "Guest" }
}

suspend fun renameProfile(input: String): String = profile().use { source ->
    source.load()
    source.mutations.rename(input).output
}
