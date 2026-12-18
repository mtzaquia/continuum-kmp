package sample.app

import com.mtzaquia.continuum.*
import sample.Profile
import sample.profile

suspend fun displayName(): String = profile().use { name ->
    name.load()
    name.value.getOrElse { "Guest" }
}

suspend fun renameProfile(input: String): Profile = profile().use { source ->
    val mapped = Mapped(source, ::Profile)
    mapped.load()
    val rename = mapped.mutations.rename.mapOutput(::Profile)
    rename(input)
}
