package sample.app

import com.mtzaquia.continuum.*
import sample.ProfileDTO
import sample.Repository

data class Profile(val name: String)
data class Rename(val name: String)

private fun ProfileDTO.toProfile() = Profile(name)

class ProfileEditor(repository: Repository) {
    private val mapped = Mapped(repository.profile, ProfileDTO::toProfile)
    val profile: Source<Profile> get() = mapped
    val rename: Mutation<Rename, Profile> = mapped.mutations.rename
        .mapInput(Rename::name)
        .mapOutput(ProfileDTO::toProfile)
}
