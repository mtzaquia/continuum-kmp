package sample.app

import kotlinx.coroutines.runBlocking
import org.junit.Assert.*
import org.junit.Test
import sample.ProfileDTO
import sample.Repository
import sample.rename

class ProfileEditorTest {
    @Test fun oneEditorFollowsSharedEditsAndKeepsItsBoundOperationAcrossReset() = runBlocking {
        Repository().use { repository ->
            val editor = ProfileEditor(repository)
            val rename = editor.rename
            editor.profile.load()
            assertEquals(Profile("Ada"), editor.profile.value.get())
            val saved = rename(Rename(" Sam "))
            assertEquals(Profile("Sam"), saved)
            assertEquals(saved, editor.profile.value.get())
            assertEquals(ProfileDTO("Sam"), repository.profile.value.get())

            repository.profile.rename("Grace")
            assertEquals(Profile("Grace"), editor.profile.value.get())
            repository.profile.reset()
            assertFalse(editor.profile.isLoaded)
            editor.profile.load()
            assertEquals(Profile("Grace"), editor.profile.value.get())
            assertEquals(Profile("Jo"), rename(Rename("Jo")))
            assertEquals(ProfileDTO("Jo"), repository.profile.value.get())
        }
    }
}
