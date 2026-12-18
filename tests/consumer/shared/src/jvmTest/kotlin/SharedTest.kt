package sample.shared

import kotlin.test.Test
import kotlinx.coroutines.runBlocking

class SharedTest {
    @Test fun generatedCalls() = runBlocking { exerciseGeneratedCalls() }
}
