package com.mtzaquia.continuum

import kotlin.test.Test
import kotlin.test.assertTrue

class LoadStateTest {
    @Test
    fun aRefreshCanKeepTheLoadedSnapshot() {
        val state = LoadState(isLoading = true, isLoaded = true)
        assertTrue(state.isLoading)
        assertTrue(state.isLoaded)
    }
}
