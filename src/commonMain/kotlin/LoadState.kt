package com.mtzaquia.continuum

/** A refresh can be in progress while a previously loaded snapshot is available. */
class LoadState(val isLoading: Boolean, val isLoaded: Boolean)
