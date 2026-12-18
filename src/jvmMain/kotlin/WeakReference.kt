package com.mtzaquia.continuum

import java.lang.ref.WeakReference

internal actual fun <T : Any> weakReference(value: T): () -> T? = WeakReference(value)::get
