package com.mtzaquia.continuum

import kotlin.native.ref.WeakReference

@OptIn(kotlin.experimental.ExperimentalNativeApi::class)
internal actual fun <T : Any> weakReference(value: T): () -> T? = WeakReference(value)::get
