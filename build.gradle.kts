import org.jetbrains.kotlin.gradle.dsl.JvmTarget

plugins {
    `maven-publish`
    kotlin("multiplatform") version "2.5.0"
    //noinspection AndroidGradlePluginVersion
    id("com.android.kotlin.multiplatform.library") version "9.4.1"
}

group = "io.github.mtzaquia"
version = "0.0.3-SNAPSHOT"

publishing {
    repositories {
        maven { url = uri(layout.buildDirectory.dir("repo")) }
    }
}

kotlin {
    android {
        namespace = "com.mtzaquia.continuum"
        compileSdk = 37
        minSdk = 23
        // Inline library calls must compile in apps targeting JVM 17.
        compilerOptions { jvmTarget.set(JvmTarget.JVM_17) }
        withHostTest {}
    }

    jvm {
        compilerOptions { jvmTarget.set(JvmTarget.JVM_17) }
    }

    // Keep the publishing machine's checkout path out of the native libraries.
    listOf(iosArm64(), iosSimulatorArm64()).forEach { target ->
        target.compilerOptions {
            freeCompilerArgs.add("-Xklib-relative-path-base=${projectDir.absolutePath}")
        }
    }

    // The Android KMP plugin produces a single variant. Opt in only for development artifacts.
    val diagnostics = providers.gradleProperty("continuumDiagnostics").orNull.toBoolean()
    sourceSets.commonMain {
        kotlin.srcDir(if (diagnostics) "src/diagnostics/enabled" else "src/diagnostics/disabled")
    }

    sourceSets.commonMain.dependencies {
        api("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
        implementation("org.jetbrains.kotlinx:atomicfu:0.33.0")
    }

    sourceSets.commonTest.dependencies {
        implementation(kotlin("test"))
    }
}
