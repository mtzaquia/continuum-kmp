plugins {
    kotlin("multiplatform") version "2.5.0"
    //noinspection AndroidGradlePluginVersion
    id("com.android.kotlin.multiplatform.library") version "9.4.1"
}

kotlin {
    android {
        namespace = "com.mtzaquia.continuum"
        compileSdk = 37
        minSdk = 23
        withHostTest {}
    }

    iosArm64()
    iosSimulatorArm64()

    sourceSets.commonMain.dependencies {
        api("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")
        implementation("org.jetbrains.kotlinx:atomicfu:0.33.0")
    }

    sourceSets.commonTest.dependencies {
        implementation(kotlin("test"))
    }
}
