plugins {
    kotlin("multiplatform")
    id("com.android.kotlin.multiplatform.library")
    id("io.github.mtzaquia.continuum")
}

kotlin {
    jvm()
    android {
        namespace = "sample.shared"
        compileSdk = 37
        minSdk = 23
    }
    iosArm64()
    iosSimulatorArm64()
    sourceSets.jvmTest.dependencies { implementation(kotlin("test")) }
}
