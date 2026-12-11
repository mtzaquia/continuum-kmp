import org.jetbrains.kotlin.gradle.swiftexport.ExperimentalSwiftExportDsl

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

    export {
        @OptIn(ExperimentalSwiftExportDsl::class)
        swift {
            moduleName = "Continuum"
            rootPackage = "com.mtzaquia.continuum"
            swiftPackageIntegration {}
        }
    }

    sourceSets.commonTest.dependencies {
        implementation(kotlin("test"))
    }
}
