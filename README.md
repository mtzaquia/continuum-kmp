# Continuum KMP

One Kotlin library for Android and iOS. Start with [LoadState](src/commonMain/kotlin/LoadState.kt). Its two flags can both be true when a snapshot is available and a refresh is running. This is the first shared type. Loading, storage and observation are outside this scaffold.

## How the code travels

Edit Kotlin in `src/commonMain/kotlin`. The [build script](build.gradle.kts) compiles that source for Android, ARM64 iOS devices and Apple Silicon iOS simulators. Android gets JVM bytecode in an Android library archive (AAR). On iOS, Kotlin/Native compiles the implementation and Swift export generates the Swift declarations and a local Swift package. The package is generated output. Make changes in Kotlin and regenerate it.

## Try it on iOS

From this directory on a Mac with Xcode and JDK 21, run the export command.

```sh
./gradlew exportDebugSwiftPackage
```

In Xcode, choose **File → Add Package Dependencies → Add Local**, select `SwiftPackage/Debug`, and add the **ContinuumLibrary** product to an iOS 18+ target. The module you import is **Continuum**.

```swift
import Continuum

let state = LoadState(isLoading: true, isLoaded: true)
```

Kotlin exports this class as a Swift reference type with read-only properties. Rerun the same Gradle command after editing Kotlin. For release builds, run `./gradlew exportReleaseSwiftPackage` and select `SwiftPackage/Release` in Xcode. The selected package directory determines which Kotlin binary Xcode uses.

## Try it on Android

Use JDK 21 and point `ANDROID_HOME` at an Android SDK containing platform 37.0 and Build Tools 36.0.0. The library supports API 23 and newer.

```sh
./gradlew assembleAndroidMain
```

For a quick local check, copy `build/outputs/aar/continuum.aar` into an Android app module’s `libs/` directory and add `implementation(files("libs/continuum.aar"))` to its dependencies. A Kotlin app can then use the shared type directly.

```kotlin
import com.mtzaquia.continuum.LoadState

val state = LoadState(isLoading = true, isLoaded = true)
```

## Run the shared test

```sh
./gradlew testAndroidHostTest     # JVM on the development machine
./gradlew iosSimulatorArm64Test   # iOS simulator on an Apple Silicon Mac
```

Both commands compile [the same test](src/commonTest/kotlin/LoadStateTest.kt) for their respective platforms. The Gradle wrapper pins the build tool, so a separate Gradle installation is unnecessary.

## Why these versions?

Kotlin 2.5.0 ships [Swift export in Beta](https://kotlinlang.org/docs/native-swift-export.html). Gradle 9.8.1 and Android Gradle Plugin 9.4.1 are within [Kotlin's fully supported range](https://kotlinlang.org/docs/gradle-configure-project.html#apply-the-plugin). The project uses Google's [Android KMP library plugin](https://developer.android.com/kotlin/multiplatform/plugin) and JetBrains' [Swift package integration](https://kotlinlang.org/docs/native-swift-export-setup.html#swift-package-generation). Swift export requires iOS 18, one version above the existing Swift Continuum package's iOS 17 minimum.
