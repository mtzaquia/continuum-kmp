# Continuum KMP

One Kotlin library for Android and iOS. [BucketSnapshot](src/commonMain/kotlin/BucketSnapshot.kt) pairs a value with the latest load error. A new or reset bucket has an `Unavailable` value and a null error. A successful read publishes `Available(value)` and clears the error, even when the value itself is null. A failed read updates the error and preserves the value.

[LoadState](src/commonMain/kotlin/LoadState.kt) tracks loading progress separately. The current snapshot can remain available while a refresh runs. [Bucket](src/commonMain/kotlin/Bucket.kt) exposes a read-only `snapshots` StateFlow. Read `snapshots.value` for the latest snapshot or collect the flow to observe updates.

## How the code travels

Edit Kotlin in `src/commonMain/kotlin`. The [build script](build.gradle.kts) compiles that source for Android, ARM64 iOS devices and Apple Silicon iOS simulators. Android gets JVM bytecode in an Android library archive (AAR). On iOS, Kotlin/Native compiles the implementation and Swift export generates the Swift declarations and a local Swift package. The export also copies hand-written Swift from `src/iosMain/swift` into the package’s `Continuum` target. Edit those sources and rerun the export to update the package.

## Try it on iOS

From this directory on a Mac with Xcode and JDK 21, run the export command.

```sh
./gradlew exportDebugSwiftPackage
```

In Xcode, choose **File → Add Package Dependencies → Add Local**, select `SwiftPackage/Debug`, and add the **ContinuumLibrary** product to an iOS 18+ target. The module you import is **Continuum**.

```swift
import Continuum

func observe<Value>(_ bucket: Bucket<Value>) async throws {
    for try await snapshot in bucket.snapshots.values() {
        print(snapshot.value)
    }
}
```

Cancelling the observing task can throw `CancellationError` from the loop. A failed load arrives in `snapshot.error` and observation continues. Rerun the same Gradle command after editing Kotlin or Swift. For release builds, run `./gradlew exportReleaseSwiftPackage` and select `SwiftPackage/Release` in Xcode. The selected package directory determines which Kotlin binary Xcode uses.

Use an indexed bucket when each item has a stable ID. A snapshot keeps its own ordered collection even after the bucket receives another value. Repeated IDs keep their first position and take their last value.

```swift
struct Message {
    let id: String
    let isRead: Bool
}

let inbox = IndexedBucket(id: \Message.id)
for try await snapshot in inbox.snapshots.values() {
    guard case let .available(messages) = snapshot.value else { continue }
    let unread = messages.filter { !$0.isRead }  // [Message]
    let selected = messages[id: "a"]             // Message?
}
```

## Try it on Android

Use JDK 21 and point `ANDROID_HOME` at an Android SDK containing platform 37.0 and Build Tools 36.0.0. The library supports API 23 and newer.

```sh
./gradlew assembleAndroidMain
```

For a quick local check, copy `build/outputs/aar/continuum.aar` into an Android app module’s `libs/` directory and add `implementation(files("libs/continuum.aar"))` and `implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.11.0")` to its dependencies. A local AAR needs its dependencies declared separately. A Kotlin app can then use the shared type directly.

```kotlin
import com.mtzaquia.continuum.LoadState

val state = LoadState(isLoading = true, isLoaded = true)
```

## Run the shared tests

```sh
./gradlew testAndroidHostTest     # JVM on the development machine
./gradlew iosSimulatorArm64Test   # iOS simulator on an Apple Silicon Mac
```

Both commands compile [the same tests](src/commonTest/kotlin) for their respective platforms. The Gradle wrapper pins the build tool, so a separate Gradle installation is unnecessary. To run the Swift cancellation test, export the Debug package, open [the Swift interop test package](tests/SwiftInterop/Package.swift) in Xcode and run its tests on an iOS simulator.

## Why these versions?

Kotlin 2.5.0 ships [Swift export in Beta](https://kotlinlang.org/docs/native-swift-export.html). Gradle 9.8.1 and Android Gradle Plugin 9.4.1 are within [Kotlin's fully supported range](https://kotlinlang.org/docs/gradle-configure-project.html#apply-the-plugin). The project uses Google's [Android KMP library plugin](https://developer.android.com/kotlin/multiplatform/plugin) and JetBrains' [Swift package integration](https://kotlinlang.org/docs/native-swift-export-setup.html#swift-package-generation). Swift export requires iOS 18, one version above the existing Swift Continuum package's iOS 17 minimum.
