// swift-tools-version: 5.9
import PackageDescription

let package = Package(
    name: "SwiftInterop",
    platforms: [.iOS("18.0")],
    dependencies: [.package(path: "../../SwiftPackage/Debug")],
    targets: [
        .testTarget(
            name: "SwiftInteropTests",
            dependencies: [.product(name: "ContinuumLibrary", package: "Debug")],
            path: "Tests"
        )
    ]
)
