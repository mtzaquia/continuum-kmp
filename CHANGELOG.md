# Continuum for Kotlin

## 0.0.11

Continuum for Kotlin `0.0.11` pairs with [Continuum for Swift `3.0.0-beta.11`](https://github.com/mtzaquia/continuum/tree/v3.0.0-beta.11).

### Added

- [Optional inputs](README.md#choose-which-errors-to-report) can omit their errors with `.optional(ignoringErrors = true)`. The composition keeps any retained value and continues observing recovery. Other inputs and the transform still report failures. Plain `.optional()` keeps forwarding errors. Rebuild callers of `.optional()` when upgrading.

### Changed

- [Composition inputs](README.md#choose-when-to-forward-loads) now take `loadForwarding` in place of `loads`. Replace `loads = false` with `loadForwarding = LoadForwarding.Skip`. Omit `loads = true` to keep the default `LoadForwarding.Always`. Rebuild modules that call `Input(source)`.
- Use `LoadForwarding.IfUnavailable` to load only missing snapshots, even during a forced refresh. All rules keep observing values and errors. For relationships the rule affects only the root load.

### Migration notes

Use `0.0.11` for `io.github.mtzaquia:continuum`, `io.github.mtzaquia:continuum-jvm` and the optional `io.github.mtzaquia.continuum` Gradle plugin. [Update composition inputs](docs/migrating-from-0.0.2.md#update-composition-inputs) and rebuild dependent modules.

[Full changelog](https://github.com/mtzaquia/continuum-kmp/compare/v0.0.10...v0.0.11)

## Previous releases

See the [Kotlin release history through 0.0.10](docs/migrating-from-0.0.2.md#kotlin-release-history).
