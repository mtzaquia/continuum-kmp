plugins {
    kotlin("jvm")
    `java-gradle-plugin`
    `maven-publish`
}

java.targetCompatibility = JavaVersion.VERSION_17
kotlin.compilerOptions.jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17)

val kspVersion = providers.gradleProperty("kspVersion").get()
dependencies {
    // AGP alone can supply an older Kotlin compiler than the library metadata requires.
    implementation(kotlin("gradle-plugin"))
    implementation("com.google.devtools.ksp:symbol-processing-gradle-plugin:$kspVersion")
}

gradlePlugin {
    plugins.create("continuum") {
        id = "io.github.mtzaquia.continuum"
        implementationClass = "com.mtzaquia.continuum.gradle.ContinuumPlugin"
    }
}

tasks.processResources {
    val libraryVersion = project.version.toString()
    inputs.property("libraryVersion", libraryVersion)
    filesMatching("continuum-version.txt") { expand("version" to libraryVersion) }
}

publishing.repositories.maven { url = uri(rootProject.layout.buildDirectory.dir("repo")) }
