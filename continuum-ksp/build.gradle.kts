plugins {
    kotlin("jvm")
    `maven-publish`
}

java.targetCompatibility = JavaVersion.VERSION_17
kotlin.compilerOptions.jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17)

val kspVersion = providers.gradleProperty("kspVersion").get()
dependencies {
    implementation("com.google.devtools.ksp:symbol-processing-api:$kspVersion")
    implementation("com.squareup:kotlinpoet-ksp:2.5.0")
}

publishing {
    publications.create<MavenPublication>("processor") { from(components["java"]) }
    repositories.maven { url = uri(rootProject.layout.buildDirectory.dir("repo")) }
}
