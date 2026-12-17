plugins {
    kotlin("jvm")
    application
}

kotlin.compilerOptions.jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17)
java.targetCompatibility = JavaVersion.VERSION_17
application.mainClass.set("sample.NetworkKt")

dependencies {
    implementation("io.github.mtzaquia:continuum:${property("continuumVersion")}")
}
