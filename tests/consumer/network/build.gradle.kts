plugins {
    kotlin("jvm")
    `java-library`
    application
    id("io.github.mtzaquia.continuum")
}

kotlin.compilerOptions.jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_17)
java.targetCompatibility = JavaVersion.VERSION_17
application.mainClass.set("sample.NetworkKt")
