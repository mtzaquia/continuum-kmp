pluginManagement {
    plugins {
        id("io.github.mtzaquia.continuum") version providers.gradleProperty("continuumVersion").get()
    }
    repositories {
        maven(providers.gradleProperty("continuumRepo").getOrElse("../../build/repo")) {
            content {
                includeGroup("io.github.mtzaquia.continuum")
                includeGroup("io.github.mtzaquia")
            }
        }
        google()
        mavenCentral()
        gradlePluginPortal()
    }
}

dependencyResolutionManagement {
    repositories {
        maven(providers.gradleProperty("continuumRepo").getOrElse("../../build/repo")) {
            content { includeGroup("io.github.mtzaquia") }
        }
        google()
        mavenCentral()
    }
}

rootProject.name = "consumer"
include(":app", ":network", ":shared")
