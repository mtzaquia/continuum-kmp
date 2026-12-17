pluginManagement {
    repositories {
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
include(":app", ":network")
