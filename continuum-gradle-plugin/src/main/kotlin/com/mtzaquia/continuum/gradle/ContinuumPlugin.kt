package com.mtzaquia.continuum.gradle

import com.google.devtools.ksp.gradle.KspGradleSubplugin
import org.gradle.api.Plugin
import org.gradle.api.Project
import org.jetbrains.kotlin.gradle.ExperimentalKotlinGradlePluginApi
import org.jetbrains.kotlin.gradle.dsl.KotlinMultiplatformExtension
import org.jetbrains.kotlin.gradle.plugin.KotlinPlatformType

class ContinuumPlugin : Plugin<Project> {
    override fun apply(project: Project) {
        val version = checkNotNull(javaClass.getResource("/continuum-version.txt")).readText().trim()
        val runtime = "io.github.mtzaquia:continuum:$version"
        val processor = "io.github.mtzaquia:continuum-ksp:$version"
        project.pluginManager.apply("com.google.devtools.ksp")
        project.pluginManager.withPlugin("org.jetbrains.kotlin.multiplatform") {
            project.dependencies.add("commonMainApi", runtime)
            configureMultiplatform(project, processor)
        }
        for (id in listOf("org.jetbrains.kotlin.jvm", "com.android.application", "com.android.library")) {
            project.pluginManager.withPlugin(id) {
                val library = id == "com.android.library" || project.pluginManager.hasPlugin("java-library")
                project.dependencies.add(if (library) "api" else "implementation", runtime)
                project.dependencies.add("ksp", processor)
            }
        }
    }

    @OptIn(ExperimentalKotlinGradlePluginApi::class)
    private fun configureMultiplatform(project: Project, processor: String) {
        val kotlin = project.extensions.getByType(KotlinMultiplatformExtension::class.java)
        val common = kotlin.sourceSets.getByName("commonMain")
        val targets = kotlin.targets.matching { it.platformType != KotlinPlatformType.common }
        project.dependencies.add("kspCommonMainMetadata", processor)

        // KSP has no common metadata task in single-target and native-only builds.
        fun fallback() = targets.singleOrNull()
            ?: targets.firstOrNull()?.takeIf { targets.asSequence().all { it.platformType == KotlinPlatformType.native } }

        // KSP reads its dependencies before afterEvaluate. Defer the decision until targets are known.
        targets.all { target ->
            val name = "ksp" + target.name.replaceFirstChar(Char::uppercaseChar)
            project.configurations.named { it == name }.configureEach { configuration ->
                configuration.dependencies.addAllLater(project.provider {
                    if (target == fallback()) listOf(project.dependencies.create(processor)) else emptyList()
                })
            }
        }

        project.afterEvaluate {
            val platform = fallback()
            if (platform == null) {
                val output = KspGradleSubplugin.getKspKotlinOutputDir(project, "commonMain", "metadata")
                val generated = output.map { it.dir("continuumGenerated") }
                common.generatedKotlin.srcDir(project.files(generated).builtBy("kspCommonMainKotlinMetadata"))
            } else {
                // Make just our files visible to commonMain and avoid compiling them twice.
                val main = platform.compilations.getByName("main")
                val set = main.defaultSourceSet
                val output = KspGradleSubplugin.getKspKotlinOutputDir(project, set.name, platform.name)
                val task = main.compileKotlinTaskName.replaceFirst("compile", "ksp")
                set.kotlin.exclude("continuumGenerated/**")
                set.generatedKotlin.exclude("continuumGenerated/**")
                common.generatedKotlin.srcDir(project.files(output.map { it.dir("continuumGenerated") }).builtBy(task))
            }
        }
    }
}
