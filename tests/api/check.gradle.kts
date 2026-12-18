import java.io.ByteArrayOutputStream

// Exercise the same consumer calls against every shape, loading kind and edit capability.
fun capabilityMatrix() = buildString {
    appendLine("package consumer")
    appendLine("import com.mtzaquia.continuum.*")
    for (capability in listOf("Source<*>", "LocalLoading", "RemoteLoading", "Paginating", "Mutating<Mutation<String, Unit>>", "Resetting")) {
        val name = capability.substringBefore("<")
        appendLine("private fun accept$name(value: $capability) {}")
    }
    val shapes = listOf("String", "List<String>", "IdentifiedList<Int, String>")
    for ((index, type) in shapes.withIndex()) {
        for (kind in listOf("Local", "LocalPaginated", "Remote", "RemotePaginated")) {
            for (op in listOf("Nothing", "String")) {
                val bucket = "Bucket<$type, LoadingKind.$kind>"
                val concrete = if (op == "String") "Mutable${kind}Bucket<$type, Mutation<String, Unit>>"
                    else "${kind}Bucket<$type>"
                appendLine("private suspend fun check$index$kind$op(direct: $bucket, byKey: Partitioned<Int, $bucket>, owner: $concrete, parts: Partitioned<Int, $concrete>) {")
                appendLine("    val mapped = Mapped(owner) { it }")
                appendLine("    val mappedParts = Mapped(parts) { it }")
                for (receiver in listOf("owner", "parts[1]", "mapped", "mappedParts[1]")) {
                    fun accepts(capability: String, allowed: Boolean) {
                        appendLine("    accept$capability($receiver)" + if (allowed) "" else " // reject")
                    }
                    accepts("Source", true)
                    accepts("LocalLoading", kind.startsWith("Local"))
                    accepts("RemoteLoading", kind.startsWith("Remote"))
                    accepts("Paginating", kind.endsWith("Paginated"))
                    accepts("Mutating", op == "String")
                    accepts("Resetting", true)
                    appendLine("    $receiver.mutations(\"edit\")" + if (op == "String") "" else " // reject")
                    appendLine("    $receiver.mutations(0) // reject")
                }
                appendLine("    val view = Mapped(direct) { it }")
                appendLine("    val views = Mapped(byKey) { it }")
                for (receiver in listOf("direct", "byKey[1]", "mapped", "mappedParts[1]", "view", "views[1]")) {
                    fun call(expression: String, allowed: Boolean) {
                        appendLine("    $receiver$expression" + if (allowed) "" else " // reject")
                    }
                    call(".load()", true)
                    call(".markStale()", kind.startsWith("Remote"))
                    call(".load(LoadPolicy.Local)", true)
                    call(".load(LoadPolicy.Remote)", kind.startsWith("Remote"))
                    call(".loadNext()", kind.endsWith("Paginated"))
                    call(".pagination.hasNextPage", kind.endsWith("Paginated"))
                    call(".paginationStates.value", kind.endsWith("Paginated"))
                    call("[0].get()", index == 2)
                    call(".reset()", true)
                }
                appendLine("}")
            }
        }
    }
}

// Compile against the built library, without the internal visibility granted to commonTest.
gradle.projectsEvaluated {
    val project = rootProject
    val compiler = project.configurations.getByName("kotlinCompilerClasspath")
    val library = project.tasks.named("bundleAndroidMainClassesToCompileJar")
    val dependencies = project.configurations.getByName("androidCompileClasspath")
    val api = project.files(library, dependencies)
    val fixtures = project.file("tests/api")
    val output = project.layout.buildDirectory.dir("api-tests")
    for (name in listOf("Accepted", "Rejected", "Matrix", "Lifetime")) {
        val source = if (name == "Matrix") output.get().file("Matrix.kt").asFile else fixtures.resolve("$name.kt")
        project.tasks.register<JavaExec>("compile$name") {
            dependsOn(library)
            classpath = compiler
            mainClass.set("org.jetbrains.kotlin.cli.jvm.K2JVMCompiler")
            val messages = ByteArrayOutputStream()
            errorOutput = messages
            isIgnoreExitValue = true
            doFirst {
                if (name == "Matrix") {
                    source.parentFile.mkdirs()
                    source.writeText(capabilityMatrix())
                }
                args("-no-stdlib", "-no-reflect", "-jvm-target", "17", "-classpath", api.asPath,
                    "-d", output.get().dir(name).asFile.path, source.path)
            }
            doLast {
                val expected = source.readLines().mapIndexedNotNull { i, line ->
                    if ("// reject" in line) i + 1 else null
                }.toSet()
                val diagnostics = messages.toString()
                val errors = Regex("""$name\.kt:(\d+):\d+: error:""").findAll(diagnostics)
                    .map { it.groupValues[1].toInt() }.toSet()
                val exit = executionResult.get().exitValue
                check(exit == (if (expected.isEmpty()) 0 else 1) && errors == expected) {
                    "Unexpected compile results. Missing errors on ${expected - errors}, extra errors on ${errors - expected}\n$diagnostics"
                }
                println("$name.kt passed with ${errors.size} expected rejection lines")
            }
        }
    }
    project.tasks.register("checkApi") { dependsOn("compileAccepted", "compileRejected", "compileMatrix") }
    // Keep GC-sensitive tests separate from the deterministic compiler checks.
    project.tasks.register<JavaExec>("checkLifetime") {
        dependsOn("compileLifetime")
        classpath = project.files(api, output.get().dir("Lifetime"))
        mainClass.set("consumer.LifetimeKt")
    }
}
