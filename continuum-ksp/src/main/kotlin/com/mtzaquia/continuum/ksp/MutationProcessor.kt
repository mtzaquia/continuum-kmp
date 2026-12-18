package com.mtzaquia.continuum.ksp

import com.google.devtools.ksp.getDeclaredProperties
import com.google.devtools.ksp.getVisibility
import com.google.devtools.ksp.processing.*
import com.google.devtools.ksp.symbol.*
import com.squareup.kotlinpoet.*
import com.squareup.kotlinpoet.ParameterizedTypeName.Companion.parameterizedBy
import com.squareup.kotlinpoet.ksp.*

private const val PACKAGE = "com.mtzaquia.continuum"

class MutationProcessorProvider : SymbolProcessorProvider {
    override fun create(environment: SymbolProcessorEnvironment): SymbolProcessor =
        MutationProcessor(environment.codeGenerator, environment.logger)
}

private class MutationProcessor(
    private val code: CodeGenerator,
    private val logger: KSPLogger,
) : SymbolProcessor {
    override fun process(resolver: Resolver): List<KSAnnotated> =
        resolver.getSymbolsWithAnnotation("$PACKAGE.MutationSet")
            .filterIsInstance<KSClassDeclaration>()
            .filterNot { generate(it) }
            .toList()

    private fun generate(set: KSClassDeclaration): Boolean {
        val file = set.containingFile ?: return true
        val owners = generateSequence<KSDeclaration>(set) { it.parentDeclaration }.toList()
        if (set.qualifiedName == null || owners.any { !it.visible() || Modifier.INNER in it.modifiers }) {
            logger.error("@MutationSet requires a public or internal top-level or nested class.", set)
            return true
        }
        val setName = set.toClassName()
        val resolver = set.typeParameters.toTypeParameterResolver()
        // Preserve bounds, but declaration-site variance is illegal on an extension property.
        val parameters = set.typeParameters.map {
            val parameter = it.toTypeVariableName(resolver)
            TypeVariableName(parameter.name, parameter.bounds)
        }
        val type = if (parameters.isEmpty()) setName else setName.parameterizedBy(parameters)
        val receiver = ClassName(PACKAGE, "Mutating").parameterizedBy(type)
        val output = FileSpec.builder(setName.packageName, setName.simpleNames.joinToString("_") + "Mutations")
        val internalSet = owners.any { it.getVisibility() == Visibility.INTERNAL }
        var hasMutations = false
        for (property in set.getDeclaredProperties().filter { it.visible() && it.extensionReceiver == null }) {
            val result = property.type.resolve()
            if (result.isError) return false
            if (result.declaration.qualifiedName?.asString() != "$PACKAGE.Mutation") continue
            hasMutations = true
            if (result.isMarkedNullable || property.isMutable) {
                logger.error("Declare a mutation as a non-null val so its binding stays stable.", property)
                continue
            }
            val name = property.simpleName.asString()
            val internal = internalSet || property.getVisibility() == Visibility.INTERNAL
            output.addProperty(
                PropertySpec.builder(name, result.toTypeName(resolver))
                    .addModifiers(if (internal) KModifier.INTERNAL else KModifier.PUBLIC)
                    .addTypeVariables(parameters)
                    .receiver(receiver)
                    .getter(FunSpec.getterBuilder().addStatement("return mutation { it.%N }", name).build())
                    .build()
            )
        }
        if (!hasMutations) {
            logger.error("@MutationSet needs at least one visible Mutation property.", set)
        } else {
            val generated = output.build()
            // Keep our sources separate from other processors in the same compilation.
            val folder = listOf("continuumGenerated", generated.packageName).filter { it.isNotEmpty() }.joinToString(".")
            code.createNewFile(Dependencies(false, file), folder, generated.name)
                .bufferedWriter().use { generated.writeTo(it) }
        }
        return true
    }

    private fun KSDeclaration.visible() = getVisibility() in setOf(Visibility.PUBLIC, Visibility.INTERNAL)
}
