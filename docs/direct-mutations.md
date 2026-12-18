# Migrate to direct mutation calls

Keep the mutation set and the `mutations = ::PostEdits` constructor argument. This checkout removes the `.mutations` property. A saved `Mutation<I, O>` still carries its original binding.

## Generate direct calls

Apply the [Continuum Gradle plugin](../README.md#generate-mutation-calls) in the module defining the mutation set. Add `@MutationSet` to the class and remove any handwritten extensions with the same names. The processor writes ordinary Kotlin properties into the class's package. For example, `PostEdits.create` produces an extension equivalent to the following.

```kotlin
val Mutating<PostEdits>.create: Mutation<String, Post>
    get() = mutation { it.create }
```

Use a public or internal top-level class or a nested class without `inner`. The processor looks at declared public and internal `val` properties of type `Mutation<I, O>`, including delegated properties. The operation must be non-null. Its input and output types can be nullable. Internal declarations stay internal. Other fields and private helpers are ignored.

The [multiplatform example](../tests/consumer/shared/src/commonMain/kotlin/Shared.kt) exercises generic sets, saved calls, partitions, mapped views and a `reset` edit. The [JVM library](../tests/consumer/network/src/main/kotlin/Network.kt) exports a generated `rename` that the Android app imports without applying the plugin.

## Runtime only

Skip the annotation and plugin. In the module that defines [PostEdits](../README.md#typed-mutations), put these top-level properties in the same package as the set.

```kotlin
val Mutating<PostEdits>.create get() = mutation(PostEdits::create)
val Mutating<PostEdits>.rename get() = mutation(PostEdits::rename)
```

## Use the extensions

[Import the extensions](https://kotlinlang.org/docs/extensions.html#extension-properties) in other packages. They select existing calls on the original bucket. The compiler checks the mutation set, input and output types. A read-only `Source<T>` has no mutation access.

| Previous call | Direct call |
| --- | --- |
| `posts.mutations.create(draft)` | `posts.create(draft)` |
| `feeds[id].mutations.rename(change)` | `feeds[id].rename(change)` |
| `mapped.mutations.rename.mapOutput(::Profile)` | `mapped.rename.mapOutput(::Profile)` |
| `val create = posts.mutations.create` | `val create = posts.create` |
| `counter.mutations(2)` for a single operation | `counter.mutate(2)` |

For an occasional call, select the operation directly with `val create = posts.mutation(PostEdits::create)`. This works without declaring or importing an extension for that name. Keep `mapInput` and `mapOutput` on individual operations. They use the same queue as direct calls.

## Pass only the operations a feature needs

Pass `posts.create` to a feature accepting `Mutation<String, Post>`. For the full set, pass the bucket as `Mutating<PostEdits>`. A custom editor can forward selection with Kotlin interface delegation.

```kotlin
class PostEditor(posts: Mutating<PostEdits>) : Mutating<PostEdits> by posts

suspend fun save(editor: PostEditor, draft: String): Post = editor.create(draft)
```

The [Android editor](../tests/consumer/app/src/main/kotlin/Screen.kt) shows how to retain a mapped source and a single adapted call across edits and resets.

## Resolve name collisions

Prefer a specific name such as `resetDraft`. If a set already declares a `reset` edit taking `Unit`, you can give it a distinct public name.

```kotlin
val Mutating<Edits>.resetDraft get() = mutation(Edits::reset)
```

If you expose the extension as `reset` instead, the [receiver's static type](https://kotlinlang.org/docs/extensions.html#extension-or-member-functions) determines which call wins. On a bucket with the `Resetting` capability, `bucket.reset()` clears the bucket. On `val editor: Mutating<Edits> = bucket`, `editor.reset()` invokes the edit. To invoke the edit explicitly on either receiver, use `bucket.mutation(Edits::reset)()`.
