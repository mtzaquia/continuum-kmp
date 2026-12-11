import KotlinCoroutineSupport

public extension KotlinTypedStateFlow {
    /// Returns an asynchronous sequence of this flow's values.
    func values() -> KotlinFlowSequence<Element> {
        asAsyncSequence()
    }
}
