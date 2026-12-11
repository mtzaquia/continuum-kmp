import KotlinCoroutineSupport
import KotlinStdlib

// Swift models, including optional values, can travel through Kotlin as one object.
final class ValueBox<Value>: swiftbridge.Payload {
    let value: Value

    init(_ value: Value) {
        self.value = value
        super.init()
    }
}

public final class Bucket<Value> {
    public struct Snapshot {
        public enum Availability {
            case unavailable
            case available(Value)
        }

        public let value: Availability
        public let error: (any Error)?

        fileprivate init(_ raw: BucketSnapshot) {
            error = raw.error
            switch raw.value.sealedType() {
            case .unavailable:
                value = .unavailable
            case .available(let available):
                // This bucket only receives ValueBox<Value> through receiveValue.
                value = .available((available.value.value as! ValueBox<Value>).value)
            }
        }
    }

    public struct Snapshots {
        fileprivate let flow: any KotlinTypedStateFlow<BucketSnapshot>

        public var value: Snapshot { Snapshot(flow.value) }

        public func values() -> some AsyncSequence<Snapshot, any Error> {
            flow.values().map(Snapshot.init)
        }
    }

    private let storage = swiftbridge.BucketStorage()
    public var snapshots: Snapshots { Snapshots(flow: storage.snapshots) }

    public init() {}

    func receiveValue(_ value: Value) { storage.receive(value: ValueBox(value)) }
    func receiveError(_ error: ExportedKotlinPackages.kotlin.Throwable) { storage.receiveError(error: error) }
    func reset() { storage.reset() }
}
