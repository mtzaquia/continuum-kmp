private func itemKey<ID: Hashable>(_ id: ID) -> swiftbridge.Key {
    swiftbridge.Key(value: ValueBox(id), hash: Int32(truncatingIfNeeded: id.hashValue)) { other in
        guard let box = other as? ValueBox<ID> else { return false }
        return box.value == id
    }
}

public final class IndexedBucket<ID: Hashable, Item> {
    public struct Items: RandomAccessCollection {
        fileprivate let storage: swiftbridge.OrderedItems

        public var startIndex: Int { 0 }
        public var endIndex: Int { Int(storage.size) }

        public subscript(position: Int) -> Item {
            precondition(indices.contains(position), "Index out of bounds")
            return (storage.at(index: Int32(position)) as! ValueBox<Item>).value
        }

        public subscript(id id: ID) -> Item? {
            guard let box = storage.find(id: itemKey(id)) else { return nil }
            return (box as! ValueBox<Item>).value
        }
    }

    private let id: KeyPath<Item, ID>
    private let bucket = Bucket<Items>()
    public var snapshots: Bucket<Items>.Snapshots { bucket.snapshots }

    public init(id: KeyPath<Item, ID>) { self.id = id }

    func receiveValue(_ items: [Item]) {
        let entries = items.map { item in
            swiftbridge.Entry(key: itemKey(item[keyPath: id]), value: ValueBox(item))
        }
        bucket.receiveValue(Items(storage: swiftbridge.OrderedItems(input: entries)))
    }

    func receiveError(_ error: ExportedKotlinPackages.kotlin.Throwable) { bucket.receiveError(error) }
    func reset() { bucket.reset() }
}
