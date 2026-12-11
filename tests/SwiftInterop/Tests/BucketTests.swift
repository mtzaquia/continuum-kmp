@testable import Continuum
import XCTest

final class BucketTests: XCTestCase {
    private struct Message: Equatable {
        let id: String
        let isRead: Bool
    }

    func testIndexedSnapshotKeepsOrderAndSupportsTypedLookup() async throws {
        let inbox = IndexedBucket(id: \Message.id)
        let b = Message(id: "b", isRead: true)
        let a = Message(id: "a", isRead: false)
        inbox.receiveValue([b, a])

        for try await snapshot in inbox.snapshots.values() {
            guard case let .available(messages) = snapshot.value else {
                return XCTFail("Expected the latest collection on subscription")
            }
            inbox.receiveValue([])
            XCTAssertEqual(Array(messages), [b, a])
            XCTAssertEqual(messages.filter { !$0.isRead }, [a])
            XCTAssertEqual(messages[id: "a"], a)
            XCTAssertNil(messages[id: "missing"])
            guard case let .available(empty) = inbox.snapshots.value.value else {
                return XCTFail("An empty loaded collection should be available")
            }
            XCTAssertTrue(empty.isEmpty)
            return
        }
        XCTFail("Expected a snapshot")
    }

    func testOptionalSwiftValueSurvivesTheRoundTrip() {
        let bucket = Bucket<Message?>()
        let message = Message(id: "a", isRead: false)
        bucket.receiveValue(message)
        guard case .available(message) = bucket.snapshots.value.value else {
            return XCTFail("Expected the Swift message")
        }
        bucket.receiveValue(nil)
        guard case .available(nil) = bucket.snapshots.value.value else {
            return XCTFail("Expected a successful nil")
        }
        bucket.reset()
        guard case .unavailable = bucket.snapshots.value.value else {
            return XCTFail("Expected reset to clear availability")
        }
    }
}
