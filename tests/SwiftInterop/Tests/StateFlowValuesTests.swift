import Continuum
import XCTest

final class StateFlowValuesTests: XCTestCase {
    func testCancellingAnObserverThrowsCancellationError() async {
        let observing = expectation(description: "Received the current snapshot")
        let finished = expectation(description: "Observer finished")
        let bucket = Bucket<String>()
        let observer = Task {
            defer { finished.fulfill() }
            do {
                for try await _ in bucket.snapshots.values() {
                    observing.fulfill()
                }
                XCTFail("Expected observation to throw on cancellation")
            } catch is CancellationError {
                XCTAssertTrue(Task.isCancelled)
            } catch {
                XCTFail("Unexpected error: \(error)")
            }
        }

        await fulfillment(of: [observing], timeout: 5)
        observer.cancel()
        await fulfillment(of: [finished], timeout: 5)
    }
}
