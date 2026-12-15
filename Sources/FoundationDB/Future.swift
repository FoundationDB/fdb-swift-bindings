/*
 * Future.swift
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2016-2025 Apple Inc. and the FoundationDB project authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
import CFoundationDB

/// Protocol for types that can be extracted from FoundationDB C futures.
///
/// Types conforming to this protocol can be used as the result type for `Future<T>`
/// and provide the implementation for extracting their value from the underlying
/// C future object.
// TODO: Explore ways to use Span and avoid copying bytes from CFuture into Swift.

protocol FutureResult: Sendable {
    /// Extracts the result value from a C future.
    ///
    /// - Parameter fromFuture: The C future pointer to extract from.
    /// - Returns: The extracted result value, or nil if no value is present.
    /// - Throws: `FDBError` if the future contains an error.
    static func extract(fromFuture: CFuturePtr) throws -> Self
}

/// A Swift wrapper function bridging FoundationDB C futures and Swift concurrency.
///
/// FoundationDB's asyncrhonous functions return `Future`s that will execute a callback
/// upon completion, with error handling needed at several stages. This method encapsulates
/// that error handling and cleans up any native resources that are directly held by the future.
///
/// Cancelling the awaiting task cancels the underlying C future, so the wait ends promptly
/// instead of running to completion.
/// 
/// ## Usage Example
/// ```swift
/// let version: FDB.Version = try await getFuture { fdb_transaction_get_read_version(transaction.pointer) }
/// ```
/// Here, the underlying call to FoundationDB's client will return a future that will complete with
/// the transaction's read version. This will run the future, suspending the current task while the
/// FDB network thread's own actors compute the result, which may require making network  calls
/// to FDB server. Once this completes, the value is returned and marshaled into an `FDB.Version`
/// Swift type which can then be used elsewhere.
///
/// - Parameter futureCreator: Closure that will create the underlying C future.
/// - Throws: Any error encountered by the future during its runtime or during its marshalling into Swift.
/// - Returns: The result of the underlying operation.
func getFuture<T: FutureResult>(futureCreator: () -> OpaquePointer) async throws -> T {
    let future = Future<T>(futureCreator())
    return try await future.getAsync()
}

/// A Swift wrapper for FoundationDB C futures that provides async/await support.
///
/// Usually usage is mediated through the `getFuture` method above, which creates a future and waits for
/// it. A `Future` can also be created on its own, when the C future has to be started at a particular
/// time but only waited on later (see `FDBTransaction.commit()`).
///
/// A `Future` that is never waited on is automatically cancelled when it goes out of scope: it is
/// `~Copyable`, so its `deinit` runs exactly once, on every exit path, and `deinit` destroys the C future.
/// `fdb_future_destroy` also cancels the future (and its operation, if still outstanding), so there is
/// nothing to clean up explicitly, and nothing leaks.
struct Future<T: FutureResult>: ~Copyable {
    /// The underlying C future pointer.
    private let cFuture: SendablePointer

    /// Initializes a new Future with the given C future pointer.
    ///
    /// - Parameter cFuture: The C future pointer to wrap. The `Future` takes ownership.
    init(_ cFuture: CFuturePtr) {
        self.cFuture = SendablePointer(pointer: cFuture)
    }

    deinit {
        // Safe to put the destroy call in the deinitializer as this is a ~Copyable struct.
        // This will get invoked as soon as the future is consumed, or when it goes out of scope without
        // having been waited on. Destroying a future also cancels it if it is still outstanding.
        fdb_future_destroy(cFuture.pointer)
    }

    /// Asynchronously waits for the future to complete and returns the result.
    ///
    /// This method bridges FoundationDB's callback-based API with Swift's async/await.
    /// If the calling task is cancelled, the C future is cancelled and this method
    /// throws `CancellationError`.
    ///
    /// - Returns: The result value extracted from the future, or nil if no value is present.
    /// - Throws: `FDBError` if the future operation failed, or `CancellationError` if cancelled.
    consuming func getAsync() async throws -> T {
        do {
            return try await withTaskCancellationHandler {
                try await waitUntilReady()
                FDBNetwork.firstOperationCompleted()
                // Extraction runs here, on the caller's executor, rather than in the C
                // callback, so large results aren't copied on FDB's single network thread.
                let err = fdb_future_get_error(cFuture.pointer)
                if err != 0 {
                    throw FDBError(code: err)
                }
                return try T.extract(fromFuture: cFuture.pointer)
            } onCancel: {
                // Safe to call at any time, including before the callback is registered:
                // the future then becomes ready with `operation_cancelled`.
                fdb_future_cancel(cFuture.pointer)
            }
        } catch let error as FDBError where error.code == FDBErrorCode.operationCancelled.rawValue && Task.isCancelled {
            throw CancellationError()
        }
    }

    /// Suspends until the C future is ready (successfully or not).
    private func waitUntilReady() async throws(FDBError) {
        let registrationError: Int32 = await withCheckedContinuation { continuation in
            let box = CallbackBox { continuation.resume(returning: 0) }
            let userdata = Unmanaged.passRetained(box).toOpaque()
            // If the future is already ready, the callback runs inline within this call.
            let err = fdb_future_set_callback(cFuture.pointer, fdbFutureCallback, userdata)
            if err != 0 {
                // The callback will never fire, so balance the retain and resume ourselves.
                Unmanaged<CallbackBox>.fromOpaque(userdata).release()
                continuation.resume(returning: err)
            }
        }
        if registrationError != 0 {
            throw FDBError(code: registrationError)
        }
    }
}

/// A container for managing callback functions in the C future system.
///
/// This class holds onto Swift callback functions that are passed to the C API,
/// ensuring they remain alive for the duration of the future operation.
private final class CallbackBox: Sendable {
    /// The callback function to be invoked when the future completes.
    ///
    /// Invoked on an FDB-owned thread, so it must be cheap and must not block.
    let callback: @Sendable () -> Void

    /// Initializes a new callback box with the given callback.
    ///
    /// - Parameter callback: The callback function to store.
    init(callback: @escaping @Sendable () -> Void) {
        self.callback = callback
    }
}

/// C callback function that bridges to Swift callbacks.
///
/// This function is called by the FoundationDB C API when a future completes.
/// It extracts the Swift callback from the userdata and invokes it.
///
/// - Parameters:
///   - future: The completed C future pointer. Unused: the callback only needs `userdata`, and the
///     `Future` that registered it already owns the pointer. The parameter can't be removed, because
///     `fdb_future_set_callback` requires a function of type `void (*)(FDBFuture*, void*)`.
///   - userdata: Opaque pointer containing the `CallbackBox` instance.
private func fdbFutureCallback(future _: CFuturePtr?, userdata: UnsafeMutableRawPointer?) {
    guard let userdata else { return }
    let box = Unmanaged<CallbackBox>.fromOpaque(userdata).takeRetainedValue()
    box.callback()
}

/// A result type for futures that return no data (void operations).
///
/// Used for operations like transaction commits that complete successfully
/// but don't return any specific value.
struct ResultVoid: FutureResult {
    /// Extracts a void result from the future (always succeeds if no error).
    ///
    /// - Parameter fromFuture: The C future to check for errors.
    /// - Returns: A `ResultVoid` instance if successful.
    /// - Throws: `FDBError` if the future contains an error.
    static func extract(fromFuture: CFuturePtr) throws -> Self {
        let err = fdb_future_get_error(fromFuture)
        if err != 0 {
            throw FDBError(code: err)
        }

        return Self()
    }
}

extension Int64: FutureResult {
    /// Extracts an Int64 from the future.
    ///
    /// - Parameter fromFuture: The C future containing the integer.
    /// - Returns: A `ResultInt64` with the extracted value.
    /// - Throws: `FDBError` if the future contains an error.
    static func extract(fromFuture: CFuturePtr) throws -> Self {
        var value: Int64 = 0
        let err = fdb_future_get_int64(fromFuture, &value)
        if err != 0 {
            throw FDBError(code: err)
        }
        return value
    }
}

/// A result type for futures that return key data.
///
/// Used for operations like key selectors that resolve to actual keys.
struct ResultKey: FutureResult {
    /// The extracted key, or nil if no key was returned.
    let value: FDB.Bytes?

    /// Extracts a key from the future.
    ///
    /// - Parameter fromFuture: The C future containing the key data.
    /// - Returns: A `ResultKey` with the extracted key, or nil if no key present.
    /// - Throws: `FDBError` if the future contains an error.
    static func extract(fromFuture: CFuturePtr) throws -> Self {
        var keyPtr: UnsafePointer<UInt8>?
        var keyLen: Int32 = 0

        let err = fdb_future_get_key(fromFuture, &keyPtr, &keyLen)
        if err != 0 {
            throw FDBError(code: err)
        }

        if let keyPtr {
            let key = Array(UnsafeBufferPointer(start: keyPtr, count: Int(keyLen)))
            return Self(value: key)
        }

        return Self(value: nil)
    }
}

/// A result type for futures that return value data.
///
/// Used for get operations that retrieve values associated with keys.
struct ResultValue: FutureResult {
    /// The extracted value, or nil if no value was found.
    let value: FDB.Bytes?

    /// Extracts a value from the future.
    ///
    /// - Parameter fromFuture: The C future containing the value data.
    /// - Returns: A `ResultValue` with the extracted value, or nil if not present.
    /// - Throws: `FDBError` if the future contains an error.
    static func extract(fromFuture: CFuturePtr) throws -> Self {
        var present: Int32 = 0
        var valPtr: UnsafePointer<UInt8>?
        var valLen: Int32 = 0

        let err = fdb_future_get_value(fromFuture, &present, &valPtr, &valLen)
        if err != 0 {
            throw FDBError(code: err)
        }

        if present != 0, let valPtr {
            let value = Array(UnsafeBufferPointer(start: valPtr, count: Int(valLen)))
            return Self(value: value)
        }

        return Self(value: nil)
    }
}

/// A result type for futures that return key-value ranges.
///
/// Used for range operations that retrieve multiple key-value pairs along
/// with information about whether more data is available.
public struct ResultRange: FutureResult {
    /// The array of key-value pairs returned by the range operation.
    public let records: FDB.KeyValueArray

    /// Indicates whether there are more records beyond this result.
    public let more: Bool

    /// Extracts key-value pairs from a range future.
    ///
    /// - Parameter fromFuture: The C future containing the key-value array.
    /// - Returns: A `ResultRange` with the extracted records and more flag.
    /// - Throws: `FDBError` if the future contains an error.
    static func extract(fromFuture: CFuturePtr) throws -> Self {
        var kvPtr: UnsafePointer<FDBKeyValue>?
        var count: Int32 = 0
        var more: Int32 = 0

        let err = fdb_future_get_keyvalue_array(fromFuture, &kvPtr, &count, &more)
        if err != 0 {
            throw FDBError(code: err)
        }

        guard let kvPtr = kvPtr, count > 0 else {
            return ResultRange(records: [], more: more > 0)
        }

        var keyValueArray: FDB.KeyValueArray = []
        for i in 0 ..< Int(count) {
            let kv = kvPtr[i]
            let key = Array(UnsafeBufferPointer(start: kv.key, count: Int(kv.key_length)))
            let value = Array(UnsafeBufferPointer(start: kv.value, count: Int(kv.value_length)))
            keyValueArray.append((key, value))
        }

        return Self(records: keyValueArray, more: more > 0)
    }
}

/// A result type for futures that return arrays of keys.
///
/// Used for operations like get range split points that return multiple keys.
struct ResultKeyArray: FutureResult {
    /// The array of keys returned by the operation.
    let value: [[UInt8]]

    /// Extracts an array of keys from the future.
    ///
    /// - Parameter fromFuture: The C future containing the key array.
    /// - Returns: A `ResultKeyArray` with the extracted keys.
    /// - Throws: `FDBError` if the future contains an error.
    static func extract(fromFuture: CFuturePtr) throws -> Self {
        var keysPtr: UnsafePointer<FDBKey>?
        var count: Int32 = 0

        let err = fdb_future_get_key_array(fromFuture, &keysPtr, &count)
        if err != 0 {
            throw FDBError(code: err)
        }

        guard let keysPtr = keysPtr, count > 0 else {
            return Self(value: [])
        }

        var keyArray: [[UInt8]] = []
        for i in 0 ..< Int(count) {
            let fdbKey = keysPtr[i]
            let key = Array(UnsafeBufferPointer(start: fdbKey.key, count: Int(fdbKey.key_length)))
            keyArray.append(key)
        }

        return Self(value: keyArray)
    }
}
