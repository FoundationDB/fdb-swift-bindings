/*
 * FoundationDB.swift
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

/// Protocol defining the interface for FoundationDB database connections.
///
/// `DatabaseProtocol` provides the core database operations including transaction creation
/// and transaction retry logic. Implementations handle the underlying database
/// connection and resource management.
/// Database interface for FoundationDB operations
public protocol DatabaseProtocol: Sendable {
    associatedtype Transaction: TransactionProtocol

    /// Creates a new transaction for database operations.
    ///
    /// - Returns: A new transaction instance conforming to `TransactionProtocol`.
    /// - Throws: `FDBError` if the transaction cannot be created.
    // func createTransaction() throws -> Transaction

    /// Creates a transaction and passes it to `operation`, destroying it when `operation` finishes.
    ///
    /// This is the low-level entry point: the transaction is **not** committed and the operation is **not**
    /// retried. The caller must call `commit()` (and handle retryable errors, e.g. with `onError(_:)`) itself.
    /// Most code should use ``withTransaction(_:)``, which does both.
    ///
    /// The operation runs on the caller's actor (if any), so it may use state isolated to that actor.
    ///
    /// - Parameter operation: The operation to execute within the transaction context.
    /// - Returns: Whatever `operation` returns.
    /// - Throws: `FDBError` if the transaction cannot be created, or any error thrown by `operation`.
    func withManualTransaction<Result>(
        _ operation: (Transaction) async throws -> sending Result
    ) async throws -> sending Result
}

/// Identifies the commit of a transaction: where it falls in the database's serial order of commits.
///
/// Every transaction that changes the database is assigned a commit version, and a versionstamp that is
/// derived from it, when it commits. Commit versions are what order those transactions. A read-only
/// transaction changes nothing, so it has no commit version and no place in that order; the order in which it
/// observes the database is determined by its read version (see ``TransactionProtocol/getReadVersion()``).
///
/// This value is returned by ``TransactionProtocol/commit()`` and, as
/// ``TransactionResult/commitVersion``, by ``DatabaseProtocol/withTransaction(_:)``.
public enum CommitVersion: Sendable, Equatable, Hashable {
    /// The transaction made no changes, so it was assigned no commit version.
    case readOnly

    /// The transaction changed the database.
    ///
    /// - Parameters:
    ///   - version: The commit version.
    ///   - versionstamp: The 10-byte versionstamp of the commit, which is the commit version followed by
    ///     the commit's position within that version's batch. Use it to complete a
    ///     ``Versionstamp`` that was written incomplete in this transaction.
    case mutated(version: FDB.Version, versionstamp: FDB.Bytes)

    /// The commit version, or `nil` if the transaction was ``readOnly``.
    public var version: FDB.Version? {
        switch self {
        case .readOnly:
            nil
        case let .mutated(version: version, versionstamp: _):
            version
        }
    }

    /// The 10-byte versionstamp of the commit, or `nil` if the transaction was ``readOnly``.
    public var versionstamp: FDB.Bytes? {
        switch self {
        case .readOnly:
            nil
        case let .mutated(version: _, versionstamp: versionstamp):
            versionstamp
        }
    }
}

/// The outcome of a transaction run with ``DatabaseProtocol/withTransaction(_:)``: the `result` of
/// the user's operation, together with the ``CommitVersion`` at which the transaction committed.
public struct TransactionResult<Result> {
    /// The value returned by the operation.
    public let result: Result
    /// The commit version of the transaction that produced `result`.
    public let commitVersion: CommitVersion
}

extension TransactionResult: Sendable where Result: Sendable {
}

extension TransactionResult: Equatable where Result: Equatable {
}

extension TransactionResult: Hashable where Result: Hashable {
}

extension DatabaseProtocol {
    /// Runs `operation` in a transaction, commits it, and retries on retryable errors.
    ///
    /// Because the operation may run more than once, it must not have side effects outside of the transaction.
    /// A `commit_unknown_result` error is retried too, so the operation should also be idempotent.
    ///
    /// - Parameter operation: The operation to execute within the transaction context.
    /// - Returns: The operation's result together with the ``CommitVersion`` at which it committed, as a ``TransactionResult``.
    /// - Throws: A non-retryable `FDBError`, a retryable one once the retries are exhausted, or any error
    ///   thrown by `operation`.
    @discardableResult
    public func withTransaction<Result>(_ operation: (Transaction) async throws -> sending Result) async throws -> sending TransactionResult<Result> {
        let maxRetries = 100 // TODO: Remove this.

        for attempt in 0 ..< maxRetries {
            let result: TransactionResult<Result>? = try await self.withManualTransaction { transaction in
                do {
                    let result = try await operation(transaction)
                    let commitVersion = try await transaction.commit()
                    return TransactionResult(result: result, commitVersion: commitVersion)
                } catch {
                    // TODO: If user wants to cancel, don't retry.
                    transaction.cancel()

                    if let fdbError = error as? FDBError, fdbError.isRetryable {
                        if attempt < maxRetries - 1 {
                            return nil
                        }
                    }

                    throw error
                }
            }
            if let result {
                return result
            }
        }

        throw FDBError(.transactionTooOld)
    }
}


/// Protocol defining the interface for FoundationDB transactions.
///
/// `TransactionProtocol` provides all the operations that can be performed within
/// a FoundationDB transaction, including reads, writes, atomic operations,
/// and transaction management.
/// Transaction interface for FoundationDB operations
public protocol TransactionProtocol: Sendable {
    /// Retrieves a value for the given key.
    ///
    /// - Parameters:
    ///   - key: The key to retrieve as a byte array.
    ///   - snapshot: Whether to perform a snapshot read.
    /// - Returns: The value associated with the key, or nil if not found.
    /// - Throws: `FDBError` if the operation fails.
    func getValue(for key: FDB.Bytes, snapshot: Bool) async throws -> FDB.Bytes?

    /// Sets a value for the given key.
    ///
    /// - Parameters:
    ///   - value: The value to set as a byte array.
    ///   - key: The key to associate with the value.
    func setValue(_ value: FDB.Bytes, for key: FDB.Bytes)

    /// Removes a key-value pair from the database.
    ///
    /// - Parameter key: The key to remove as a byte array.
    func clear(key: FDB.Bytes)

    /// Removes all key-value pairs in the given range.
    ///
    /// - Parameters:
    ///   - beginKey: The start of the range (inclusive) as a byte array.
    ///   - endKey: The end of the range (exclusive) as a byte array.
    func clearRange(beginKey: FDB.Bytes, endKey: FDB.Bytes)

    /// Resolves a key selector to an actual key.
    ///
    /// - Parameters:
    ///   - selector: The key selector to resolve.
    ///   - snapshot: Whether to perform a snapshot read.
    /// - Returns: The resolved key, or nil if no key matches.
    /// - Throws: `FDBError` if the operation fails.
    func getKey(selector: FDB.Selectable, snapshot: Bool) async throws -> FDB.Bytes?

    /// Resolves a key selector to an actual key.
    ///
    /// - Parameters:
    ///   - selector: The key selector to resolve.
    ///   - snapshot: Whether to perform a snapshot read.
    /// - Returns: The resolved key, or nil if no key matches.
    /// - Throws: `FDBError` if the operation fails.
    func getKey(selector: FDB.KeySelector, snapshot: Bool) async throws -> FDB.Bytes?

    /// Retrieves key-value pairs within a range using key selectors.
    ///
    /// This method directly calls FDB's C `fdb_transaction_get_range()` API.
    /// Prefer using `getRange(begin:end:snapshot:limit:reverse:handler:)` instead, which provides an
    /// `AsyncSequence` of the results and pre-fetches the next batch.
    ///
    /// - Parameters:
    ///   - beginSelector: The key selector for the start of the range.
    ///   - endSelector: The key selector for the end of the range.
    ///   - limit: Maximum number of key-value pairs to return (0 for no limit).
    ///   - snapshot: Whether to perform a snapshot read.
    ///   - reverse: Whether to scan in reverse
    /// - Returns: A `ResultRange` containing the key-value pairs and more flag.
    /// - Throws: `FDBError` if the operation fails.
    func getRangeNative(
        beginSelector: FDB.KeySelector, endSelector: FDB.KeySelector, limit: Int, snapshot: Bool, reverse: Bool
    ) async throws -> ResultRange

    /// Commits the transaction.
    ///
    /// - Returns: The ``CommitVersion`` at which the transaction committed: ``CommitVersion/readOnly`` if it
    ///   made no changes, and ``CommitVersion/mutated(version:versionstamp:)`` otherwise.
    /// - Throws: `FDBError` if the commit fails.
    @discardableResult
    func commit() async throws -> CommitVersion

    /// Cancels the transaction.
    ///
    /// After calling this method, the transaction cannot be used for further operations.
    func cancel()

    /// Sets the read version for snapshot reads.
    ///
    /// - Parameter version: The version to use for snapshot reads.
    func setReadVersion(_ version: FDB.Version)

    /// Gets the read version used by this transaction.
    ///
    /// - Returns: The transaction's read version.
    /// - Throws: `FDBError` if the operation fails.
    func getReadVersion() async throws -> FDB.Version

    /// Handles transaction errors and implements retry logic with exponential backoff.
    ///
    /// If this method returns successfully, the transaction has been reset and can be retried.
    /// If it throws an error, the transaction should not be retried.
    ///
    /// - Parameter error: The error encountered during transaction execution.
    /// - Throws: `FDBError` if the error is not retryable or retry limits have been exceeded.
    func onError(_ error: FDBError) async throws

    /// Returns an estimated byte size of the specified key range.
    ///
    /// The estimate is calculated based on sampling done by FDB server. Larger key-value pairs
    /// are more likely to be sampled. For accuracy, use on large ranges (>3MB recommended).
    ///
    /// - Parameters:
    ///   - beginKey: The start of the range (inclusive).
    ///   - endKey: The end of the range (exclusive).
    /// - Returns: The estimated size in bytes.
    /// - Throws: `FDBError` if the operation fails.
    func getEstimatedRangeSizeBytes(beginKey: FDB.Bytes, endKey: FDB.Bytes) async throws -> Int

    /// Returns a list of keys that can split the given range into roughly equal chunks.
    ///
    /// The returned split points include the start and end keys of the range.
    ///
    /// - Parameters:
    ///   - beginKey: The start of the range.
    ///   - endKey: The end of the range.
    ///   - chunkSize: The desired size of each chunk in bytes.
    /// - Returns: An array of keys representing split points.
    /// - Throws: `FDBError` if the operation fails.
    func getRangeSplitPoints(beginKey: FDB.Bytes, endKey: FDB.Bytes, chunkSize: Int) async throws -> [[UInt8]]

    /// Returns the approximate transaction size so far.
    ///
    /// This is the sum of estimated sizes of mutations, read conflict ranges, and write conflict ranges.
    /// Can be called multiple times before commit.
    ///
    /// - Returns: The approximate size in bytes.
    /// - Throws: `FDBError` if the operation fails.
    func getApproximateSize() async throws -> Int

    /// Performs an atomic operation on a key.
    ///
    /// - Parameters:
    ///   - key: The key to operate on.
    ///   - param: The parameter for the atomic operation.
    ///   - mutationType: The type of atomic operation to perform.
    func atomicOp(key: FDB.Bytes, param: FDB.Bytes, mutationType: FDB.MutationType)

    /// Adds a conflict range to the transaction.
    ///
    /// Conflict ranges are used to manually declare the read and write sets of the transaction.
    /// This can be useful for ensuring serializability when certain keys are accessed indirectly.
    ///
    /// - Parameters:
    ///   - beginKey: The start of the range (inclusive) as a byte array.
    ///   - endKey: The end of the range (exclusive) as a byte array.
    ///   - type: The type of conflict range (read or write).
    /// - Throws: `FDBError` if the operation fails.
    func addConflictRange(beginKey: FDB.Bytes, endKey: FDB.Bytes, type: FDB.ConflictRangeType) throws

    // MARK: - Transaction option methods

    /// Sets a transaction option with an optional value.
    ///
    /// - Parameters:
    ///   - value: Optional byte array value for the option.
    ///   - option: The transaction option to set.
    /// - Throws: `FDBError` if the option cannot be set.
    func setOption(to value: FDB.Bytes?, forOption option: FDB.TransactionOption) throws

    /// Sets a transaction option with a string value.
    ///
    /// - Parameters:
    ///   - value: String value for the option.
    ///   - option: The transaction option to set.
    /// - Throws: `FDBError` if the option cannot be set.
    func setOption(to value: String, forOption option: FDB.TransactionOption) throws

    /// Sets a transaction option with an integer value.
    ///
    /// - Parameters:
    ///   - value: Integer value for the option.
    ///   - option: The transaction option to set.
    /// - Throws: `FDBError` if the option cannot be set.
    func setOption(to value: Int, forOption option: FDB.TransactionOption) throws
}

extension TransactionProtocol {
    public func getValue(for key: FDB.Bytes, snapshot: Bool = false) async throws -> FDB.Bytes? {
        try await getValue(for: key, snapshot: snapshot)
    }

    public func getKey(selector: FDB.Selectable, snapshot: Bool = false) async throws -> FDB.Bytes? {
        try await getKey(selector: selector.toKeySelector(), snapshot: snapshot)
    }

    public func getKey(selector: FDB.KeySelector, snapshot: Bool = false) async throws -> FDB.Bytes? {
        try await getKey(selector: selector, snapshot: snapshot)
    }

    /// Reads a range as an `AsyncSequence`, pre-fetching the next batch while the current one is processed.
    ///
    /// The background reads run in a task group owned by this call, and all of them have finished (or
    /// been cancelled) by the time it returns, whether `handler` returns or throws. It is therefore
    /// safe to use the transaction, for example to `commit()`, as soon as this call returns.
    /// The sequence must not escape `handler`.
    ///
    /// - Parameters:
    ///   - begin: The start of the range.
    ///   - end: The end of the range (exclusive).
    ///   - snapshot: Whether to perform snapshot reads.
    ///   - limit: Maximum number of key-value pairs to read (0 for no limit).
    ///   - reverse: Whether to scan in reverse.
    ///   - handler: Consumes the key-value pairs.
    /// - Returns: Whatever `handler` returns.
    /// - Throws: `FDBError` if a read fails, or any error thrown by `handler`.
    public func getRange<Result>(
        begin: some FDB.Selectable, end: some FDB.Selectable,
        snapshot: Bool = false, limit: Int = 0, reverse: Bool = false,
        handler: (FDB.AsyncKVSequence) async throws -> sending Result
    ) async throws -> Result {
        let (batches, batchesContinuation) = AsyncThrowingStream<ResultRange, any Error>.makeStream()
        let (credits, creditsContinuation) = AsyncStream<Void>.makeStream()
        // One initial credit lets the first read start right away.
        creditsContinuation.yield()
        let beginSelector = begin.toKeySelector()
        let endSelector = end.toKeySelector()
        let sequence = FDB.AsyncKVSequence(batches: batches, credits: creditsContinuation)

        return try await withThrowingTaskGroup { group in
            group.addTask {
                await FDB.readBatches(
                    transaction: self, begin: beginSelector, end: endSelector,
                    snapshot: snapshot, limit: limit, reverse: reverse,
                    credits: credits, batches: batchesContinuation
                )
            }

            // Stop the reader however the handler exits. The task group then waits for it (and for
            // any read in flight) before this call returns, so no read outlives it.
            defer {
                creditsContinuation.finish()
                group.cancelAll()
            }

            return try await handler(sequence)
        }
    }
    public func getRange(begin: some FDB.Selectable, end: some FDB.Selectable,
                         snapshot: Bool = false, limit: Int = 0, reverse: Bool = false) async throws -> [(key: FDB.Bytes, value: FDB.Bytes)] {
        try await getRange(begin: begin, end: end, snapshot: snapshot, limit: limit, reverse: reverse) { sequence in
            var results: [(key: FDB.Bytes, value: FDB.Bytes)] = []
            for try await element in sequence {
                results.append(element)
            }
            return results
        }
    }

    public func setOption(forOption option: FDB.TransactionOption) throws {
        try setOption(to: nil, forOption: option)
    }

    public func setOption(to value: String, forOption option: FDB.TransactionOption) throws {
        let valueBytes = [UInt8](value.utf8)
        try setOption(to: valueBytes, forOption: option)
    }

    public func setOption(to value: Int, forOption option: FDB.TransactionOption) throws {
        let valueBytes = withUnsafeBytes(of: Int64(value)) { [UInt8]($0) }
        try setOption(to: valueBytes, forOption: option)
    }
}
