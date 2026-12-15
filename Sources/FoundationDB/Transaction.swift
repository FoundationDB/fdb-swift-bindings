/*
 * Transaction.swift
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

public final class FDBTransaction: TransactionProtocol, Destroyable {
    /// The underlying transaction pointer.
    private let transaction: SendablePointer

    init(transaction: OpaquePointer) {
        self.transaction = SendablePointer(pointer: transaction)
    }

    func destroy() {
        fdb_transaction_destroy(transaction.pointer)
    }

    public func getValue(for key: FDB.Bytes, snapshot: Bool) async throws -> FDB.Bytes? {
        let v: ResultValue = try await getFuture {
            key.withUnsafeBytes { keyBytes in
                fdb_transaction_get(
                    transaction.pointer,
                    keyBytes.bindMemory(to: UInt8.self).baseAddress,
                    Int32(key.count),
                    snapshot ? 1 : 0
                )
            }
        }
        return v.value
    }

    public func setValue(_ value: FDB.Bytes, for key: FDB.Bytes) {
        key.withUnsafeBytes { keyBytes in
            value.withUnsafeBytes { valueBytes in
                fdb_transaction_set(
                    transaction.pointer,
                    keyBytes.bindMemory(to: UInt8.self).baseAddress,
                    Int32(key.count),
                    valueBytes.bindMemory(to: UInt8.self).baseAddress,
                    Int32(value.count)
                )
            }
        }
    }

    public func clear(key: FDB.Bytes) {
        key.withUnsafeBytes { keyBytes in
            fdb_transaction_clear(
                transaction.pointer,
                keyBytes.bindMemory(to: UInt8.self).baseAddress,
                Int32(key.count)
            )
        }
    }

    public func clearRange(beginKey: FDB.Bytes, endKey: FDB.Bytes) {
        beginKey.withUnsafeBytes { beginKeyBytes in
            endKey.withUnsafeBytes { endKeyBytes in
                fdb_transaction_clear_range(
                    transaction.pointer,
                    beginKeyBytes.bindMemory(to: UInt8.self).baseAddress,
                    Int32(beginKey.count),
                    endKeyBytes.bindMemory(to: UInt8.self).baseAddress,
                    Int32(endKey.count)
                )
            }
        }
    }

    public func atomicOp(key: FDB.Bytes, param: FDB.Bytes, mutationType: FDB.MutationType) {
        key.withUnsafeBytes { keyBytes in
            param.withUnsafeBytes { paramBytes in
                fdb_transaction_atomic_op(
                    transaction.pointer,
                    keyBytes.bindMemory(to: UInt8.self).baseAddress,
                    Int32(key.count),
                    paramBytes.bindMemory(to: UInt8.self).baseAddress,
                    Int32(param.count),
                    FDBMutationType(mutationType.rawValue)
                )
            }
        }
    }

    public func setOption(to value: FDB.Bytes?, forOption option: FDB.TransactionOption) throws {
        let error: Int32
        if let value = value {
            error = value.withUnsafeBytes { bytes in
                fdb_transaction_set_option(
                    transaction.pointer,
                    FDBTransactionOption(option.rawValue),
                    bytes.bindMemory(to: UInt8.self).baseAddress,
                    Int32(value.count)
                )
            }
        } else {
            error = fdb_transaction_set_option(transaction.pointer, FDBTransactionOption(option.rawValue), nil, 0)
        }

        if error != 0 {
            throw FDBError(code: error)
        }
    }

    public func getKey(selector: FDB.KeySelector, snapshot: Bool) async throws -> FDB.Bytes? {
        let result: ResultKey = try await getFuture {
            selector.key.withUnsafeBytes { keyBytes in
                fdb_transaction_get_key(
                    transaction.pointer,
                    keyBytes.bindMemory(to: UInt8.self).baseAddress,
                    Int32(selector.key.count),
                    selector.orEqual ? 1 : 0,
                    Int32(selector.offset),
                    snapshot ? 1 : 0
                )
            }
        }
        return result.value
    }

    @discardableResult
    public func commit() async throws -> CommitVersion {
        // The API for versionstamps is a bit odd. The future must be begun before the commit, but then
        // only waited on after. The easiest way to ensure that this future gets scheduled by the FDB
        // network thread is to use an FDB Futures directly here. (In theory, an async let would almost
        // work, but it can't guarantee when the FDB network thread gets the request.)
        //
        // If the commit fails (or anything else throws before we wait on this future), the future is
        // automatically cancelled: it is destroyed in its `deinit` when it leaves scope, and destroying
        // a C future cancels it. There is nothing to clean up by hand.
        let versionstampFuture: Future<ResultKey> = Future(fdb_transaction_get_versionstamp(transaction.pointer))

        // Actually commit
        _ = try await getFuture { fdb_transaction_commit(transaction.pointer) } as ResultVoid

        do {
            // Collect the commit version and versionstamp. If the committed version is less than zero, then
            // the operation was read only. Otherwise, we should have a real commit version and versionstamp.
            let version = try getCommittedVersion()
            if version >= 0 {
                let versionstampResult: ResultKey = try await versionstampFuture.getAsync()
                guard let versionstamp = versionstampResult.value else {
                    // This _should_ never happen: if the committed version above is greater than zero, than
                    // versionstamp should also be set on the transaction.
                    throw FDBError(FDBErrorCode.commitUnknownResult)
                }
                return .mutated(version: version, versionstamp: versionstamp)
            } else {
                return .readOnly
            }
        } catch {
            // We shouldn't get failures here as the error conditions should only be hit if there wasn't
            // a successful commit. If we do fail, though, throw commit_unknown_result to signal that we
            // may have actually committed.
            throw FDBError(FDBErrorCode.commitUnknownResult)
        }
    }

    public func cancel() {
        fdb_transaction_cancel(transaction.pointer)
    }

    public func setReadVersion(_ version: FDB.Version) {
        fdb_transaction_set_read_version(transaction.pointer, version)
    }

    public func getReadVersion() async throws -> FDB.Version {
        return try await getFuture { fdb_transaction_get_read_version(transaction.pointer) }
    }

    public func onError(_ error: FDBError) async throws {
        let _: ResultVoid? = try await getFuture { fdb_transaction_on_error(transaction.pointer, error.code) }
    }

    public func getEstimatedRangeSizeBytes(beginKey: FDB.Bytes, endKey: FDB.Bytes) async throws -> Int {
        let result: Int64 = try await getFuture {
            beginKey.withUnsafeBytes { beginKeyBytes in
                endKey.withUnsafeBytes { endKeyBytes in
                    fdb_transaction_get_estimated_range_size_bytes(
                        transaction.pointer,
                        beginKeyBytes.bindMemory(to: UInt8.self).baseAddress,
                        Int32(beginKey.count),
                        endKeyBytes.bindMemory(to: UInt8.self).baseAddress,
                        Int32(endKey.count)
                    )
                }
            }
        }
        return Int(result)
    }

    public func getRangeSplitPoints(beginKey: FDB.Bytes, endKey: FDB.Bytes, chunkSize: Int) async throws -> [FDB.Bytes] {
        let result: ResultKeyArray = try await getFuture { beginKey.withUnsafeBytes {
            beginKeyBytes in
                endKey.withUnsafeBytes { endKeyBytes in
                    fdb_transaction_get_range_split_points(
                        transaction.pointer,
                        beginKeyBytes.bindMemory(to: UInt8.self).baseAddress,
                        Int32(beginKey.count),
                        endKeyBytes.bindMemory(to: UInt8.self).baseAddress,
                        Int32(endKey.count),
                        Int64(chunkSize)
                    )
                }
            }
        }
        return result.value
    }

    /// The version at which this transaction committed, or -1 if it was read-only. Only valid after a
    /// successful commit; ``commit()`` is the only caller, and it reports the result as a ``CommitVersion``.
    private func getCommittedVersion() throws -> FDB.Version {
        var version: FDB.Version = 0
        let err = fdb_transaction_get_committed_version(transaction.pointer, &version)
        if err != 0 {
            throw FDBError(code: err)
        }
        return version
    }

    public func getApproximateSize() async throws -> Int {
        let result: Int64 = try await getFuture { fdb_transaction_get_approximate_size(transaction.pointer) }
        return Int(result)
    }

    public func addConflictRange(beginKey: FDB.Bytes, endKey: FDB.Bytes, type: FDB.ConflictRangeType) throws {
        let error = beginKey.withUnsafeBytes { beginKeyBytes in
            endKey.withUnsafeBytes { endKeyBytes in
                fdb_transaction_add_conflict_range(
                    transaction.pointer,
                    beginKeyBytes.bindMemory(to: UInt8.self).baseAddress,
                    Int32(beginKey.count),
                    endKeyBytes.bindMemory(to: UInt8.self).baseAddress,
                    Int32(endKey.count),
                    FDBConflictRangeType(rawValue: type.rawValue)
                )
            }
        }

        if error != 0 {
            throw FDBError(code: error)
        }
    }

    public func getRangeNative(
        beginSelector: FDB.KeySelector, endSelector: FDB.KeySelector, limit: Int = 0,
        snapshot: Bool = false,
        reverse: Bool = false,
    ) async throws -> ResultRange {
        try await getFuture {
            beginSelector.key.withUnsafeBytes { beginKeyBytes in
                endSelector.key.withUnsafeBytes { endKeyBytes in
                    fdb_transaction_get_range(
                        transaction.pointer,
                        beginKeyBytes.bindMemory(to: UInt8.self).baseAddress,
                        Int32(beginSelector.key.count),
                        beginSelector.orEqual ? 1 : 0,
                        Int32(beginSelector.offset),
                        endKeyBytes.bindMemory(to: UInt8.self).baseAddress,
                        Int32(endSelector.key.count),
                        endSelector.orEqual ? 1 : 0,
                        Int32(endSelector.offset),
                        Int32(limit),
                        0, // target_bytes = 0 (no limit)
                        FDBStreamingMode(-1), // mode = FDB_STREAMING_MODE_ITERATOR
                        1, // iteration = 1
                        snapshot ? 1 : 0,
                        reverse ? 1 : 0
                    )
                }
            }
        }
    }

    public func getRangeNative(
        beginKey: FDB.Bytes, endKey: FDB.Bytes, limit: Int = 0, snapshot: Bool = false
    ) async throws -> ResultRange {
        try await getFuture {
            beginKey.withUnsafeBytes { beginKeyBytes in
                endKey.withUnsafeBytes { endKeyBytes in
                    fdb_transaction_get_range(
                        transaction.pointer,
                        beginKeyBytes.bindMemory(to: UInt8.self).baseAddress,
                        Int32(beginKey.count),
                        1, // begin_or_equal = true
                        0, // begin_offset = 0
                        endKeyBytes.bindMemory(to: UInt8.self).baseAddress,
                        Int32(endKey.count),
                        1, // end_or_equal = false (exclusive)
                        0, // end_offset = 0
                        Int32(limit),
                        0, // target_bytes = 0 (no limit)
                        FDBStreamingMode(-1), // mode = FDB_STREAMING_MODE_ITERATOR
                        1, // iteration = 1
                        snapshot ? 1 : 0,
                        0 // reverse = false
                    )
                }
            }
        }
    }
}
