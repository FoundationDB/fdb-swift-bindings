/*
 * Versionstamp.swift
 *
 * This source file is part of the FoundationDB open source project
 *
 * Copyright 2016-2026 Apple Inc. and the FoundationDB project authors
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

import Foundation

/// Represents a FoundationDB versionstamp (96-bit / 12 bytes)
///
/// A versionstamp is a 12-byte value consisting of:
/// - 10 bytes: Transaction version (assigned by FDB at commit time)
/// - 2 bytes: User-defined version (for ordering within a transaction)
///
/// Versionstamps are used for:
/// - Optimistic concurrency control
/// - Creating globally unique, monotonically increasing keys
/// - Maintaining temporal ordering of records
///
/// Example usage:
/// ```swift
/// // Write a key containing an incomplete versionstamp, which FDB completes when the transaction commits
/// let result = try await database.withTransaction { transaction in
///     let vs = Versionstamp.incomplete(userVersion: 0)
///     let tuple = Tuple("prefix", vs)
///     let key = try tuple.encodeWithVersionstamp()
///     transaction.atomicOp(key: key, param: [], mutationType: .setVersionstampedKey)
/// }
///
/// // The commit's versionstamp is part of the result. The transaction wrote to the database, so it is
/// // ``CommitVersion/mutated(version:versionstamp:)``.
/// if let transactionVersion = result.commitVersion.versionstamp {
///     let complete = Versionstamp(transactionVersion: transactionVersion, userVersion: 0)
/// }
/// ```
///
/// A transaction's own versionstamp is available only from its commit: see ``CommitVersion`` and
/// ``TransactionProtocol/commit()``.
public struct Versionstamp: Sendable, Hashable, Equatable, Comparable, CustomStringConvertible {

    // MARK: - Constants

    /// Size of transaction version in bytes (10 bytes / 80 bits)
    public static let transactionVersionSize = 10

    /// Size of user version in bytes (2 bytes / 16 bits)
    public static let userVersionSize = 2

    /// Total size of versionstamp in bytes (12 bytes / 96 bits)
    public static let totalSize = transactionVersionSize + userVersionSize

    /// Placeholder for incomplete transaction version (10 bytes of 0xFF)
    private static let incompletePlaceholder: [UInt8] = [UInt8](repeating: 0xFF, count: transactionVersionSize)

    // MARK: - Properties

    /// Transaction version (10 bytes)
    /// - nil for incomplete versionstamp (to be filled by FDB at commit time)
    /// - Non-nil for complete versionstamp (after commit)
    public let transactionVersion: [UInt8]?

    /// User-defined version (2 bytes, big-endian)
    /// Used for ordering within a single transaction
    /// Range: 0-65535
    public let userVersion: UInt16

    // MARK: - Initialization

    /// Create a versionstamp
    /// - Parameters:
    ///   - transactionVersion: 10-byte transaction version from FDB (nil for incomplete)
    ///   - userVersion: User-defined version (0-65535)
    public init(transactionVersion: [UInt8]?, userVersion: UInt16 = 0) {
        if let tv = transactionVersion {
            precondition(
                tv.count == Self.transactionVersionSize,
                "Transaction version must be exactly \(Self.transactionVersionSize) bytes"
            )
        }
        self.transactionVersion = transactionVersion
        self.userVersion = userVersion
    }

    /// Create an incomplete versionstamp
    /// - Parameter userVersion: User-defined version (0-65535)
    /// - Returns: Versionstamp with placeholder transaction version
    ///
    /// Use this when creating keys/values that will be filled by FDB at commit time.
    public static func incomplete(userVersion: UInt16 = 0) -> Versionstamp {
        return Versionstamp(transactionVersion: nil, userVersion: userVersion)
    }

    // MARK: - Properties

    /// Check if versionstamp is complete
    /// - Returns: true if transaction version has been set, false otherwise
    public var isComplete: Bool {
        return transactionVersion != nil
    }

    /// Convert to 12-byte representation
    /// - Returns: 12-byte array (10 bytes transaction version + 2 bytes user version, big-endian)
    public func toBytes() -> FDB.Bytes {
        var bytes = FDB.Bytes()
        bytes.reserveCapacity(Self.totalSize)
        appendBytes(to: &bytes)
        return bytes
    }

    /// Appends the 12-byte representation without an intermediate array.
    func appendBytes(to bytes: inout FDB.Bytes) {
        bytes.append(contentsOf: transactionVersion ?? Self.incompletePlaceholder)
        // User version is stored as big-endian
        withUnsafeBytes(of: userVersion.bigEndian) { bytes.append(contentsOf: $0) }
    }

    /// Create from 12-byte representation
    /// - Parameter bytes: 12-byte array
    /// - Returns: Versionstamp
    /// - Throws: `TupleError.invalidEncoding` if bytes length is not 12
    public static func fromBytes<B: Collection<UInt8>>(_ bytes: B) throws(TupleError) -> Versionstamp {
        guard bytes.count == totalSize else {
            throw TupleError.invalidEncoding
        }

        let trVersionBytes = bytes.prefix(transactionVersionSize)
        var userVersion: UInt16 = 0
        for byte in bytes.suffix(userVersionSize) {
            userVersion = (userVersion << 8) | UInt16(byte)
        }

        // Check if transaction version is incomplete (all 0xFF)
        let isIncomplete = trVersionBytes.allSatisfy { $0 == 0xFF }

        return Versionstamp(
            transactionVersion: isIncomplete ? nil : Array(trVersionBytes),
            userVersion: userVersion
        )
    }

    // MARK: - Hashable & Equatable
    // Compiler-synthesized implementations

    // MARK: - Comparable

    /// Versionstamps are ordered lexicographically by their byte representation
    public static func < (lhs: Versionstamp, rhs: Versionstamp) -> Bool {
        let lhsVersion = lhs.transactionVersion ?? incompletePlaceholder
        let rhsVersion = rhs.transactionVersion ?? incompletePlaceholder
        if lhsVersion != rhsVersion {
            return lhsVersion.lexicographicallyPrecedes(rhsVersion)
        }
        return lhs.userVersion < rhs.userVersion
    }

    // MARK: - CustomStringConvertible

    public var description: String {
        if let tv = transactionVersion {
            let tvHex = tv.map { String(format: "%02x", $0) }.joined()
            return "Versionstamp(tr:\(tvHex), user:\(userVersion))"
        } else {
            return "Versionstamp(incomplete, user:\(userVersion))"
        }
    }
}
