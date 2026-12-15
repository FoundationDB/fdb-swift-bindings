/*
 * Database.swift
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

/// A FoundationDB database connection.
///
/// `FDBDatabase` represents a connection to a FoundationDB database and implements
/// the `DatabaseProtocol` protocol. It provides transactions (see ``withManualTransaction(_:)`` and
/// ``withTransaction(_:)``) and is only valid within the closure passed to ``FDBClient/withDatabase(clusterFilePath:operation:)``,
/// which destroys the underlying database connection when the closure completes.
///
/// ## Usage Example
/// ```swift
/// try await FDBClient.withDatabase(apiVersion: 710) { database in
///     try await database.withTransaction { transaction in
///         transaction.setValue([UInt8]("world".utf8), for: [UInt8]("hello".utf8))
///     }
/// }
/// ```
public final class FDBDatabase: DatabaseProtocol, Destroyable {

    public typealias Transaction = FDBTransaction

    /// The underlying FoundationDB database pointer.
    private let database: SendablePointer

    /// Initializes a new database instance with the given database pointer.
    ///
    /// - Parameter database: The underlying FoundationDB database pointer.
    init(database: OpaquePointer) {
        self.database = SendablePointer(pointer: database)
    }

    func destroy() {
        fdb_database_destroy(database.pointer)
    }

    /// Creates a new transaction for database operations.
    ///
    /// Creates and returns a new transaction that can be used to perform
    /// read and write operations on the database.
    ///
    /// - Returns: A new transaction instance conforming to `TransactionProtocol`.
    /// - Throws: `FDBError` if the transaction cannot be created.
    private func createTransaction() throws -> FDBTransaction {
        var transaction: OpaquePointer?
        let error = fdb_database_create_transaction(database.pointer, &transaction)
        if error != 0 {
            throw FDBError(code: error)
        }

        guard let tr = transaction else {
            throw FDBError(.internalError)
        }

        return FDBTransaction(transaction: tr)
    }

    public func withManualTransaction<Result>(_ operation: nonisolated(nonsending) (FDBTransaction) async throws -> sending Result) async throws -> sending Result {
        let transaction = try createTransaction()
        defer {
            transaction.destroy()
        }
        return try await operation(transaction)
    }

    /// Sets a database option with a byte array value.
    ///
    /// - Parameters:
    ///   - value: The value for the option (optional).
    ///   - option: The database option to set.
    /// - Throws: `FDBError` if the option cannot be set.
    public func setOption(to value: FDB.Bytes? = nil, forOption option: FDB.DatabaseOption) throws {
        let error: Int32
        if let value = value {
            error = value.withUnsafeBytes { bytes in
                fdb_database_set_option(
                    database.pointer,
                    FDBDatabaseOption(option.rawValue),
                    bytes.bindMemory(to: UInt8.self).baseAddress,
                    Int32(value.count)
                )
            }
        } else {
            error = fdb_database_set_option(database.pointer, FDBDatabaseOption(option.rawValue), nil, 0)
        }

        if error != 0 {
            throw FDBError(code: error)
        }
    }

    /// Sets a database option with a string value.
    ///
    /// - Parameters:
    ///   - value: The string value for the option.
    ///   - option: The database option to set.
    /// - Throws: `FDBError` if the option cannot be set.
    public func setOption(to value: String, forOption option: FDB.DatabaseOption) throws {
        try setOption(to: Array(value.utf8), forOption: option)
    }

    /// Sets a database option with an integer value.
    ///
    /// - Parameters:
    ///   - value: The integer value for the option.
    ///   - option: The database option to set.
    /// - Throws: `FDBError` if the option cannot be set.
    public func setOption(to value: Int, forOption option: FDB.DatabaseOption) throws {
        var val = Int64(value).littleEndian
        try withUnsafeBytes(of: &val) { bytes in
            try setOption(to: Array(bytes), forOption: option)
        }
    }
}
