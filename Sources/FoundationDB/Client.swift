/*
 * Client.swift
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

/// The main client interface for FoundationDB operations.
///
/// `FDBClient` provides the primary entry point for connecting to and interacting
/// with a FoundationDB cluster. It handles network initialization, database connections,
/// and global configuration settings.
///
/// ## Usage Example
/// ```swift
/// // Initialize the client
/// try await FDBClient.withClient(apiVersion: 710).withClient { client in
///   // Open a database connection
///   try await client.withDatabase { database in
///     // Run operations against the database
///   }
/// }
/// ```
///
/// Note that creating (and recreating) a database can be expensive. As the database object is
/// responsible for maintaining a connection pool to individual FDB servers as well as a cache
/// mapping ranges of FDB keys to their storage servers, recreating a database object for each
/// operation can be expensive. For that reason, it is recommended that the user create the
/// database pool during their application's initial start up and then run
// TODO: Remove hard-coded error codes.
public final class FDBClient: Sendable {
    let apiVersion: Int

    private init(apiVersion: Int) {
        self.apiVersion = apiVersion
    }

    /// Run an operation against a given FoundationDB database. This uses the given cluster file to establish a connection and creates
    /// a database handle. This is then given to the `operation` closure and the given operation is executed. At the conclusion
    /// of this closure's operation, the database will be destroyed. It is an error to allow the given database to escape the closure, and
    /// access after the closure's completion can lead to program crashes.
    ///
    /// The cluster file path should point to a file which contains an FDB cluster connection  string. If the `nil` cluster file path is
    /// provided, FoundationDB will search through the default set of locations as specified in the
    /// [cluster file documentation](https://apple.github.io/foundationdb/administration.html#cluster-files).
    /// See that documentation for more information on the format of that file.
    ///
    /// Note that each database connection can retain a fair amount of state that can be expensive to recreate. Therefore,
    /// most applications should create database connections at application start up and retain them until application shutdown.
    ///
    /// - Parameter clusterFilePath: Optional path to the cluster file. If nil, uses the default cluster file.
    /// - Parameter operation: Operation to run using an FDB database connected to by the given cluster file.
    /// - Returns: Whatever the `operation` returns.
    /// - Throws: ``FDBError`` if the database connection cannot be established or if the underlying operation throws.
    public func withDatabase<Result>(
        clusterFilePath: String? = nil,
        operation: (FDBDatabase) async throws -> sending Result
    ) async throws -> sending Result {
        var pointer: OpaquePointer?
        let error = fdb_create_database(clusterFilePath, &pointer)
        if error != 0 {
            throw FDBError(code: error)
        }

        guard let dbPointer = pointer else {
            throw FDBError(.internalError)
        }

        let db = FDBDatabase(database: dbPointer)
        defer {
            db.destroy()
        }

        return try await operation(db)
    }

    /// Run an operation with a FoundationDB client at the specified API version.
    ///
    /// The FDB API version controls the behavior and availability of certain API calls. The general contract is that any code written
    /// against an API version should be able to update its FDB client library version without making any changes as long
    /// as the API version is not modified. When updating the API version, consult the FoundationDB release notes for any breaking
    /// changes that are guarded by this value.
    ///
    /// This method must be called before performing any other FoundationDB operations. The first call starts the FDB network
    /// thread. FDB requires that the network be set up no more than once per process, so the network is not stopped when the
    /// closure completes. Instead, it keeps running until the process exits or ``shutdown()`` is called, whichever happens
    /// first (see ``shutdown()``). It is therefore fine to call this method any number of times.
    ///
    /// As a result of the network persisting across invocations of this function, note that:
    ///  * It is an error to call this function twice with different values for `apiVersion`. The first time, the client will be initialized
    ///    with the given version. The second time, this will fail with ``FDBError.apiVersionAlreadySet``.
    ///  * The `options` struct will only be consulted the first time this method is called. On subsequent calls, the options from the
    ///    original call be carried over instead.
    ///  * After ``shutdown()``, this method fails with ``FDBError.networkAlreadySetup``, as the network cannot be restarted.
    ///
    /// - Parameter apiVersion: The FoundationDB API version to use.
    /// - Parameter options: Any ``FDB.NetworkOption`` that should be set before network initialization.
    /// - Parameter operation: The operation to run using the given client.
    /// - Returns: Whatever the `operation` returns.
    /// - Throws: `FDBError` if initialization fails or any error that the underlying operation throws.
    public static func withClient<Result>(
        apiVersion: Int,
        options: NetworkOptions = NetworkOptions(),
        operation: (FDBClient) async throws -> sending Result
    ) async throws -> sending Result {
        try FDBNetwork.selectApiVersion(apiVersion: Int32(apiVersion), options: options)
        let client = FDBClient(apiVersion: apiVersion)
        return try await operation(client)
    }

    /// Stops the FoundationDB network thread, and waits for it to finish.
    ///
    /// Most applications do not need to call this: when the process exits (by calling `exit()` or returning from `main`), the network is stopped
    /// automatically, which the C client requires. Call this method to take control of when that happens instead, for example to
    /// make sure the client is stopped before releasing other resources, or to find out if stopping it failed.
    ///
    /// The network can only be started once per process, so this is final: after it returns, ``withClient(apiVersion:options:operation:)``
    /// and ``withDatabase(apiVersion:options:clusterFilePath:operation:)`` fail with ``FDBError.networkAlreadySetup``. Do not call this while
    /// anything is still using the client. Every ``FDBDatabase`` and ``FDBTransaction`` must be finished with (that is, the closures that were
    /// given them must have returned), as the operations that are still running afterwards fail instead of completing.
    ///
    /// Calling this is safe at any time and from any task. It does nothing if the network was never started or has already been stopped, and
    /// concurrent calls all return once the network has stopped.
    ///
    /// - Throws: ``FDBError`` if the network could not be stopped, in which case it is still running.
    public static func shutdown() async throws {
        try await FDBNetwork.shared.withLock { $0 }?.shutdown()
    }

    /// Convenience method to run an operation against a single database. This is equivalent to calling
    /// ``withClient(apiVersion:options:operation:)`` and then ``withDatabase(clusterFilePath:operation:)``
    /// with the equivalent arguments. This is useful if the client only needs to interact with a single FDB cluster (i.e., it
    /// only ever creates a single ``FDBDatabase``).
    ///
    /// - Parameter apiVersion: The FoundationDB API version to use.
    /// - Parameter options: Any ``FDB.NetworkOption`` that should be set before network initialization.
    /// - Parameter clusterFilePath: Optional path to the cluster file. If nil, uses the default cluster file.
    /// - Parameter operation: The operation to run using the database.
    /// - Returns: Whatever the `operation` returns.
    /// - Throws: ``FDBError`` if initialization or database creation fails or any error that the underlying operation throws.
    public static func withDatabase<Result>(
        apiVersion: Int,
        options: NetworkOptions = NetworkOptions(),
        clusterFilePath: String? = nil,
        operation: (FDBDatabase) async throws -> sending Result
    ) async throws -> sending Result {
        try await withClient(apiVersion: apiVersion, options: options) { client in
            try await client.withDatabase(clusterFilePath: clusterFilePath) { database in
                try await operation(database)
            }
        }
    }
}
