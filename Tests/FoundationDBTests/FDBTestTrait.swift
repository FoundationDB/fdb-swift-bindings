/*
 * FDBTestTrait.swift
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

import FoundationDB
import Testing

/// Test trait that populates the environment with a running FDB database. This ensures that the
/// task-local `db` property is set for the duration of the test. It will connect to the environments
/// default FDB database, so a cluster file must be available in a default locale.
struct FDBTestTrait: SuiteTrait, TestTrait, TestScoping {
    @TaskLocal static var db: FDBDatabase? = nil

    var isRecursive: Bool {
        false
    }

    func provideScope(for test: Test, testCase: Test.Case?, performing function: @concurrent @Sendable () async throws -> Void) async throws {
        try await runInDatabase {
            try await runInEmptyKeyspace(database: FDBTestTrait.db!, performing: function)
        }
    }

    private func runInDatabase(performing function: @concurrent @Sendable () async throws -> Void) async throws {
        // Run using the default cluster file. The network options must be non-empty so that every test run
        // exercises applying options during network initialization, which has to happen after the API
        // version is selected. This option only turns off periodic client statistics logging.
        var options = NetworkOptions()
        options.withOption(.disableClientStatisticsLogging)
        try await FDBClient.withDatabase(apiVersion: 710, options: options) { database in
            try await FDBTestTrait.$db.withValue(database) {
                try await function()
            }
        }
    }

    private func runInEmptyKeyspace(database: FDBDatabase, performing function: @concurrent @Sendable () async throws -> Void) async throws {
        // FIXME: This only clears out the subspace once.
        // We should have a separate (recursive) test trait that creates a unique subspace for each test and
        // manages clearing it out between runs. This blocks our ability to run tests in parallel.
        // See: https://github.com/FoundationDB/fdb-swift-bindings/issues/26
        try await database.withTransaction { transaction in
            // Clear all keys beginning with "test_"
            transaction.clearRange(beginKey: "test_", endKey: "test`")
        }
        try await function()
    }
}

extension Trait where Self == FDBTestTrait {
    static var fdb: Self { Self() }
}

/// Run a test within the context of a single FDB transaction. This uses the `FDBTestTrait` to grab a transaction and makes it
/// available via the task-local `tr` property for the duration of the test run. This is syntactic sugar to make running tests that
/// only operate within a single transaction easier to write.
struct TransactionTestTrait: TestTrait, TestScoping {
    @TaskLocal static var tr: FDBTransaction? = nil

    func provideScope(for test: Test, testCase: Test.Case?, performing function: @concurrent @Sendable () async throws -> Void) async throws {
        if let db = FDBTestTrait.db {
            // We are already running within a scope managed by the FDBTestTrait. Re-use the same database object.
            try await runInDatabase(db: db, performing: function)
        } else {
            // Create a fresh test trait scope and use it to populate things.
            try await FDBTestTrait().provideScope(for: test, testCase: testCase) {
                try await runInDatabase(db: FDBTestTrait.db!, performing: function)
            }
        }
    }

    private func runInDatabase(db: FDBDatabase, performing function: @concurrent @Sendable () async throws -> Void) async throws {
        try await db.withManualTransaction { transaction in
            try await TransactionTestTrait.$tr.withValue(transaction) {
                try await function()
            }
        }
    }
}

extension Trait where Self == TransactionTestTrait {
    static var transaction: Self { Self() }
}
