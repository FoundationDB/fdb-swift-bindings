/*
 * FDBShutdownTests.swift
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

#if canImport(Darwin)
    import Darwin
#elseif canImport(Glibc)
    import Glibc
#endif
import Testing

@testable import FoundationDB

/// Tests of shutting down the FDB network.
///
/// FDB only allows the network to be started once per process, and the other tests keep it running, so these
/// tests run in exit tests: each one runs its body in a fresh child process, in which the network has not
/// been started yet. This suite deliberately does not use the `.fdb` trait, which would start the network.
@Suite("FDB network shutdown")
struct FDBShutdownTests {
    /// Uses the client in the way that the given scenario describes, then returns.
    ///
    /// The C client creates some of its objects lazily the first time that a kind of operation runs, and which ones
    /// depends on what the process did. Running different things first checks that stopping the network at exit
    /// works whichever of them was created.
    static func useClient(scenario: String) async throws {
        try await FDBClient.withDatabase(apiVersion: 710) { database in
            switch scenario {
            case "start":
                break
            case "read":
                try await database.withManualTransaction { transaction in
                    _ = try await transaction.getReadVersion()
                    _ = try await transaction.getValue(for: Array("swiftbindings_shutdown_key".utf8))
                }
            case "range":
                try await database.withManualTransaction { transaction in
                    _ = try await transaction.getRange(begin: "swiftbindings_shutdown_a", end: "swiftbindings_shutdown_b")
                }
            case "write":
                // Commits twice and leaves nothing behind.
                let key = Array("swiftbindings_shutdown_key".utf8)
                try await database.withTransaction { transaction in transaction.setValue([1], for: key) }
                try await database.withTransaction { transaction in transaction.clear(key: key) }
            default:
                preconditionFailure("Unknown scenario \(scenario)")
            }
        }
    }

    @Test("shutdown stops the network, is idempotent, and the network cannot be restarted")
    func shutdown() async {
        await #expect(processExitsWith: .success) {
            // Shutting down before anything has started is a no-op.
            try await FDBClient.shutdown()
            precondition(!FDBNetwork.isRunning())

            // The network is running, and works.
            try await FDBShutdownTests.useClient(scenario: "read")
            precondition(FDBNetwork.isRunning())

            // Concurrent shutdowns all return, and only one of them does the work.
            try await withThrowingTaskGroup(of: Void.self) { group in
                for _ in 0 ..< 8 {
                    group.addTask { try await FDBClient.shutdown() }
                }
                try await group.waitForAll()
            }
            precondition(!FDBNetwork.isRunning())

            // Shutting down again is a no-op.
            try await FDBClient.shutdown()

            // The network cannot be restarted, and trying to says so.
            do {
                try await FDBClient.withClient(apiVersion: 710) { _ in }
                preconditionFailure("The client should not start after being shut down")
            } catch let error as FDBError {
                precondition(error.code == FDBErrorCode.networkAlreadySetup.rawValue, "Unexpected error: \(error)")
            }
        }
    }

    // The tests below end the process normally, which runs the `atexit` handlers. A handler registered here,
    // before the network starts, runs after every handler that the network registers (handlers run in the reverse
    // order of registration). It checks that the network was stopped, and reports that in the exit code.
    private static func checkNetworkIsStoppedAtExit() {
        _ = atexit {
            _exit(FDBNetwork.isRunning() ? 43 : 42)
        }
    }

    @Test("the network is stopped automatically when the process exits after starting")
    func stoppedAtExitAfterStart() async {
        await #expect(processExitsWith: .exitCode(42)) {
            FDBShutdownTests.checkNetworkIsStoppedAtExit()
            try await FDBShutdownTests.useClient(scenario: "start")
        }
    }

    @Test("the network is stopped automatically when the process exits after reading")
    func stoppedAtExitAfterRead() async {
        await #expect(processExitsWith: .exitCode(42)) {
            FDBShutdownTests.checkNetworkIsStoppedAtExit()
            try await FDBShutdownTests.useClient(scenario: "read")
        }
    }

    @Test("the network is stopped automatically when the process exits after reading a range")
    func stoppedAtExitAfterRange() async {
        await #expect(processExitsWith: .exitCode(42)) {
            FDBShutdownTests.checkNetworkIsStoppedAtExit()
            try await FDBShutdownTests.useClient(scenario: "range")
        }
    }

    @Test("the network is stopped automatically when the process exits after writing")
    func stoppedAtExitAfterWrite() async {
        await #expect(processExitsWith: .exitCode(42)) {
            FDBShutdownTests.checkNetworkIsStoppedAtExit()
            try await FDBShutdownTests.useClient(scenario: "write")
        }
    }

    @Test("initialize rejects API versions below 520")
    func initializeRejectsOldAPIVersion() async {
        await #expect(processExitsWith: .exitCode(0)) {
            for version in [0, 300, 519] {
                let error = await #expect(throws: FDBError.self) {
                    try await FDBClient.withClient(apiVersion: version) { client in
                        // do nothing
                    }
                }
                FDBNetwork.shared.withLock {
                    #expect($0 == nil, "Network should not have been initialized")
                }
                #expect(error?.code == FDBErrorCode.apiVersionInvalid.rawValue)
            }
        }
    }
}
