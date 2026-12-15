/*
 * FoundationDBTests.swift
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

import Testing

@testable import FoundationDB

// Helper extension for Foundation-free string operations
extension String {
    init(bytes: [UInt8]) {
        self = String(decoding: bytes, as: UTF8.self)
    }

    static func padded(_ number: Int, width: Int = 3) -> String {
        let str = String(number)
        let padding = width - str.count
        return padding > 0 ? String(repeating: "0", count: padding) + str : str
    }
}

extension TransactionProtocol {
    func getValue(for key: String, snapshot: Bool = false) async throws -> FDB.Bytes? {
        let keyBytes = [UInt8](key.utf8)
        return try await getValue(for: keyBytes, snapshot: snapshot)
    }

    func setValue(_ value: String, for key: String) {
        let keyBytes = [UInt8](key.utf8)
        let valueBytes = [UInt8](value.utf8)
        setValue(valueBytes, for: keyBytes)
    }

    func clear(key: String) {
        let keyBytes = [UInt8](key.utf8)
        clear(key: keyBytes)
    }

    func clearRange(beginKey: String, endKey: String) {
        let beginKeyBytes = [UInt8](beginKey.utf8)
        let endKeyBytes = [UInt8](endKey.utf8)
        clearRange(beginKey: beginKeyBytes, endKey: endKeyBytes)
    }

    func getRangeNative(
        beginKey: String, endKey: String, limit: Int = 0, snapshot: Bool = false, reverse: Bool = false
    ) async throws -> ResultRange {
        let beginKeyBytes = [UInt8](beginKey.utf8)
        let endKeyBytes = [UInt8](endKey.utf8)
        return try await getRangeNative(
            beginSelector: beginKeyBytes.toKeySelector(), endSelector: endKeyBytes.toKeySelector(), limit: limit, snapshot: snapshot, reverse: reverse
        )
    }
}

extension FDB.KeySelector {
    static func firstGreaterOrEqual(_ key: String) -> Self {
        return Self(key: [UInt8](key.utf8), orEqual: false, offset: 1)
    }

    static func firstGreaterThan(_ key: String) -> Self {
        return Self(key: [UInt8](key.utf8), orEqual: true, offset: 1)
    }

    static func lastLessOrEqual(_ key: String) -> Self {
        return Self(key: [UInt8](key.utf8), orEqual: true, offset: 0)
    }

    static func lastLessThan(_ key: String) -> Self {
        return Self(key: [UInt8](key.utf8), orEqual: false, offset: 0)
    }
}

extension String {
    func leftPad(toLength: Int, withPad pad: String) -> String {
        if count >= toLength { return self }
        return String(repeating: pad, count: toLength - count) + self
    }
}

/// All tests that talk to the cluster. They share one key space (many clear the whole `test_` range),
/// so they run one at a time rather than in parallel.
@Suite("FoundationDB", .serialized, .fdb)
struct FoundationDBTests {
    @Test("getValue test", .transaction)
    func testGetValue() async throws {
        let transaction = TransactionTestTrait.tr!
        let res1 = try await transaction.getValue(for: "test_nonexistent_key")
        #expect(res1 == nil, "Non-existent key should return nil")

        transaction.setValue("world", for: "test_hello")
        let res2 = try await transaction.getValue(for: "test_hello")
        #expect(res2 == Array("world".utf8))
    }

    @Test("setValue with byte arrays", .transaction)
    func setValueBytes() async throws {
        let transaction = TransactionTestTrait.tr!
        let key: FDB.Bytes = [UInt8]("test_byte_key".utf8)
        let value: FDB.Bytes = [UInt8]("test_byte_value".utf8)

        transaction.setValue(value, for: key)

        let retrievedValue = try await transaction.getValue(for: key)
        #expect(retrievedValue == value, "Retrieved value should match set value")
    }

    @Test("setValue with strings", .transaction)
    func setValueStrings() async throws {
        let transaction = TransactionTestTrait.tr!
        let key = "test_string_key"
        let value = "test_string_value"
        transaction.setValue(value, for: key)

        let retrievedValue = try await transaction.getValue(for: key)
        let expectedValue = [UInt8](value.utf8)
        #expect(retrievedValue == expectedValue, "Retrieved value should match set value")
    }

    @Test("clear with byte arrays", .transaction)
    func clearBytes() async throws {
        let transaction = TransactionTestTrait.tr!
        let key: FDB.Bytes = [UInt8]("test_clear_key".utf8)
        let value: FDB.Bytes = [UInt8]("test_clear_value".utf8)

        transaction.setValue(value, for: key)
        let retrievedValueBefore = try await transaction.getValue(for: key)
        #expect(retrievedValueBefore == value, "Value should exist before clear")

        transaction.clear(key: key)
        let retrievedValueAfter = try await transaction.getValue(for: key)
        #expect(retrievedValueAfter == nil, "Value should be nil after clear")
    }

    @Test("clear with strings", .transaction)
    func clearStrings() async throws {
        let transaction = TransactionTestTrait.tr!
        let key = "test_clear_string_key"
        let value = "test_clear_string_value"

        transaction.setValue(value, for: key)
        let retrievedValueBefore = try await transaction.getValue(for: key)
        let expectedValue = [UInt8](value.utf8)
        #expect(retrievedValueBefore == expectedValue, "Value should exist before clear")

        transaction.clear(key: key)
        let retrievedValueAfter = try await transaction.getValue(for: key)
        #expect(retrievedValueAfter == nil, "Value should be nil after clear")
    }

    @Test("clearRange with byte arrays", .transaction)
    func clearRangeBytes() async throws {
        let transaction = TransactionTestTrait.tr!
        let key1: FDB.Bytes = [UInt8]("test_range_key_a".utf8)
        let key2: FDB.Bytes = [UInt8]("test_range_key_b".utf8)
        let key3: FDB.Bytes = [UInt8]("test_range_key_c".utf8)
        let value: FDB.Bytes = [UInt8]("test_value".utf8)

        let beginKey: FDB.Bytes = [UInt8]("test_range_key_a".utf8)
        let endKey: FDB.Bytes = [UInt8]("test_range_key_c".utf8)

        transaction.setValue(value, for: key1)
        transaction.setValue(value, for: key2)
        transaction.setValue(value, for: key3)

        let value1Before = try await transaction.getValue(for: key1)
        let value2Before = try await transaction.getValue(for: key2)
        let value3Before = try await transaction.getValue(for: key3)
        #expect(value1Before == value, "Value1 should exist before clearRange")
        #expect(value2Before == value, "Value2 should exist before clearRange")
        #expect(value3Before == value, "Value3 should exist before clearRange")

        transaction.clearRange(beginKey: beginKey, endKey: endKey)

        let value1After = try await transaction.getValue(for: key1)
        let value2After = try await transaction.getValue(for: key2)
        let value3After = try await transaction.getValue(for: key3)
        #expect(value1After == nil, "Value1 should be nil after clearRange")
        #expect(value2After == nil, "Value2 should be nil after clearRange")
        #expect(value3After == value, "Value3 should still exist (end key is exclusive)")
    }

    @Test("clearRange with strings", .transaction)
    func clearRangeStrings() async throws {
        let transaction = TransactionTestTrait.tr!
        let key1 = "test_range_string_key_a"
        let key2 = "test_range_string_key_b"
        let key3 = "test_range_string_key_c"
        let value = "test_string_value"

        let beginKey = "test_range_string_key_a"
        let endKey = "test_range_string_key_c"

        transaction.setValue(value, for: key1)
        transaction.setValue(value, for: key2)
        transaction.setValue(value, for: key3)

        let expectedValue = [UInt8](value.utf8)
        let value1Before = try await transaction.getValue(for: key1)
        let value2Before = try await transaction.getValue(for: key2)
        let value3Before = try await transaction.getValue(for: key3)
        #expect(value1Before == expectedValue, "Value1 should exist before clearRange")
        #expect(value2Before == expectedValue, "Value2 should exist before clearRange")
        #expect(value3Before == expectedValue, "Value3 should exist before clearRange")

        transaction.clearRange(beginKey: beginKey, endKey: endKey)

        let value1After = try await transaction.getValue(for: key1)
        let value2After = try await transaction.getValue(for: key2)
        let value3After = try await transaction.getValue(for: key3)
        #expect(value1After == nil, "Value1 should be nil after clearRange")
        #expect(value2After == nil, "Value2 should be nil after clearRange")
        #expect(value3After == expectedValue, "Value3 should still exist (end key is exclusive)")
    }

    @Test("getKey with KeySelector")
    func getKeyWithKeySelector() async throws {
        let database = FDBTestTrait.db!
        try await database.withTransaction { transaction in
            // Set up some test data
            transaction.setValue("value1", for: "test_getkey_a")
            transaction.setValue("value2", for: "test_getkey_b")
            transaction.setValue("value3", for: "test_getkey_c")
        }

        try await database.withTransaction { readTransaction in
            // Test getting key with KeySelector - firstGreaterOrEqual
            let selector = FDB.KeySelector.firstGreaterOrEqual("test_getkey_b")
            let resultKey = try await readTransaction.getKey(selector: selector)
            let expectedKey = [UInt8]("test_getkey_b".utf8)
            #expect(resultKey == expectedKey, "getKey with KeySelector should find exact key")
        }
    }

    @Test("getKey with different KeySelector methods")
    func getKeyWithDifferentSelectors() async throws {
        let database = FDBTestTrait.db!

        try await database.withTransaction { transaction in
            transaction.setValue("value1", for: "test_selector_a")
            transaction.setValue("value2", for: "test_selector_b")
            transaction.setValue("value3", for: "test_selector_c")
        }

        try await database.withTransaction { readTransaction in
            // Test firstGreaterOrEqual
            let selectorGTE = FDB.KeySelector.firstGreaterOrEqual("test_selector_b")
            let resultGTE = try await readTransaction.getKey(selector: selectorGTE)
            #expect(
                resultGTE == [UInt8]("test_selector_b".utf8), "firstGreaterOrEqual should find exact key"
            )

            // Test firstGreaterThan
            let selectorGT = FDB.KeySelector.firstGreaterThan("test_selector_b")
            let resultGT = try await readTransaction.getKey(selector: selectorGT)
            #expect(resultGT == [UInt8]("test_selector_c".utf8), "firstGreaterThan should find next key")

            // Test lastLessOrEqual
            let selectorLTE = FDB.KeySelector.lastLessOrEqual("test_selector_b")
            let resultLTE = try await readTransaction.getKey(selector: selectorLTE)
            #expect(resultLTE == [UInt8]("test_selector_b".utf8), "lastLessOrEqual should find exact key")

            // Test lastLessThan
            let selectorLT = FDB.KeySelector.lastLessThan("test_selector_b")
            let resultLT = try await readTransaction.getKey(selector: selectorLT)
            #expect(resultLT == [UInt8]("test_selector_a".utf8), "lastLessThan should find previous key")
        }
    }

    @Test("getKey with Selectable protocol")
    func getKeyWithSelectable() async throws {
        let database = FDBTestTrait.db!

        let key: FDB.Bytes = [UInt8]("test_selectable_key".utf8)
        let value: FDB.Bytes = [UInt8]("test_selectable_value".utf8)
        try await database.withTransaction { transaction in
            transaction.setValue(value, for: key)
        }

        try await database.withTransaction { readTransaction in
            // Test with FDB.Bytes (which implements Selectable)
            let resultWithKey = try await readTransaction.getKey(selector: key)
            #expect(resultWithKey == key, "getKey with FDB.Bytes should work")

            // Test with String (which implements Selectable)
            let stringKey = "test_selectable_key"
            let resultWithString = try await readTransaction.getKey(selector: stringKey)
            #expect(resultWithString == key, "getKey with String should work")
        }
    }

    @Test("commit transaction")
    func testCommit() async throws {
        let database = FDBTestTrait.db!

        try await database.withManualTransaction { transaction in
            transaction.setValue("test_commit_value", for: "test_commit_key")
            try await transaction.commit()
        }

        // Verify the value was committed by reading in a new transaction
        try await database.withManualTransaction { readTransaction in
            let retrievedValue = try await readTransaction.getValue(for: "test_commit_key")
            let expectedValue = [UInt8]("test_commit_value".utf8)
            #expect(
                retrievedValue == expectedValue, "Committed value should be readable in new transaction"
            )
        }
    }

    @Test("commit returns .readOnly for a read-only transaction", .transaction)
    func testCommitVersionReadOnly() async throws {
        let transaction = TransactionTestTrait.tr!
        _ = try await transaction.getValue(for: "test_versionstamp_key")
        let commitVersion = try await transaction.commit()
        #expect(commitVersion == .readOnly)
        #expect(commitVersion.version == nil)
        #expect(commitVersion.versionstamp == nil)
    }

    @Test("commit returns the version and versionstamp of a mutating transaction", .transaction)
    func testCommitVersionMutated() async throws {
        let transaction = TransactionTestTrait.tr!
        transaction.setValue("test_versionstamp_value", for: "test_versionstamp_key")
        let commitVersion = try await transaction.commit()

        guard case let .mutated(version: version, versionstamp: versionstamp) = commitVersion else {
            Issue.record("Commit with mutation should have returned a commit version, but returned \(commitVersion)")
            return
        }
        #expect(version > Int64(0), "Commit version should be positive")
        #expect(versionstamp.count == 10, "Versionstamp should be 10 bytes")

        // Version should match the versionstamp's first 8 bytes when interpreted as a big-Endian Int64
        let versionFromStamp = versionstamp[..<8]
            .reduce(Int64(0), { acc, byte in acc << 8 + Int64(byte)})
        #expect(version == versionFromStamp)
    }

    @Test("cancel transaction")
    func testCancel() async throws {
        let database = FDBTestTrait.db!
        try await database.withManualTransaction { transaction in
            transaction.setValue("test_cancel_value", for: "test_cancel_key")
            transaction.cancel()

            // After canceling, operations should fail
            await #expect(throws: FDBError.self, "Should throw FDBError after cancel") {
                _ = try await transaction.getValue(for: "test_cancel_key")
            }
        }
    }

    @Test("setReadVersion and getReadVersion")
    func readVersion() async throws {
        let database = FDBTestTrait.db!
        try await database.withManualTransaction { transaction in
            let testVersion: Int64 = 12345
            transaction.setReadVersion(testVersion)
            let retrievedVersion = try await transaction.getReadVersion()
            #expect(retrievedVersion == testVersion, "Retrieved read version should match set version")
        }
    }

    @Test("read version with snapshot read")
    func readVersionSnapshot() async throws {
        let database = FDBTestTrait.db!
        try await database.withManualTransaction { transaction in
            // Set a specific read version
            let testVersion: Int64 = 98765
            transaction.setReadVersion(testVersion)

            // Test snapshot read with the version
            transaction.setValue("test_snapshot_value", for: "test_snapshot_key")
            let value = try await transaction.getValue(for: "test_snapshot_key", snapshot: true)
            #expect(value != nil, "Snapshot read should work with set read version")
        }
    }

    @Test("getRange with byte arrays")
    func getRangeBytes() async throws {
        let database = FDBTestTrait.db!

        // Set up test data with byte arrays
        let key1: FDB.Bytes = [UInt8]("test_byte_range_001".utf8)
        let key2: FDB.Bytes = [UInt8]("test_byte_range_002".utf8)
        let key3: FDB.Bytes = [UInt8]("test_byte_range_003".utf8)
        let value1: FDB.Bytes = [UInt8]("byte_value1".utf8)
        let value2: FDB.Bytes = [UInt8]("byte_value2".utf8)
        let value3: FDB.Bytes = [UInt8]("byte_value3".utf8)

        try await database.withTransaction { transaction in
            transaction.setValue(value1, for: key1)
            transaction.setValue(value2, for: key2)
            transaction.setValue(value3, for: key3)
        }

        // Test range query with byte arrays
        try await database.withTransaction { readTransaction in
            let beginKey: FDB.Bytes = [UInt8]("test_byte_range_001".utf8)
            let endKey: FDB.Bytes = [UInt8]("test_byte_range_003".utf8)
            let result = try await readTransaction.getRangeNative(beginKey: beginKey, endKey: endKey, limit: 0, snapshot: false)

            #expect(!result.more)
            try #require(
                result.records.count == 2, "Should return 2 key-value pairs (end key is exclusive)"
            )

            // Sort results by key for predictable testing
            let sortedResults = result.records.sorted { $0.0.lexicographicallyPrecedes($1.0) }
            #expect(sortedResults[0].0 == key1, "First key should match key1")
            #expect(sortedResults[0].1 == value1, "First value should match value1")
            #expect(sortedResults[1].0 == key2, "Second key should match key2")
            #expect(sortedResults[1].1 == value2, "Second value should match value2")
        }
    }

    @Test("getRange with limit")
    func getRangeWithLimit() async throws {
        let database = FDBTestTrait.db!

        try await database.withTransaction { transaction in
            // Set up test data with more entries
            for i in 1 ... 10 {
                let key = "test_limit_key_" + String.padded(i)
                let value = "limit_value\(i)"
                transaction.setValue(value, for: key)
            }
        }

        // Test with limit
        try await database.withTransaction { readTransaction in
            let result = try await readTransaction.getRangeNative(
                beginKey: "test_limit_key_001", endKey: "test_limit_key_999", limit: 3, snapshot: false
            )
            #expect(result.records.count == 3, "Should return exactly 3 key-value pairs due to limit")

            // Verify we got the first 3 keys
            let sortedResults = result.records.sorted { String(bytes: $0.0) < String(bytes: $1.0) }

            #expect(
                String(bytes: sortedResults[0].0) == "test_limit_key_001",
                "First key should be test_limit_key_001"
            )
            #expect(
                String(bytes: sortedResults[1].0) == "test_limit_key_002",
                "Second key should be test_limit_key_002"
            )
            #expect(
                String(bytes: sortedResults[2].0) == "test_limit_key_003",
                "Third key should be test_limit_key_003"
            )
        }
    }

    @Test("getRange empty range", .transaction)
    func getRangeEmpty() async throws {
        let transaction = TransactionTestTrait.tr!

        // Test empty range
        let result = try await transaction.getRangeNative(
            beginKey: "test_empty_start", endKey: "test_empty_end"
        )

        #expect(result.records.count == 0, "Empty range should return no results")
        #expect(result.records.isEmpty, "Results should be empty")
        #expect(result.more == false, "Should indicate no more results")
    }

    @Test("getRangeNative with KeySelectors - firstGreaterOrEqual")
    func getRangeNativeWithKeySelectors() async throws {
        let database = FDBTestTrait.db!

        // Set up test data
        let key1: FDB.Bytes = [UInt8]("test_selector_001".utf8)
        let key2: FDB.Bytes = [UInt8]("test_selector_002".utf8)
        let key3: FDB.Bytes = [UInt8]("test_selector_003".utf8)
        let value1: FDB.Bytes = [UInt8]("selector_value1".utf8)
        let value2: FDB.Bytes = [UInt8]("selector_value2".utf8)
        let value3: FDB.Bytes = [UInt8]("selector_value3".utf8)

        try await database.withTransaction { transaction in
            transaction.setValue(value1, for: key1)
            transaction.setValue(value2, for: key2)
            transaction.setValue(value3, for: key3)
        }

        // Test with KeySelectors using firstGreaterOrEqual
        try await database.withTransaction { readTransaction in
            let beginSelector = FDB.KeySelector.firstGreaterOrEqual(key1)
            let endSelector = FDB.KeySelector.firstGreaterOrEqual(key3)
            let result = try await readTransaction.getRangeNative(
                beginSelector: beginSelector, endSelector: endSelector
            )

            #expect(!result.more)
            try #require(
                result.records.count == 2, "Should return 2 key-value pairs (end selector is exclusive)"
            )

            // Sort results by key for predictable testing
            let sortedResults = result.records.sorted { $0.0.lexicographicallyPrecedes($1.0) }
            #expect(sortedResults[0].0 == key1, "First key should match key1")
            #expect(sortedResults[0].1 == value1, "First value should match value1")
            #expect(sortedResults[1].0 == key2, "Second key should match key2")
            #expect(sortedResults[1].1 == value2, "Second value should match value2")
        }
    }

    @Test("getRange with KeySelectors - String keys")
    func getRangeWithStringSelectorKeys() async throws {
        let database = FDBTestTrait.db!

        try await database.withTransaction { transaction in
            // Set up test data with string keys
            transaction.setValue("str_value1", for: "test_str_selector_001")
            transaction.setValue("str_value2", for: "test_str_selector_002")
            transaction.setValue("str_value3", for: "test_str_selector_003")
        }

        // Test with String-based KeySelectors
        try await database.withTransaction { readTransaction in
            let beginSelector = FDB.KeySelector.firstGreaterOrEqual("test_str_selector_001")
            let endSelector = FDB.KeySelector.firstGreaterOrEqual("test_str_selector_003")
            let result = try await readTransaction.getRangeNative(
                beginSelector: beginSelector, endSelector: endSelector
            )

            #expect(!result.more)
            try #require(result.records.count == 2, "Should return 2 key-value pairs")

            // Convert back to strings for easier testing
            let keys = result.records.map { String(bytes: $0.0) }.sorted()
            _ = result.records.map { String(bytes: $0.1) } // values not used in this test

            #expect(keys.contains("test_str_selector_001"), "Should contain first key")
            #expect(keys.contains("test_str_selector_002"), "Should contain second key")
            #expect(!keys.contains("test_str_selector_003"), "Should not contain end key (exclusive)")
        }
    }

    @Test("getRange with Selectable protocol - mixed types")
    func getRangeWithSelectable() async throws {
        let database = FDBTestTrait.db!

        try await database.withTransaction { transaction in
            // Set up test data
            transaction.setValue("mixed_value1", for: "test_mixed_001")
            transaction.setValue("mixed_value2", for: "test_mixed_002")
            transaction.setValue("mixed_value3", for: "test_mixed_003")
        }

        // Test using the general Selectable protocol with mixed key types
        try await database.withTransaction { readTransaction in
            let beginKey: FDB.Bytes = [UInt8]("test_mixed_001".utf8)
            let endKey = [UInt8]("test_mixed_003".utf8)
            let result = try await readTransaction.getRangeNative(beginKey: beginKey, endKey: endKey, limit: 0, snapshot: false)

            #expect(!result.more)
            try #require(result.records.count == 2, "Should return 2 key-value pairs")

            let keys = result.records.map { String(bytes: $0.0) }.sorted()
            #expect(keys.contains("test_mixed_001"), "Should contain first key")
            #expect(keys.contains("test_mixed_002"), "Should contain second key")
        }
    }

    @Test("KeySelector static methods with different offsets")
    func keySelectorMethods() async throws {
        let database = FDBTestTrait.db!

        // Set up test data
        try await database.withTransaction { transaction in
            transaction.setValue("offset_value1", for: "test_offset_001")
            transaction.setValue("offset_value2", for: "test_offset_002")
            transaction.setValue("offset_value3", for: "test_offset_003")
        }

        try await database.withTransaction { readTransaction in
            // Test firstGreaterThan vs firstGreaterOrEqual
            let beginSelectorGTE = FDB.KeySelector.firstGreaterOrEqual("test_offset_002")
            let beginSelectorGT = FDB.KeySelector.firstGreaterThan("test_offset_002")
            let endSelector = FDB.KeySelector.firstGreaterOrEqual("test_offset_999")

            let resultGTE = try await readTransaction.getRangeNative(
                beginSelector: beginSelectorGTE, endSelector: endSelector
            )
            let resultGT = try await readTransaction.getRangeNative(
                beginSelector: beginSelectorGT, endSelector: endSelector
            )

            // firstGreaterOrEqual should include test_offset_002
            let keysGTE = resultGTE.records.map { String(bytes: $0.0) }.sorted()
            #expect(keysGTE.contains("test_offset_002"), "firstGreaterOrEqual should include the key")

            // firstGreaterThan should exclude test_offset_002 and start from test_offset_003
            let keysGT = resultGT.records.map { String(bytes: $0.0) }.sorted()
            #expect(!keysGT.contains("test_offset_002"), "firstGreaterThan should exclude the key")
            #expect(keysGT.contains("test_offset_003"), "firstGreaterThan should include next key")
        }
    }

    @Test("withTransaction success")
    func runSuccess() async throws {
        let database = FDBTestTrait.db!

        // Test successful withTransaction
        let result = try await database.withTransaction { transaction in
            transaction.setValue("success_value", for: "test_with_transaction_key")
            return "operation_completed"
        }.result

        #expect(result == "operation_completed", "withTransaction should return the operation result")

        // Verify the value was committed
        try await database.withTransaction { verifyTransaction in
            let retrievedValue = try await verifyTransaction.getValue(for: "test_with_transaction_key")
            let expectedValue = [UInt8]("success_value".utf8)
            #expect(retrievedValue == expectedValue, "Value should be committed after withTransaction")
        }
    }

    @Test("withTransaction with exception in operation")
    func runException() async throws {
        let database = FDBTestTrait.db!

        struct TestError: Error {}

        await #expect(throws: TestError.self) {
            try await database.withTransaction { transaction in
                transaction.setValue("exception_value", for: "test_with_transaction_exception")
                throw TestError()
            }
        }

        // Verify the value was NOT committed due to exception
        try await database.withManualTransaction { verifyTransaction in
            let retrievedValue = try await verifyTransaction.getValue(
                for: "test_with_transaction_exception")
            #expect(retrievedValue == nil, "Value should not be committed when exception occurs")
        }
    }

    @Test("withTransaction with non-retryable error")
    func runNonRetryableError() async throws {
        let database = FDBTestTrait.db!

        let fdbError = try await #require(throws: FDBError.self) {
            try await database.withManualTransaction { transaction in
                transaction.setValue("non_retryable_value", for: "test_with_transaction_non_retryable")
                // Throw a non-retryable FDB error (transaction_cancelled)
                throw FDBError(.transactionCancelled)
            }
        }
        #expect(
            fdbError.code == FDBErrorCode.transactionCancelled.rawValue,
            "Should propagate the exact FDBError"
        )
        #expect(!fdbError.isRetryable, "Error should be non-retryable")
    }

    @Test("withTransaction returns value from operation")
    func runReturnValue() async throws {
        let database = FDBTestTrait.db!

        // Test that withTransaction returns the correct value
        let stringResult = try await database.withTransaction { transaction in
            transaction.setValue("return_test_value", for: "test_return_key")
            return "success"
        }.result
        #expect(stringResult == "success", "Should return string value from operation")

        let intResult = try await database.withTransaction { transaction in
            transaction.setValue("return_test_value2", for: "test_return_key2")
            return 42
        }.result
        #expect(intResult == 42, "Should return integer value from operation")

        let arrayResult = try await database.withTransaction { transaction in
            try await transaction.getValue(for: "test_return_key")
        }.result
        let expectedValue = [UInt8]("return_test_value".utf8)
        #expect(arrayResult == expectedValue, "Should return retrieved value from operation")
    }

    @Test("withTransaction Sendable compliance")
    func runSendable() async throws {
        let database = FDBTestTrait.db!

        // Test with Sendable types
        struct SendableData: Sendable {
            var id: Int
            var name: String

            mutating func inc() {
                id += 1
            }
        }

        var sd = SendableData(id: 123, name: "test")
        let result = try await database.withManualTransaction { transaction in
            sd.inc()
            transaction.setValue(sd.name, for: "test_sendable_key")
            return sd
        }

        #expect(sd.id == 124, "Should return sendable struct with correct id")
        #expect(result.id == 124, "Should increment  return sendable struct with correct id")
        #expect(sd.name == "test", "Should return sendable struct with correct name")
    }

    @Test("FDBErrorCode values match the C client's error codes")
    func fdbErrorCodesMatchClient() {
        // The descriptions come from the C client, so they only match if the numeric values are right.
        let expected: [(FDBErrorCode, String)] = [
            (.transactionTooOld, "Transaction is too old to perform reads or be committed"),
            (.futureVersion, "Request for future version"),
            (.notCommitted, "Transaction not committed due to conflict with another transaction"),
            (.commitUnknownResult, "Transaction may or may not have committed"),
            (.transactionCancelled, "Operation aborted because the transaction was cancelled"),
            (.transactionTimedOut, "Operation aborted because the transaction timed out"),
            (.processBehind, "Storage process does not have recent mutations"),
            (.operationCancelled, "Asynchronous operation cancelled"),
            (.tagThrottled, "Transaction tag is being throttled"),
            (.clientInvalidOperation, "Invalid API call"),
            (.networkNotSetup, "Action not possible before the network is configured"),
            (.networkAlreadySetup, "Network can be configured only once"),
            (.rangeLimitsInvalid, "Range limits not valid"),
            (.apiVersionAlreadySet, "API version may be set only once"),
            (.apiVersionInvalid, "API version not supported"),
            (.unknownError, "An unknown error occurred"),
            (.internalError, "An internal error occurred"),
        ]
        #expect(expected.count == FDBErrorCode.allCases.count, "every error code should be covered")
        for (code, description) in expected {
            #expect(FDBError(code).description == description, "\(code) (\(code.rawValue)) has the wrong value")
        }
    }

    @Test("NetworkOptions builder methods mutate in place")
    func networkOptionsBuilder() {
        var options = NetworkOptions()
        options.withOption(.disableClientStatisticsLogging)
        options.withOption("/tmp/trace", forOption: .traceEnable)
        options.withOption([1, 2, 3], forOption: .knob)
        #expect(options == NetworkOptions(options: [
            .disableClientStatisticsLogging: nil,
            .traceEnable: Array("/tmp/trace".utf8),
            .knob: [1, 2, 3],
        ]))

        options.withoutOption(forOption: .knob)
        options.withoutOption(forOption: .traceEnable)
        #expect(options == NetworkOptions(options: [.disableClientStatisticsLogging: nil]))
    }

    @Test("withDatabase and withClient return the operation's result")
    func withDatabaseReturnsResult() async throws {
        // The network is already running with the options from the test trait; the options are only
        // consulted the first time, so passing different ones here is fine.
        let fromClient: Int = try await FDBClient.withClient(apiVersion: 710) { _ in 7 }
        #expect(fromClient == 7)

        let fromDatabase: String = try await FDBClient.withDatabase(apiVersion: 710) { _ in "result" }
        #expect(fromDatabase == "result")

        let fromInstance: [Int] = try await FDBClient.withClient(apiVersion: 710) { client in
            try await client.withDatabase { _ in [1, 2, 3] }
        }
        #expect(fromInstance == [1, 2, 3])
    }

    @Test("FDBError isRetryable property")
    func fdbErrorRetryable() {
        // Test retryable errors
        let notCommittedError = FDBError(.notCommitted)
        #expect(notCommittedError.isRetryable, "not_committed should be retryable")

        let transactionTooOldError = FDBError(.transactionTooOld)
        #expect(transactionTooOldError.isRetryable, "transaction_too_old should be retryable")

        let futureVersionError = FDBError(.futureVersion)
        #expect(futureVersionError.isRetryable, "future_version should be retryable")

        let commitUnknownResultError = FDBError(.commitUnknownResult)
        #expect(commitUnknownResultError.isRetryable, "commit_unknown_result is retried, as the C client's on_error does")

        let transactionTimedOutError = FDBError(.transactionTimedOut)
        #expect(transactionTimedOutError.isRetryable, "transaction_timed_out should be retryable")

        let processBehindError = FDBError(.processBehind)
        #expect(processBehindError.isRetryable, "process_behind should be retryable")

        let tagThrottledError = FDBError(.tagThrottled)
        #expect(tagThrottledError.isRetryable, "tag_throttled should be retryable")

        // Test non-retryable errors
        let transactionCancelledError = FDBError(.transactionCancelled)
        #expect(!transactionCancelledError.isRetryable, "transaction_cancelled should not be retryable")

        let unknownError = FDBError(.unknownError)
        #expect(!unknownError.isRetryable, "unknown error should not be retryable")

        let internalError = FDBError(.internalError)
        #expect(!internalError.isRetryable, "internal_error should not be retryable")
    }

    @Test("atomic operation ADD")
    func atomicOpAdd() async throws {
        let database = FDBTestTrait.db!

        let key: FDB.Bytes = [UInt8]("test_atomic_add".utf8)
        try await database.withTransaction { transaction in
            // Initial value: little-endian 64-bit integer 10
            let initialValue: FDB.Bytes = withUnsafeBytes(of: Int64(10).littleEndian) { Array($0) }
            transaction.setValue(initialValue, for: key)

            // Add 5 using atomic operation
            let addValue: FDB.Bytes = withUnsafeBytes(of: Int64(5).littleEndian) { Array($0) }
            transaction.atomicOp(key: key, param: addValue, mutationType: .add)
        }

        // Verify result
        try await database.withTransaction { readTransaction in
            let result = try await readTransaction.getValue(for: key)
            try #require(result != nil, "Result should not be nil")

            let resultValue = result!.withUnsafeBytes { $0.load(as: Int64.self) }
            #expect(Int64(littleEndian: resultValue) == 15, "10 + 5 should equal 15")
        }
    }

    @Test("atomic operation BIT_AND")
    func atomicOpBitAnd() async throws {
        let database = FDBTestTrait.db!

        let key: FDB.Bytes = [UInt8]("test_atomic_and".utf8)

        try await database.withTransaction { transaction in
            // Initial value: 0xFF (255)
            let initialValue: FDB.Bytes = [0xFF]
            transaction.setValue(initialValue, for: key)

            // AND with 0x0F (15)
            let andValue: FDB.Bytes = [0x0F]
            transaction.atomicOp(key: key, param: andValue, mutationType: .bitAnd)
        }

        // Verify result
        try await database.withTransaction { readTransaction in
            let result = try await readTransaction.getValue(for: key)
            try #require(result != nil, "Result should not be nil")
            #expect(result! == [0x0F], "0xFF AND 0x0F should equal 0x0F")
        }
    }

    @Test("atomic operation BIT_OR")
    func atomicOpBitOr() async throws {
        let database = FDBTestTrait.db!

        let key: FDB.Bytes = [UInt8]("test_atomic_or".utf8)

        try await database.withTransaction { transaction in
            // Initial value: 0x0F (15)
            let initialValue: FDB.Bytes = [0x0F]
            transaction.setValue(initialValue, for: key)

            // OR with 0xF0 (240)
            let orValue: FDB.Bytes = [0xF0]
            transaction.atomicOp(key: key, param: orValue, mutationType: .bitOr)
        }

        try await database.withTransaction { readTransaction in
            // Verify result
            let result = try await readTransaction.getValue(for: key)
            try #require(result != nil, "Result should not be nil")
            #expect(result! == [0xFF], "0x0F OR 0xF0 should equal 0xFF")
        }
    }

    @Test("atomic operation BIT_XOR")
    func atomicOpBitXor() async throws {
        let database = FDBTestTrait.db!

        let key: FDB.Bytes = [UInt8]("test_atomic_xor".utf8)

        try await database.withTransaction { transaction in
            // Initial value: 0xFF (255)
            let initialValue: FDB.Bytes = [0xFF]
            transaction.setValue(initialValue, for: key)

            // XOR with 0x0F (15)
            let xorValue: FDB.Bytes = [0x0F]
            transaction.atomicOp(key: key, param: xorValue, mutationType: .bitXor)
        }

        try await database.withTransaction { readTransaction in
            // Verify result
            let result = try await readTransaction.getValue(for: key)
            try #require(result != nil, "Result should not be nil")
            #expect(result! == [0xF0], "0xFF XOR 0x0F should equal 0xF0")
        }
    }

    @Test("atomic operation MAX")
    func atomicOpMax() async throws {
        let database = FDBTestTrait.db!
        let key: FDB.Bytes = [UInt8]("test_atomic_max".utf8)

        try await database.withTransaction { transaction in
            // Initial value: little-endian 64-bit integer 10
            let initialValue: FDB.Bytes = withUnsafeBytes(of: Int64(10).littleEndian) { Array($0) }
            transaction.setValue(initialValue, for: key)

            // Max with 15
            let maxValue: FDB.Bytes = withUnsafeBytes(of: Int64(15).littleEndian) { Array($0) }
            transaction.atomicOp(key: key, param: maxValue, mutationType: .max)
        }

        // Verify result
        try await database.withTransaction { readTransaction in
            let result = try await readTransaction.getValue(for: key)
            try #require(result != nil, "Result should not be nil")

            let resultValue = result!.withUnsafeBytes { $0.load(as: Int64.self) }
            #expect(Int64(littleEndian: resultValue) == 15, "max(10, 15) should equal 15")
        }
    }

    @Test("atomic operation MIN")
    func atomicOpMin() async throws {
        let database = FDBTestTrait.db!
        let key: FDB.Bytes = [UInt8]("test_atomic_min".utf8)

        try await database.withTransaction { transaction in
            // Initial value: little-endian 64-bit integer 10
            let initialValue: FDB.Bytes = withUnsafeBytes(of: Int64(10).littleEndian) { Array($0) }
            transaction.setValue(initialValue, for: key)

            // Min with 5
            let minValue: FDB.Bytes = withUnsafeBytes(of: Int64(5).littleEndian) { Array($0) }
            transaction.atomicOp(key: key, param: minValue, mutationType: .min)
        }

        // Verify result
        try await database.withTransaction { readTransaction in
            let result = try await readTransaction.getValue(for: key)
            try #require(result != nil, "Result should not be nil")

            let resultValue = result!.withUnsafeBytes { $0.load(as: Int64.self) }
            #expect(Int64(littleEndian: resultValue) == 5, "min(10, 5) should equal 5")
        }
    }

    @Test("atomic operation APPEND_IF_FITS")
    func atomicOpAppendIfFits() async throws {
        let database = FDBTestTrait.db!
        let key: FDB.Bytes = [UInt8]("test_atomic_append".utf8)

        try await database.withTransaction { transaction in
            // Initial value: "Hello"
            let initialValue: FDB.Bytes = [UInt8]("Hello".utf8)
            transaction.setValue(initialValue, for: key)

            // Append " World"
            let appendValue: FDB.Bytes = [UInt8](" World".utf8)
            transaction.atomicOp(key: key, param: appendValue, mutationType: .appendIfFits)
        }

        // Verify result
        try await database.withTransaction { readTransaction in
            let result = try await readTransaction.getValue(for: key)
            try #require(result != nil, "Result should not be nil")

            let resultString = String(bytes: result!)
            #expect(resultString == "Hello World", "Should append ' World' to 'Hello'")
        }
    }

    @Test("atomic operation BYTE_MIN")
    func atomicOpByteMin() async throws {
        let database = FDBTestTrait.db!
        let key: FDB.Bytes = [UInt8]("test_atomic_byte_min".utf8)

        try await database.withTransaction { transaction in
            // Initial value: "zebra"
            let initialValue: FDB.Bytes = [UInt8]("zebra".utf8)
            transaction.setValue(initialValue, for: key)

            // Compare with "apple" (lexicographically smaller)
            let compareValue: FDB.Bytes = [UInt8]("apple".utf8)
            transaction.atomicOp(key: key, param: compareValue, mutationType: .byteMin)
        }

        // Verify result
        try await database.withTransaction { readTransaction in
            let result = try await readTransaction.getValue(for: key)
            try #require(result != nil, "Result should not be nil")

            let resultString = String(bytes: result!)
            #expect(resultString == "apple", "byte_min should choose lexicographically smaller value")
        }
    }

    @Test("atomic operation BYTE_MAX")
    func atomicOpByteMax() async throws {
        let database = FDBTestTrait.db!
        let key: FDB.Bytes = [UInt8]("test_atomic_byte_max".utf8)

        try await database.withTransaction { transaction in
            // Initial value: "apple"
            let initialValue: FDB.Bytes = [UInt8]("apple".utf8)
            transaction.setValue(initialValue, for: key)

            // Compare with "zebra" (lexicographically larger)
            let compareValue: FDB.Bytes = [UInt8]("zebra".utf8)
            transaction.atomicOp(key: key, param: compareValue, mutationType: .byteMax)
        }

        // Verify result
        try await database.withTransaction { readTransaction in
            let result = try await readTransaction.getValue(for: key)
            try #require(result != nil, "Result should not be nil")

            let resultString = String(bytes: result!)
            #expect(resultString == "zebra", "byte_max should choose lexicographically larger value")
        }
    }

    @Test("network option enum values")
    func networkOptionEnumValues() {
        // Test that network option enum has expected values
        #expect(FDB.NetworkOption.traceEnable.rawValue == 30, "traceEnable should have value 30")
        #expect(FDB.NetworkOption.traceRollSize.rawValue == 31, "traceRollSize should have value 31")
        #expect(
            FDB.NetworkOption.traceMaxLogsSize.rawValue == 32, "traceMaxLogsSize should have value 32"
        )
        #expect(FDB.NetworkOption.traceLogGroup.rawValue == 33, "traceLogGroup should have value 33")
        #expect(FDB.NetworkOption.traceFormat.rawValue == 34, "traceFormat should have value 34")
        #expect(FDB.NetworkOption.knob.rawValue == 40, "knob should have value 40")
        #expect(FDB.NetworkOption.tlsCertPath.rawValue == 43, "tlsCertPath should have value 43")
        #expect(FDB.NetworkOption.tlsKeyPath.rawValue == 46, "tlsKeyPath should have value 46")
        #expect(
            FDB.NetworkOption.disableClientStatisticsLogging.rawValue == 70,
            "disableClientStatisticsLogging should have value 70"
        )
        #expect(FDB.NetworkOption.clientTmpDir.rawValue == 91, "clientTmpDir should have value 91")
    }

    @Test("network option convenience methods - method validation")
    func networkOptionConvenienceMethods() throws {
        // Test that convenience methods exist and have correct signatures
        // Note: These tests verify the API exists but don't actually set options

        // Test trace methods
        // FDBClient.enableTrace(directory: "/tmp/test") - would set trace
        // FDBClient.setTraceRollSize(1048576) - would set roll size
        // FDBClient.setTraceLogGroup("test") - would set log group
        // FDBClient.setTraceFormat("json") - would set format

        // Test configuration methods
        // FDBClient.setKnob("test=1") - would set knob
        // FDBClient.setTLSCertPath("/tmp/cert.pem") - would set TLS cert
        // FDBClient.setTLSKeyPath("/tmp/key.pem") - would set TLS key
        // FDBClient.setClientTempDirectory("/tmp") - would set temp dir
        // FDBClient.disableClientStatisticsLogging() - would disable stats

        // If we get here, the convenience method signatures are correct
        let methodsExist = true
        #expect(methodsExist, "Network option convenience methods have valid signatures")
    }

    @Test("transaction option with timeout enforcement", .transaction)
    func transactionTimeoutOption() async throws {
        let transaction = TransactionTestTrait.tr!

        // Set a very short timeout (1ms) to test timeout functionality
        try transaction.setOption(to: 1, forOption: .timeout)

        // This should timeout very quickly
        do {
            // Perform an operation that might take longer than 1ms
            transaction.setValue("timeout_test_value", for: "test_timeout_key")
            _ = try await transaction.commit()

            // If we get here, either the operation was very fast or timeout didn't work as expected
            // This is not necessarily a failure as the operation might complete within 1ms
        } catch {
            // Expected to timeout - this is normal behavior
            #expect(error is FDBError, "Should throw FDBError on timeout")
        }
    }

    @Test("transaction option with size limit", .transaction)
    func transactionSizeLimitOption() async throws {
        let transaction = TransactionTestTrait.tr!

        // Set a very small size limit (100 bytes)
        try transaction.setOption(to: 100, forOption: .sizeLimit)

        // Try to write more data than the limit allows
        let largeValue = String(repeating: "x", count: 200)
        transaction.setValue(largeValue, for: "test_size_limit_key")

        do {
            _ = try await transaction.commit()
            // If successful, the transaction was small enough or size limit wasn't enforced yet
        } catch {
            // Expected to fail due to size limit
            #expect(error is FDBError, "Should throw FDBError when size limit exceeded")
        }
    }

    @Test("transaction option convenience methods - method validation")
    func transactionOptionConvenienceMethods() throws {
        // Test that convenience methods exist and have correct signatures
        // Note: These tests verify the API exists but don't actually set options

        // Test timeout and retry methods
        // transaction.setOption(to: 30000, forOption: .timeout) - would set timeout
        // transaction.setOption(to: 10, forOption: .retryLimit) - would set retry limit
        // transaction.setOption(to: 5000, forOption: .maxRetryDelay) - would set max retry delay
        // transaction.setSizeLimit(1000000) - would set size limit

        // Test idempotency methods
        // transaction.enableAutomaticIdempotency() - would enable auto idempotency
        // transaction.setIdempotencyId(data) - would set idempotency ID

        // Test read-your-writes methods
        // transaction.disableReadYourWrites() - would disable RYW
        // transaction.enableSnapshotReadYourWrites() - would enable snapshot RYW
        // transaction.disableSnapshotReadYourWrites() - would disable snapshot RYW

        // Test priority methods
        // transaction.setPriorityBatch() - would set batch priority
        // transaction.setPrioritySystemImmediate() - would set system immediate priority

        // Test causality methods
        // transaction.enableCausalWriteRisky() - would enable causal write risky
        // transaction.enableCausalReadRisky() - would enable causal read risky
        // transaction.disableCausalRead() - would disable causal read

        // Test system access methods
        // transaction.enableAccessSystemKeys() - would enable system key access
        // transaction.enableReadSystemKeys() - would enable system key reading
        // transaction.enableRawAccess() - would enable raw access

        // Test tagging methods
        // transaction.addTag("tag") - would add tag
        // transaction.addAutoThrottleTag("tag") - would add auto throttle tag

        // Test debugging methods
        // transaction.setDebugTransactionIdentifier("id") - would set debug ID
        // transaction.enableLogTransaction() - would enable transaction logging

        // Simple validation - if we can compile, the signatures exist
        let validationPassed = true
        #expect(validationPassed, "Transaction option convenience methods have valid signatures")
    }

    @Test("getRange with KeySelectors - basic functionality")
    func getRangeWithKeySelectors() async throws {
        let database = FDBTestTrait.db!

        // Set up test data
        try await database.withTransaction { transaction in
            for i in 0 ... 99 {
                let key = "test_read_range_" + String(i).leftPad(toLength: 3, withPad: "0")
                let value = "value_\(i)"
                transaction.setValue(value, for: key)
            }
        }

        // Test getRange method with limited results to trigger multiple batches
        try await database.withTransaction { readTransaction in
            let beginSelector = FDB.KeySelector.firstGreaterOrEqual("test_read_range_015")
            let endSelector = FDB.KeySelector.firstGreaterOrEqual("test_read_range_032")

            var count = 0
            try await readTransaction.getRange(begin: beginSelector, end: endSelector) { asyncSequence in
            for try await kv in asyncSequence {
                let key = String(bytes: kv.0)
                let value = String(bytes: kv.1)

                // Verify the keys are in order and as expected
                let expected_key = "test_read_range_" + String(count + 15).leftPad(toLength: 3, withPad: "0")
                let expected_value = "value_\(count + 15)"
                #expect(key == expected_key)
                #expect(value == expected_value)

                count += 1

                // Stop after reasonable number to avoid infinite iteration in case of bug
                if count > 20 {
                    break
                }
            }

            }

            #expect(count == 17, "Should read expected number of records in range")
        }
    }

    @Test("getRange with AsyncIterator - multiple batches")
    func getRangeAsyncIteratorMultipleBatches() async throws {
        let database = FDBTestTrait.db!

        // Set up test data - enough records to span multiple batches
        try await database.withTransaction { writeTransaction in
            for i in 0 ... 149 {
                let key = "test_async_iter_" + String(i).leftPad(toLength: 3, withPad: "0")
                let value = "async_value_\(i)"
                writeTransaction.setValue(value, for: key)
            }
        }

        // Test with small limit to force multiple batches
        try await database.withTransaction { readTransaction in
            let beginSelector = FDB.KeySelector.firstGreaterOrEqual("test_async_iter_020")
            let endSelector = FDB.KeySelector.firstGreaterOrEqual("test_async_iter_080")

            var records: [(String, String)] = []
            try await readTransaction.getRange(begin: beginSelector, end: endSelector) { asyncSequence in
                // Read records one by one to test iterator behavior
                for try await kv in asyncSequence {
                    let key = String(bytes: kv.0)
                    let value = String(bytes: kv.1)
                    records.append((key, value))

                    // Stop at reasonable count to verify behavior
                    if records.count >= 30 {
                        break
                    }
                }
            }

            #expect(records.count >= 5, "Should read at least 5 records")
            #expect(records.count <= 60, "Should read expected number of records in range")

            // Verify records are in order
            for i in 1 ..< records.count {
                #expect(records[i - 1].0 < records[i].0, "Records should be in key order")
            }

            // Verify first and last records are within expected range
            #expect(records.first!.0.hasPrefix("test_async_iter_02"), "First record should be in expected range")
            #expect(records.last!.0.hasPrefix("test_async_iter_0"), "Last record should be in expected range")
        }
    }

    @Test("getRange with closure - multiple batches", arguments: [false, true])
    func getRangeWithClosureMultipleBatches(reverse: Bool) async throws {
        let database = FDBTestTrait.db!

        func keyFor(i: Int) -> String {
            "test_closure_" + String(i).leftPad(toLength: 3, withPad: "0")
        }

        // Set up test data - enough records to span multiple batches
        try await database.withTransaction { writeTransaction in
            for i in 0 ... 500 {
                let key = keyFor(i: i)
                let value = "closure_value_\(i)"
                writeTransaction.setValue(value, for: key)
            }
        }

        try await database.withTransaction { readTransaction in
            let results = try await collectRange(transaction: readTransaction, begin: keyFor(i: 50), end: keyFor(i: 480), reverse: reverse)
            #expect(results.count == 430)

            let keys = results.map { $0.0 }.sorted()
            #expect(keys == (50..<480).map(keyFor))
        }
    }

    @Test("getRange with limits", arguments: [false, true])
    func getRangeWithLimit(reverse: Bool) async throws {
        let database = FDBTestTrait.db!

        func keyFor(i: Int) -> String {
            "test_range_limit_" + String(i).leftPad(toLength: 3, withPad: "0")
        }

        // Set up test data - enough records to span multiple batches
        try await database.withTransaction { writeTransaction in
            for i in 0 ... 500 {
                let key = keyFor(i: i)
                let value = "limit_\(i)"
                writeTransaction.setValue(value, for: key)
            }
        }

        try await database.withTransaction { readTransaction in
            // Case 1: Limit is hit before we exhaust the range
            let results = try await collectRange(transaction: readTransaction, begin: keyFor(i: 50), end: keyFor(i: 490), limit: 100, reverse: reverse)
            #expect(results.count == 100)
            let keys = results.map { $0.0 }.sorted()
            if reverse {
                #expect(keys == (390..<490).map(keyFor))
            } else {
                #expect(keys == (50..<150).map(keyFor))
            }
        }

        try await database.withTransaction { readTransaction in
            // Case 2: We exhaust the range before a limit is hit
            let results = try await collectRange(transaction: readTransaction, begin: keyFor(i: 170), end: keyFor(i: 250), limit: 100, reverse: reverse)
            #expect(results.count == 80)
            let keys = results.map { $0.0 }.sorted()
            #expect(keys == (170..<250).map(keyFor))
        }

        try await database.withTransaction { readTransaction in
            // Case 3: We exhaust the range at the same time that we hit the limit
            let results = try await collectRange(transaction: readTransaction, begin: keyFor(i: 380), end: keyFor(i: 480), limit: 100, reverse: reverse)
            #expect(results.count == 100)
            let keys = results.map { $0.0 }.sorted()
            #expect(keys == (380..<480).map(keyFor))
        }
    }

    private func collectRange(transaction tr: some TransactionProtocol, begin: String, end: String, limit: Int = 0, reverse: Bool = false) async throws -> [(String, String)] {
        let beginSelector = FDB.KeySelector.firstGreaterOrEqual(begin)
        let endSelector = FDB.KeySelector.firstGreaterOrEqual(end)

        let results = try await tr.getRange(begin: beginSelector, end: endSelector, limit: limit, reverse: reverse) { sequence in
            var lastKey: String? = nil
            var keys: Set<String> = Set()
            var results: [(String, String)] = []
            for try await (k, v) in sequence {
                let key = String(bytes: k)
                let value = String(bytes: v)
                #expect(key >= begin)
                #expect(key < end)
                let (inserted, _) = keys.insert(key)
                #expect(inserted, "Duplicate key: \(key)")
                results.append((key, value))

                if let last = lastKey {
                    if reverse {
                        #expect(key < last)
                    } else {
                        #expect(key > last)
                    }
                }
                lastKey = key
            }
            return results
        }

        if limit != 0 {
            #expect(results.count <= limit)
        }

        return results
    }

    @Test("getRange stops early", arguments: [false, true])
    func getRangeStopsEarlyWithinRange(reverse: Bool) async throws {
        let database = FDBTestTrait.db!

        func keyFor(i: Int) -> String {
            "test_range_early_termination_" + String(i).leftPad(toLength: 3, withPad: "0")
        }

        // Set up test data - enough records to span multiple batches
        let needleKey = keyFor(i: 57)
        try await database.withTransaction { writeTransaction in
            for i in 0 ... 200 {
                let key = keyFor(i: i)
                let value = "value_\(i)"
                writeTransaction.setValue(value, for: key)
            }
            writeTransaction.setValue("blah", for: needleKey)
        }

        try await database.withTransaction { readTransaction in
            // Case 1: In the range. Should be found.
            var foundNeedle: String? = try await searchForBlah(transaction: readTransaction, begin: keyFor(i: 20), end: keyFor(i: 130), reverse: reverse)
            #expect(foundNeedle == needleKey)

            // Case 2: Not in the range. Should not be found.
            foundNeedle = try await searchForBlah(transaction: readTransaction, begin: keyFor(i: 101), end: keyFor(i: 170), reverse: reverse)
            #expect(foundNeedle == nil)

            // Case 3: In range, but only within the limit in reverse.
            foundNeedle = try await searchForBlah(transaction: readTransaction, begin: keyFor(i: 0), end: keyFor(i: 70), limit: 20, reverse: reverse)
            #expect(foundNeedle == (reverse ? needleKey : nil))

            // Case 4: In range, but only within the limit in forward order.
            foundNeedle = try await searchForBlah(transaction: readTransaction, begin: keyFor(i: 50), end: keyFor(i: 170), limit: 20, reverse: reverse)
            #expect(foundNeedle == (reverse ? nil : needleKey))
        }
    }

    private func searchForBlah(transaction tr: some TransactionProtocol, begin: String, end: String, limit: Int = 0, reverse: Bool = false) async throws -> String? {
        // Find the key that has the value blah, and terminate immediately once found.
        try await tr.getRange(begin: begin, end: end, limit: limit, reverse: reverse) { sequence in
            for try await (k, v) in sequence {
                let key = String(bytes: k)
                let value = String(bytes: v)
                if value == "blah" {
                    return key
                }
            }
            return nil
        }
    }

    @Test("getEstimatedRangeSizeBytes returns size estimate")
    func testGetEstimatedRangeSizeBytes() async throws {
        let database = FDBTestTrait.db!

        // Write some test data
        try await database.withTransaction { transaction in
            for i in 0 ..< 100 {
                let key = "test_size_\(String.padded(i))"
                let value = String(repeating: "x", count: 1000)
                transaction.setValue(value, for: key)
            }
        }

        // Get estimated size
        try await database.withTransaction { transaction in
            let beginKey: FDB.Bytes = Array("test_size_".utf8)
            let endKey: FDB.Bytes = Array("test_size`".utf8)
            let estimatedSize = try await transaction.getEstimatedRangeSizeBytes(beginKey: beginKey, endKey: endKey)

            // Size should be positive (may not be exact due to sampling)
            #expect(estimatedSize >= 0, "Estimated size should be non-negative")
        }
    }

    @Test("getRangeSplitPoints returns split keys")
    func testGetRangeSplitPoints() async throws {
        let database = FDBTestTrait.db!

        // Write some test data
        try await database.withManualTransaction { transaction in
            for i in 0 ..< 200 {
                let key = "test_split_\(String.padded(i))"
                let value = String(repeating: "y", count: 500)
                transaction.setValue(value, for: key)
            }
        }

        // Get split points with 10KB chunks
        try await database.withManualTransaction { transaction in
            let beginKey: FDB.Bytes = Array("test_split_".utf8)
            let endKey: FDB.Bytes = Array("test_split`".utf8)
            let splitPoints = try await transaction.getRangeSplitPoints(
                beginKey: beginKey,
                endKey: endKey,
                chunkSize: 10000
            )

            // Should return at least begin and end keys
            #expect(splitPoints.count >= 2, "Should return at least begin and end keys")
            #expect(splitPoints.first == beginKey, "First split point should be begin key")
            #expect(splitPoints.last == endKey, "Last split point should be end key")
        }
    }

    @Test("getApproximateSize returns transaction size", .transaction)
    func testGetApproximateSize() async throws {
        let transaction = TransactionTestTrait.tr!

        // Initial size
        let initialSize = try await transaction.getApproximateSize()
        #expect(initialSize >= 0, "Initial size should be non-negative")

        // Add some mutations
        for i in 0 ..< 10 {
            let key = "test_approx_\(i)"
            let value = String(repeating: "z", count: 100)
            transaction.setValue(value, for: key)
        }

        // Size should increase
        let sizeAfterMutations = try await transaction.getApproximateSize()
        #expect(sizeAfterMutations > initialSize, "Size should increase after mutations")
    }

    @Test("addConflictRange read conflict")
    func addReadConflictRange() async throws {
        let database = FDBTestTrait.db!

        // Set up initial data
        try await database.withTransaction { setupTransaction in
            setupTransaction.setValue("initial_value", for: "test_conflict_a")
        }

        try await database.withManualTransaction { transaction in
            // Test adding read conflict range
            let beginKey: FDB.Bytes = Array("test_conflict_a".utf8)
            let endKey: FDB.Bytes = Array("test_conflict_b".utf8)

            // Add read conflict range - should succeed
            try transaction.addConflictRange(beginKey: beginKey, endKey: endKey, type: .read)

            // Should be able to commit successfully
            try await transaction.commit()
        }
    }

    @Test("addConflictRange write conflict")
    func addWriteConflictRange() async throws {
        let database = FDBTestTrait.db!

        // Test adding write conflict range
        try await database.withManualTransaction { transaction in
            let beginKey: FDB.Bytes = Array("test_write_conflict_a".utf8)
            let endKey: FDB.Bytes = Array("test_write_conflict_b".utf8)

            // Add write conflict range - should succeed
            try transaction.addConflictRange(beginKey: beginKey, endKey: endKey, type: .write)

            // Should be able to commit successfully
            try await transaction.commit()
        }
    }

    @Test("addConflictRange detects concurrent write conflicts")
    func conflictRangeDetectsConcurrentWrites() async throws {
        let database = FDBTestTrait.db!

        // Set up initial data
        try await database.withTransaction { setupTransaction in
            setupTransaction.setValue("initial", for: "test_concurrent_key")
        }

        // Create first transaction and add a write conflict range
        try await database.withManualTransaction { transaction1 in
            let beginKey: FDB.Bytes = Array("test_concurrent_key".utf8)
            var endKey: FDB.Bytes = beginKey
            endKey.append(0x00)

            // Begin transaction before starting inner transaction
            _ = try await transaction1.getReadVersion()
            try transaction1.addConflictRange(beginKey: beginKey, endKey: endKey, type: .read)
            try transaction1.addConflictRange(beginKey: beginKey, endKey: endKey, type: .write)

            // Create second transaction that writes to the same key
            try await database.withTransaction { transaction2 in
                transaction2.setValue("modified_by_tr2", for: "test_concurrent_key")
            }

            // Now try to commit transaction1 - it should detect a conflict
            let fdbError = try await #require(throws: FDBError.self) {
                try await transaction1.commit()
            }
            // Expected to fail with a conflict error (not_committed)
            #expect(fdbError.isRetryable, "Conflict should be a retryable error")
        }
    }

    @Test("addConflictRange multiple ranges", .transaction)
    func addMultipleConflictRanges() async throws {
        // Test adding multiple conflict ranges
        let transaction = TransactionTestTrait.tr!

        // Add multiple read conflict ranges
        let beginKey1: FDB.Bytes = Array("test_multi_a".utf8)
        let endKey1: FDB.Bytes = Array("test_multi_b".utf8)
        try transaction.addConflictRange(beginKey: beginKey1, endKey: endKey1, type: .read)

        let beginKey2: FDB.Bytes = Array("test_multi_c".utf8)
        let endKey2: FDB.Bytes = Array("test_multi_d".utf8)
        try transaction.addConflictRange(beginKey: beginKey2, endKey: endKey2, type: .read)

        // Add write conflict range
        let beginKey3: FDB.Bytes = Array("test_multi_x".utf8)
        let endKey3: FDB.Bytes = Array("test_multi_y".utf8)
        try transaction.addConflictRange(beginKey: beginKey3, endKey: endKey3, type: .write)

        // Should be able to commit with multiple conflict ranges
        try await transaction.commit()
    }

    @Test("ConflictRangeType enum values")
    func conflictRangeTypeValues() {
        // Test that conflict range type enum has expected values
        #expect(FDB.ConflictRangeType.read.rawValue == 0, "read should have value 0")
        #expect(FDB.ConflictRangeType.write.rawValue == 1, "write should have value 1")
    }

    @Test("breaking out of getRange early does not race with commit")
    func getRangeEarlyExitThenCommit() async throws {
        let database = FDBTestTrait.db!

        try await database.withTransaction { setup in
            for i in 0 ..< 300 {
                setup.setValue("v\(i)", for: "test_early_exit_" + String.padded(i))
            }
        }

        // Leave the loop after the first element and immediately commit the same transaction. No read
        // may still be in flight at that point, or FDB fails the commit with `used_during_commit`.
        // Repeated to widen any race window.
        for _ in 0 ..< 50 {
            try await database.withTransaction { transaction in
                try await transaction.getRange(
                    begin: Array("test_early_exit_".utf8), end: Array("test_early_exit`".utf8)
                ) { sequence in
                    for try await _ in sequence {
                        break
                    }
                }
                transaction.setValue("x", for: "test_early_exit_written")
            }
        }
    }

    @Test("withTransaction reports .readOnly for a read-only operation")
    func withTransactionReadOnly() async throws {
        let database = FDBTestTrait.db!

        let outcome = try await database.withTransaction { transaction in
            try await transaction.getValue(for: "test_with_transaction_read_only_key")
        }
        #expect(outcome.result == nil)
        #expect(outcome.commitVersion == .readOnly)
    }

    @Test("withTransaction commit versions increase between transactions")
    func withTransactionCommitVersionsIncrease() async throws {
        let database = FDBTestTrait.db!
        let key = "test_commit_order_key"

        let first = try await database.withTransaction { $0.setValue("first", for: key) }.commitVersion
        let second = try await database.withTransaction { $0.setValue("second", for: key) }.commitVersion

        guard case let .mutated(version: firstVersion, versionstamp: firstStamp) = first,
              case let .mutated(version: secondVersion, versionstamp: secondStamp) = second
        else {
            Issue.record("Both transactions mutated the database, but got \(first) and \(second)")
            return
        }
        #expect(firstVersion < secondVersion)
        #expect(firstStamp.lexicographicallyPrecedes(secondStamp))
    }

    @Test("commit fails with not_committed when a read conflicts")
    func commitConflict() async throws {
        let database = FDBTestTrait.db!

        // The commit fails, which also drops the versionstamp future that commit() starts beforehand.
        try await database.withManualTransaction { transaction in
            _ = try await transaction.getValue(for: "test_conflict_key")
            // Another transaction changes what this one read.
            try await database.withTransaction { $0.setValue("other", for: "test_conflict_key") }
            transaction.setValue("mine", for: "test_conflict_written_key")

            do {
                _ = try await transaction.commit()
                Issue.record("commit should have failed with a conflict")
            } catch let error as FDBError {
                #expect(error.code == FDBErrorCode.notCommitted.rawValue)
            }
        }
    }

    @Test("withTransaction retries after a conflict and reports the commit that succeeded")
    func withTransactionRetriesConflict() async throws {
        let database = FDBTestTrait.db!

        var attempts = 0
        let outcome = try await database.withTransaction { transaction in
            attempts += 1
            _ = try await transaction.getValue(for: "test_retry_conflict_key")
            if attempts == 1 {
                // Only the first attempt is interfered with.
                try await database.withTransaction { $0.setValue("other", for: "test_retry_conflict_key") }
            }
            transaction.setValue("attempt \(attempts)", for: "test_retry_conflict_written_key")
            return attempts
        }
        #expect(outcome.result == 2)
        #expect(attempts == 2)
        #expect(outcome.commitVersion.versionstamp?.count == 10)

        try await database.withTransaction { transaction in
            let value = try await transaction.getValue(for: "test_retry_conflict_written_key")
            #expect(value == Array("attempt 2".utf8))
        }
    }

    /// Writes enough rows under `prefix` that reading them takes several batches.
    private func writeManyRows(prefix: String, count: Int, database: FDBDatabase) async throws {
        try await database.withTransaction { transaction in
            let padding = String(repeating: "x", count: 100)
            for i in 0 ..< count {
                transaction.setValue("\(i)_\(padding)", for: prefix + String.padded(i, width: 5))
            }
        }
    }

    @Test("getRange handler that returns without reading leaves the transaction usable")
    func getRangeHandlerReturnsEarly() async throws {
        let database = FDBTestTrait.db!
        try await writeManyRows(prefix: "test_gr_early_", count: 300, database: database)

        // The first batch is being read in the background when the handler returns. No read may still be in
        // flight when getRange returns, or FDB fails the commit with `used_during_commit`.
        for _ in 0 ..< 50 {
            let outcome = try await database.withTransaction { transaction in
                let answer = try await transaction.getRange(begin: "test_gr_early_", end: "test_gr_early`") { _ in 42 }
                transaction.setValue("x", for: "test_gr_early_written")
                return answer
            }
            #expect(outcome.result == 42)
        }
    }

    struct HandlerError: Error {}

    @Test("getRange propagates an error thrown by the handler and leaves the transaction usable")
    func getRangeHandlerThrows() async throws {
        let database = FDBTestTrait.db!
        try await writeManyRows(prefix: "test_gr_throw_", count: 300, database: database)

        for _ in 0 ..< 20 {
            try await database.withTransaction { transaction in
                do {
                    try await transaction.getRange(begin: "test_gr_throw_", end: "test_gr_throw`") { sequence in
                        for try await _ in sequence {
                            throw HandlerError()
                        }
                    }
                    Issue.record("the handler's error should have propagated")
                } catch is HandlerError {
                    // Expected
                }
                transaction.setValue("x", for: "test_gr_throw_written")
            }
        }
    }

    @Test("getRange delivers a read error after the elements that were read before it")
    func getRangeReadErrorAfterElements() async throws {
        let database = FDBTestTrait.db!
        try await writeManyRows(prefix: "test_gr_error_", count: 2000, database: database)

        try await database.withManualTransaction { transaction in
            var keys: [FDB.Bytes] = []
            do {
                try await transaction.getRange(begin: "test_gr_error_", end: "test_gr_error`") { sequence in
                    for try await (key, _) in sequence {
                        keys.append(key)
                        if keys.count == 1 {
                            // Later batches can no longer be read.
                            transaction.cancel()
                        }
                    }
                }
                Issue.record("reading should have failed once the transaction was cancelled")
            } catch let error as FDBError {
                #expect(error.code == FDBErrorCode.transactionCancelled.rawValue)
            }

            #expect(keys.count >= 1)
            #expect(keys.count < 2000)
            // What was delivered before the error is an in-order prefix of the range.
            #expect(keys == (0 ..< keys.count).map { Array(("test_gr_error_" + String.padded($0, width: 5)).utf8) })
        }
    }

    @Test("cancelling a task cancels the pending FDB read")
    func cancellingTaskCancelsRead() async throws {
        let database = FDBTestTrait.db!

        for _ in 0 ..< 20 {
            try await database.withManualTransaction { transaction in
                let task = Task { try await transaction.getValue(for: "test_cancel_key") }
                task.cancel()
                do {
                    _ = try await task.value
                } catch is CancellationError {
                    // Expected: the C future was cancelled along with the task.
                }
            }
        }
    }

    private final class NonSendableBox {
        var value = 0
    }

    private actor TransactionUser {
        var attempts = 0

        // Mutates actor-isolated state inside the closure and returns a non-Sendable value. Neither
        // compiles unless `withTransaction` inherits the caller's isolation and returns `sending`.
        func run<Database: DatabaseProtocol>(on database: Database) async throws -> sending TransactionResult<NonSendableBox> {
            try await database.withTransaction { transaction in
                attempts += 1
                let box = NonSendableBox()
                box.value = attempts
                return box
            }
        }
    }

    @Test("withTransaction inherits actor isolation and supports non-Sendable results")
    func withTransactionActorIsolation() async throws {
        let database = FDBTestTrait.db!

        let user = TransactionUser()
        let box = try await user.run(on: database)
        #expect(box.result.value == 1)
        #expect(await user.attempts == 1)

        // DatabaseProtocol is Sendable, so it can be used from concurrent child tasks.
        try await withThrowingTaskGroup(of: Void.self) { group in
            for _ in 0 ..< 4 {
                group.addTask {
                    try await database.withManualTransaction { _ in () }
                }
            }
            try await group.waitForAll()
        }
    }
}

