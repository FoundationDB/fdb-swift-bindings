/*
 * VersionstampTests.swift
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
import Testing
@testable import FoundationDB

@Suite("Versionstamp Tests")
struct VersionstampTests {

    // MARK: - Basic Versionstamp Tests

    @Test("Versionstamp incomplete creation")
    func testIncompleteCreation() {
        let vs = Versionstamp.incomplete(userVersion: 0)

        #expect(!vs.isComplete)
        #expect(vs.userVersion == 0)

        let bytes = vs.toBytes()
        #expect(bytes.count == 12)
        #expect(bytes.prefix(10).allSatisfy { $0 == 0xFF })
    }

    @Test("Versionstamp incomplete with user version")
    func testIncompleteWithUserVersion() {
        let vs = Versionstamp.incomplete(userVersion: 42)

        #expect(!vs.isComplete)
        #expect(vs.userVersion == 42)

        let bytes = vs.toBytes()
        #expect(bytes.count == 12)
        #expect(bytes.prefix(10).allSatisfy { $0 == 0xFF })

        // User version is big-endian
        #expect(bytes[10] == 0x00)
        #expect(bytes[11] == 0x2A)  // 42 in hex
    }

    @Test("Versionstamp complete creation")
    func testCompleteCreation() {
        let trVersion: [UInt8] = [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A]
        let vs = Versionstamp(transactionVersion: trVersion, userVersion: 100)

        #expect(vs.isComplete)
        #expect(vs.userVersion == 100)

        let bytes = vs.toBytes()
        #expect(bytes.count == 12)
        #expect(Array(bytes.prefix(10)) == trVersion)
    }

    @Test("Versionstamp fromBytes incomplete")
    func testFromBytesIncomplete() throws {
        let bytes: FDB.Bytes = [
            0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,  // incomplete
            0x00, 0x10  // userVersion = 16
        ]

        let vs = try Versionstamp.fromBytes(bytes)

        #expect(!vs.isComplete)
        #expect(vs.userVersion == 16)
    }

    @Test("Versionstamp fromBytes complete")
    func testFromBytesComplete() throws {
        let bytes: FDB.Bytes = [
            0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A,  // complete
            0x00, 0x20  // userVersion = 32
        ]

        let vs = try Versionstamp.fromBytes(bytes)

        #expect(vs.isComplete)
        #expect(vs.userVersion == 32)
        #expect(vs.transactionVersion == [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A])
    }

    @Test("Versionstamp equality")
    func testEquality() {
        let vs1 = Versionstamp.incomplete(userVersion: 10)
        let vs2 = Versionstamp.incomplete(userVersion: 10)
        let vs3 = Versionstamp.incomplete(userVersion: 20)

        #expect(vs1 == vs2)
        #expect(vs1 != vs3)
    }

    @Test("Versionstamp hashable")
    func testHashable() {
        let vs1 = Versionstamp.incomplete(userVersion: 5)
        let vs2 = Versionstamp.incomplete(userVersion: 5)

        var set: Set<Versionstamp> = []
        set.insert(vs1)
        set.insert(vs2)

        #expect(set.count == 1)
    }

    @Test("Versionstamp description")
    func testDescription() {
        let incompleteVs = Versionstamp.incomplete(userVersion: 100)
        #expect(incompleteVs.description.contains("incomplete"))

        let trVersion: [UInt8] = [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A]
        let completeVs = Versionstamp(transactionVersion: trVersion, userVersion: 200)
        #expect(completeVs.description.contains("0102030405060708090a"))
    }

    // MARK: - TupleElement Tests

    @Test("Versionstamp encodeTuple")
    func testEncodeTuple() {
        let vs = Versionstamp(transactionVersion: [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A], userVersion: 0)
        var encoded = FDB.Bytes()
        vs.encodeTuple(into: &encoded)

        #expect(encoded.count == 13)  // 1 byte type code + 12 bytes versionstamp
        #expect(encoded[0] == 0x33)  // TupleTypeCode.versionstamp
        #expect(encoded.suffix(12) == vs.toBytes())
    }

    @Test("Versionstamp decodeTuple")
    func testDecodeTuple() throws {
        let vs = Versionstamp(transactionVersion: [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A], userVersion: 42)
        var encoded = FDB.Bytes()
        vs.encodeTuple(into: &encoded)

        var offset = 1  // Skip type code
        let decoded = try Versionstamp.decodeTuple(from: encoded, at: &offset, typeCode: encoded[0])

        #expect(decoded == vs)
        #expect(offset == 13)
    }

    @Test("Versionstamp encodeTuple rejects an incomplete versionstamp")
    func testEncodeTupleIncompleteIsFatal() async {
        await #expect(processExitsWith: .failure) {
            var encoded = FDB.Bytes()
            Versionstamp.incomplete(userVersion: 0).encodeTuple(into: &encoded)
        }
    }

    // MARK: - Tuple.encodeWithVersionstamp() Tests

    @Test("Tuple encodeWithVersionstamp basic")
    func testPackWithVersionstampBasic() throws {
        let vs = Versionstamp.incomplete(userVersion: 0)
        let tuple = Tuple("prefix", vs)

        let packed = try tuple.encodeWithVersionstamp()

        // Verify structure:
        // - String "prefix" encoded
        // - Versionstamp 0x33 + 12 bytes
        // - 4-byte offset (little-endian)
        #expect(packed.count > 13 + 4)

        // Last 4 bytes should be the offset
        #expect(packed.count >= 4, "Packed data must have at least 4 bytes for offset")
        let offsetBytes = Array(packed.suffix(4))
        #expect(offsetBytes.count == 4, "Offset must be exactly 4 bytes")

        let offset = offsetBytes.withUnsafeBytes { $0.load(as: UInt32.self).littleEndian }

        // Offset should point to the start of the 10-byte transaction version
        // (after type code 0x33)
        #expect(offset > 0)
        #expect(Int(offset) < packed.count - 4)
    }

    @Test("Tuple encodeWithVersionstamp finds versionstamp in nested tuple")
    func testPackWithVersionstampNested() throws {
        let vs = Versionstamp.incomplete(userVersion: 7)
        let tuple = Tuple([.string("a"), .nested(Tuple([.null, .nested(Tuple(vs))])), .string("z")])
        let prefix: FDB.Bytes = [0xAA]

        #expect(tuple.hasIncompleteVersionstamp())
        #expect(tuple.countIncompleteVersionstamps() == 1)

        let packed = try tuple.encodeWithVersionstamp(prefix: prefix)
        let key = Array(packed.dropLast(4))
        let offset = Int(Array(packed.suffix(4)).withUnsafeBytes { $0.load(as: UInt32.self).littleEndian })

        // The offset points at the placeholder, and the user version follows it.
        let expectedKey: FDB.Bytes = prefix + Tuple("a").encode()
            + [TupleTypeCode.nested.rawValue, 0x00, 0xFF, TupleTypeCode.nested.rawValue, TupleTypeCode.versionstamp.rawValue]
            + FDB.Bytes(repeating: 0xFF, count: 10) + [0x00, 0x07, 0x00, 0x00]
            + Tuple("z").encode()
        #expect(key == expectedKey)
        #expect(key[offset - 1] == TupleTypeCode.versionstamp.rawValue)
        #expect(Array(key[offset..<offset + 10]) == Array(repeating: 0xFF, count: 10))
    }

    @Test("Tuple with two incomplete versionstamps, one nested, throws")
    func testPackWithVersionstampNestedMultipleIncomplete() {
        let tuple = Tuple(Versionstamp.incomplete(userVersion: 0), Tuple(Versionstamp.incomplete(userVersion: 1)))

        #expect(tuple.countIncompleteVersionstamps() == 2)
        #expect(throws: TupleError.self) { try tuple.encodeWithVersionstamp() }
    }

    @Test("Tuple encodeWithVersionstamp with prefix")
    func testPackWithVersionstampWithPrefix() throws {
        let vs = Versionstamp.incomplete(userVersion: 0)
        let tuple = Tuple(vs)
        let prefix: FDB.Bytes = [0x01, 0x02, 0x03]

        let packed = try tuple.encodeWithVersionstamp(prefix: prefix)

        // Verify prefix is prepended
        #expect(Array(packed.prefix(3)) == prefix)

        // Last 4 bytes should be the offset
        #expect(packed.count >= 4, "Packed data must have at least 4 bytes for offset")
        let offsetBytes = Array(packed.suffix(4))
        #expect(offsetBytes.count == 4, "Offset must be exactly 4 bytes")

        let offset = offsetBytes.withUnsafeBytes { $0.load(as: UInt32.self).littleEndian }

        // Offset should account for prefix length
        #expect(offset == 3 + 1)  // prefix (3) + type code (1)
    }

    @Test("Tuple encodeWithVersionstamp no incomplete error")
    func testPackWithVersionstampNoIncomplete() {
        let trVersion: [UInt8] = [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A]
        let completeVs = Versionstamp(transactionVersion: trVersion, userVersion: 0)
        let tuple = Tuple("prefix", completeVs)

        #expect(throws: TupleError.self) { try tuple.encodeWithVersionstamp() }
    }

    @Test("Tuple encodeWithVersionstamp multiple incomplete error")
    func testPackWithVersionstampMultipleIncomplete() {
        let vs1 = Versionstamp.incomplete(userVersion: 0)
        let vs2 = Versionstamp.incomplete(userVersion: 1)
        let tuple = Tuple("prefix", vs1, vs2)

        #expect(throws: TupleError.self) { try tuple.encodeWithVersionstamp() }
    }

    @Test("Tuple hasIncompleteVersionstamp")
    func testHasIncompleteVersionstamp() {
        let incompleteVs = Versionstamp.incomplete(userVersion: 0)
        let tuple1 = Tuple("test", incompleteVs)
        #expect(tuple1.hasIncompleteVersionstamp())

        let trVersion: [UInt8] = [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A]
        let completeVs = Versionstamp(transactionVersion: trVersion, userVersion: 0)
        let tuple2 = Tuple("test", completeVs)
        #expect(!tuple2.hasIncompleteVersionstamp())

        let tuple3 = Tuple("test", "no versionstamp")
        #expect(!tuple3.hasIncompleteVersionstamp())
    }

    @Test("Tuple countIncompleteVersionstamps")
    func testCountIncompleteVersionstamps() {
        let vs1 = Versionstamp.incomplete(userVersion: 0)
        let vs2 = Versionstamp.incomplete(userVersion: 1)

        let tuple1 = Tuple(vs1)
        #expect(tuple1.countIncompleteVersionstamps() == 1)

        let tuple2 = Tuple(vs1, "middle", vs2)
        #expect(tuple2.countIncompleteVersionstamps() == 2)

        let tuple3 = Tuple("no versionstamp")
        #expect(tuple3.countIncompleteVersionstamps() == 0)
    }

    @Test("Tuple validateForVersionstamp")
    func testValidateForVersionstamp() throws {
        let vs = Versionstamp.incomplete(userVersion: 0)
        let tuple1 = Tuple(vs)
        try tuple1.validateForVersionstamp()  // Should not throw

        let tuple2 = Tuple("no versionstamp")
        #expect(throws: TupleError.self) { try tuple2.validateForVersionstamp() }

        let vs2 = Versionstamp.incomplete(userVersion: 1)
        let tuple3 = Tuple(vs, vs2)
        #expect(throws: TupleError.self) { try tuple3.validateForVersionstamp() }
    }

    // MARK: - Roundtrip Tests (Encode → Decode)

    @Test("Versionstamp roundtrip with complete versionstamp")
    func testVersionstampRoundtripComplete() throws {
        let original = Versionstamp(
            transactionVersion: [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A],
            userVersion: 42
        )
        let tuple = Tuple("prefix", original, "suffix")

        // Encode
        let encoded = tuple.encode()

        // Decode through Tuple.decode()
        let decoded = try Tuple.decode(from: encoded)

        #expect(decoded.count == 3)
        #expect(try String.fromTuple(element: decoded[0]) == "prefix")
        #expect(try Versionstamp.fromTuple(element: decoded[1]) == original)
        #expect(try String.fromTuple(element: decoded[2]) == "suffix")
    }

    @Test("Versionstamp roundtrip with incomplete versionstamp")
    func testVersionstampRoundtripIncomplete() throws {
        let original = Versionstamp.incomplete(userVersion: 123)
        let tuple = Tuple(original)

        // Encode without the trailing offset.
        let encoded = Array(try tuple.encodeWithVersionstamp().dropLast(4))

        // Decode
        let decoded = try Tuple.decode(from: encoded)

        #expect(decoded.count == 1)
        let decodedVS = try Versionstamp.fromTuple(element: decoded[0])
        #expect(decodedVS == original)
        #expect(decodedVS.isComplete == false)
        #expect(decodedVS.userVersion == 123)
    }

    @Test("Versionstamp roundtrip mixed tuple")
    func testVersionstampRoundtripMixed() throws {
        let vs = Versionstamp(
            transactionVersion: [0xFF, 0xEE, 0xDD, 0xCC, 0xBB, 0xAA, 0x99, 0x88, 0x77, 0x66],
            userVersion: 999
        )
        let tuple = Tuple(
            "string",
            Int64(12345),
            vs,
            true,
            [UInt8]([0x01, 0x02, 0x03])
        )

        let encoded = tuple.encode()
        let decoded = try Tuple.decode(from: encoded)

        #expect(decoded.count == 5)
        #expect(try String.fromTuple(element: decoded[0]) == "string")
        #expect(try Int64.fromTuple(element: decoded[1]) == 12345)
        #expect(try Versionstamp.fromTuple(element: decoded[2]) == vs)
        #expect(try Bool.fromTuple(element: decoded[3]) == true)
        #expect(try FDB.Bytes.fromTuple(element: decoded[4]) == [0x01, 0x02, 0x03])
    }

    @Test("Decode versionstamp with insufficient bytes throws error")
    func testDecodeVersionstampInsufficientBytes() {
        let encoded: FDB.Bytes = [
            TupleTypeCode.versionstamp.rawValue,
            0x01, 0x02, 0x03  // Need 12 bytes but only 3
        ]

        #expect(throws: TupleError.self) { try Tuple.decode(from: encoded) }
    }

    @Test("Multiple versionstamps roundtrip")
    func testMultipleVersionstampsRoundtrip() throws {
        let vs1 = Versionstamp(transactionVersion: [0x0A, 0x09, 0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01], userVersion: 1)
        let vs2 = Versionstamp(
            transactionVersion: [0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A],
            userVersion: 2
        )
        let tuple = Tuple(vs1, "middle", vs2)

        let encoded = tuple.encode()
        let decoded = try Tuple.decode(from: encoded)

        #expect(decoded.count == 3)
        #expect(try Versionstamp.fromTuple(element: decoded[0]) == vs1)
        #expect(try String.fromTuple(element: decoded[1]) == "middle")
        #expect(try Versionstamp.fromTuple(element: decoded[2]) == vs2)
    }

    @Test("Integration: Write and read versionstamped key", .fdb)
    func testIntegrationWriteReadVersionstampedKey() async throws {
        let database = FDBTestTrait.db!
        let prefix = Subspace(tuple: Tuple("test_prefix_vs_key"))

        let result = try await database.withTransaction { transaction in
            let range = prefix.range()
            transaction.clearRange(beginKey: range.begin, endKey: range.end)

            // Write versionstamped key
            let vsIncomplete = Versionstamp.incomplete(userVersion: 0)
            let tuple = Tuple(vsIncomplete, "blah")
            transaction.atomicOp(
                key: try prefix.encodeWithVersionstamp(tuple),
                param: [],
                mutationType: .setVersionstampedKey
            )
        }

        // Verify versionstamp was returned
        let vs = try #require(result.commitVersion.versionstamp, "Commit should have mutated the database")
        #expect(vs.count == 10)
        let vsCommit = Versionstamp(transactionVersion: vs)

        // Verify that matches the key that was written.
        try await database.withTransaction { readTransaction in
            let range = prefix.range()
            let keys = try await readTransaction.getRange(begin: range.begin, end: range.end)
            try #require(keys.count == 1, "range should contain exactly one key")
            let (prefixStr, vsComplete, suffix): (String, Versionstamp, String) = try Tuple.decode(from: keys[0].key)
            #expect(prefixStr == "test_prefix_vs_key")
            #expect(vsComplete == vsCommit, "versionstamp should match")
            #expect(suffix == "blah")
        }
    }

    @Test("Integration: Write and read versionstamped value", .fdb)
    func testIntegrationWriteReadVersionstampedValue() async throws {
        let database = FDBTestTrait.db!
        let prefix = Subspace(tuple: Tuple("test_prefix_vs_value"))

        let result = try await database.withTransaction { transaction in
            let range = prefix.range()
            transaction.clearRange(beginKey: range.begin, endKey: range.end)

            // Write versionstamped value
            let vsIncomplete = Versionstamp.incomplete(userVersion: 0)
            let tuple = Tuple("hello", vsIncomplete, 42)
            transaction.atomicOp(
                key: prefix.encode(Tuple("foo")),
                param: try tuple.encodeWithVersionstamp(),
                mutationType: .setVersionstampedValue
            )
        }

        // Verify versionstamp was returned
        let vs = try #require(result.commitVersion.versionstamp, "Commit should have mutated the database")
        #expect(vs.count == 10)
        let vsCommit = Versionstamp(transactionVersion: vs)

        // Verify that matches the key that was written.
        try await database.withTransaction { readTransaction in
            let range = prefix.range()
            let keys = try await readTransaction.getRange(begin: range.begin, end: range.end)
            try #require(keys.count == 1, "range should contain exactly one key")
            let (prefixStr, vsComplete, suffix): (String, Versionstamp, Int64) = try Tuple.decode(from: keys[0].value)
            #expect(prefixStr == "hello")
            #expect(vsComplete == vsCommit, "versionstamp should match")
            #expect(suffix == Int64(42))
        }
    }
}
