/*
 * FoundationDBTupleTests.swift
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

import Foundation
import Testing

@testable import FoundationDB

@Test("TupleNil encoding and decoding")
func testTupleNil() throws {
    let tupleNil = Tuple(TupleElement.null)
    let encoded = tupleNil.encode()
    #expect(encoded == [TupleTypeCode.null.rawValue], "TupleNil should encode to null type code")

    let decoded = try Tuple.decode(from:encoded)
    #expect(decoded == tupleNil, "Should decode back to original null tuple")
}

@Test("TupleString encoding and decoding")
func tupleString() throws {
    let testString = "Hello, World!"
    var encoded = FDB.Bytes()
    testString.encodeTuple(into: &encoded)
    #expect(testString.encodedTupleCount == encoded.count, "encodedTupleCount should match encoded length")

    #expect(encoded.first == TupleTypeCode.string.rawValue, "TupleString should start with string type code")
    #expect(encoded.last == 0x00, "TupleString should end with null terminator")

    var offset = 1
    let decoded = try String.decodeTuple(from: encoded, at: &offset, typeCode: encoded[0])
    #expect(decoded == testString, "Should decode back to original string")
    #expect(offset == encoded.count, "Offset should advance to end of encoded data")
}

@Test("TupleString with null bytes")
func tupleStringWithNulls() throws {
    let testString = "Hello\u{0}World"
    var encoded = FDB.Bytes()
    testString.encodeTuple(into: &encoded)
    #expect(testString.encodedTupleCount == encoded.count, "encodedTupleCount should match encoded length")

    #expect(encoded.contains(0x00), "Encoded string should contain null bytes")
    #expect(encoded.contains(0xFF), "Null bytes should be escaped with 0xFF")

    var offset = 1
    let decoded = try String.decodeTuple(from: encoded, at: &offset, typeCode: encoded[0])
    #expect(decoded == testString, "Should decode back to original string with nulls")
}

@Test("TupleBool encoding and decoding")
func tupleBool() throws {
    let testTrue = true
    let testFalse = false

    var encodedTrue = FDB.Bytes()
    testTrue.encodeTuple(into: &encodedTrue)
    #expect(testTrue.encodedTupleCount == encodedTrue.count, "encodedTupleCount should match encoded length")
    var encodedFalse = FDB.Bytes()
    testFalse.encodeTuple(into: &encodedFalse)
    #expect(testFalse.encodedTupleCount == encodedFalse.count, "encodedTupleCount should match encoded length")

    #expect(encodedTrue == [TupleTypeCode.boolTrue.rawValue], "true should encode to boolTrue type code")
    #expect(encodedFalse == [TupleTypeCode.boolFalse.rawValue], "false should encode to boolFalse type code")

    var offsetTrue = 1
    var offsetFalse = 1

    let decodedTrue = try Bool.decodeTuple(from: encodedTrue, at: &offsetTrue, typeCode: encodedTrue[0])
    let decodedFalse = try Bool.decodeTuple(from: encodedFalse, at: &offsetFalse, typeCode: encodedFalse[0])

    #expect(decodedTrue == true, "Should decode back to true")
    #expect(decodedFalse == false, "Should decode back to false")
}

@Test("TupleFloat encoding and decoding")
func tupleFloat() throws {
    let testFloat: Float = 3.14159
    var encoded = FDB.Bytes()
    testFloat.encodeTuple(into: &encoded)
    #expect(testFloat.encodedTupleCount == encoded.count, "encodedTupleCount should match encoded length")

    #expect(encoded.first == TupleTypeCode.float.rawValue, "Float should start with float type code")
    #expect(encoded.count == 5, "Float should be 5 bytes (1 type code + 4 data)")

    var offset = 1
    let decoded = try Float.decodeTuple(from: encoded, at: &offset, typeCode: encoded[0])
    #expect(decoded == testFloat, "Should decode back to original float")
    #expect(offset == encoded.count, "Offset should advance to end of encoded data")
}

@Test("TupleDouble encoding and decoding")
func tupleDouble() throws {
    let testDouble = 3.141592653589793
    var encoded = FDB.Bytes()
    testDouble.encodeTuple(into: &encoded)
    #expect(testDouble.encodedTupleCount == encoded.count, "encodedTupleCount should match encoded length")

    #expect(encoded.first == TupleTypeCode.double.rawValue, "Double should start with double type code")
    #expect(encoded.count == 9, "Double should be 9 bytes (1 type code + 8 data)")

    var offset = 1
    let decoded = try Double.decodeTuple(from: encoded, at: &offset, typeCode: encoded[0])
    #expect(decoded == testDouble, "Should decode back to original double")
    #expect(offset == encoded.count, "Offset should advance to end of encoded data")
}

@Test("Float tuple encoding orders negative before positive values")
func tupleFloatOrdering() {
    // Ascending by numeric value; -0.0 sorts immediately before +0.0.
    let ascending: [Float] = [
        -.infinity, -Float.greatestFiniteMagnitude, -1000.5, -1, -Float.leastNormalMagnitude,
        -Float.leastNonzeroMagnitude, -0.0, 0.0, Float.leastNonzeroMagnitude,
        Float.leastNormalMagnitude, 1, 1000.5, Float.greatestFiniteMagnitude, .infinity,
    ]
    let encoded = ascending.map { Tuple($0).encode() }

    for (lower, higher) in zip(encoded, encoded.dropFirst()) {
        #expect(lower.lexicographicallyPrecedes(higher), "\(lower) should sort before \(higher)")
    }
}

@Test("Double tuple encoding orders negative before positive values")
func tupleDoubleOrdering() {
    let ascending: [Double] = [
        -.infinity, -Double.greatestFiniteMagnitude, -1000.5, -1, -Double.leastNormalMagnitude,
        -Double.leastNonzeroMagnitude, -0.0, 0.0, Double.leastNonzeroMagnitude,
        Double.leastNormalMagnitude, 1, 1000.5, Double.greatestFiniteMagnitude, .infinity,
    ]
    let encoded = ascending.map { Tuple($0).encode() }

    for (lower, higher) in zip(encoded, encoded.dropFirst()) {
        #expect(lower.lexicographicallyPrecedes(higher), "\(lower) should sort before \(higher)")
    }
}

@Test("TupleUUID encoding and decoding")
func tupleUUID() throws {
    let testUUID = UUID()
    var encoded = FDB.Bytes()
    testUUID.encodeTuple(into: &encoded)
    #expect(testUUID.encodedTupleCount == encoded.count, "encodedTupleCount should match encoded length")

    #expect(encoded.first == TupleTypeCode.uuid.rawValue, "UUID should start with uuid type code")
    #expect(encoded.count == 17, "UUID should be 17 bytes (1 type code + 16 data)")

    var offset = 1
    let decoded = try UUID.decodeTuple(from: encoded, at: &offset, typeCode: encoded[0])
    #expect(decoded == testUUID, "Should decode back to original UUID")
    #expect(offset == encoded.count, "Offset should advance to end of encoded data")
}

@Test("TupleInt64 encoding and decoding - Zero")
func tupleInt64Zero() throws {
    let testInt: Int64 = 0
    var encoded = FDB.Bytes()
    testInt.encodeTuple(into: &encoded)
    #expect(testInt.encodedTupleCount == encoded.count, "encodedTupleCount should match encoded length")

    #expect(encoded == [TupleTypeCode.intZero.rawValue], "Zero should encode to intZero type code")

    var offset = 1
    let decoded = try Int64.decodeTuple(from: encoded, at: &offset, typeCode: encoded[0])
    #expect(decoded == testInt, "Should decode back to original zero")
    #expect(offset == encoded.count, "Offset should advance to end of encoded data")
}

@Test("TupleInt64 encoding and decoding - Small positive")
func tupleInt64SmallPositive() throws {
    let testInt: Int64 = 42
    var encoded = FDB.Bytes()
    testInt.encodeTuple(into: &encoded)
    #expect(testInt.encodedTupleCount == encoded.count, "encodedTupleCount should match encoded length")

    #expect(encoded.first == 0x15, "Small positive should use 0x15 type code (positiveInt1)")

    var offset = 1
    let decoded = try Int64.decodeTuple(from: encoded, at: &offset, typeCode: encoded[0])
    #expect(decoded == testInt, "Should decode back to original positive integer")
    #expect(offset == encoded.count, "Offset should advance to end of encoded data")
}

@Test("TupleInt64 encoding and decoding - Very small negative")
func tupleInt64VerySmallNegative() throws {
    let testInt: Int64 = -42
    var encoded = FDB.Bytes()
    testInt.encodeTuple(into: &encoded)
    #expect(testInt.encodedTupleCount == encoded.count, "encodedTupleCount should match encoded length")

    #expect(encoded.first == 0x13)

    var offset = 1
    let decoded = try Int64.decodeTuple(from: encoded, at: &offset, typeCode: encoded[0])
    #expect(decoded == testInt, "Should decode back to original positive integer")
    #expect(offset == encoded.count, "Offset should advance to end of encoded data")
}

@Test("TupleInt64 encoding and decoding - Large negative")
func tupleInt64LargeNegative() throws {
    let testInt: Int64 = -89_034_333_444
    var encoded = FDB.Bytes()
    testInt.encodeTuple(into: &encoded)
    #expect(testInt.encodedTupleCount == encoded.count, "encodedTupleCount should match encoded length")

    var offset = 1
    let decoded = try Int64.decodeTuple(from: encoded, at: &offset, typeCode: encoded[0])
    #expect(decoded == testInt, "Should decode back to original negative integer")
    #expect(offset == encoded.count, "Offset should advance to end of encoded data")
}

@Test("TupleInt64 encoding and decoding - Very Large negative")
func tupleInt64VeryLargeNegative() throws {
    let testInt: Int64 = -(1 << 55) - 34_897_432
    var encoded = FDB.Bytes()
    testInt.encodeTuple(into: &encoded)
    #expect(testInt.encodedTupleCount == encoded.count, "encodedTupleCount should match encoded length")

    var offset = 1
    let decoded = try Int64.decodeTuple(from: encoded, at: &offset, typeCode: encoded[0])
    #expect(decoded == testInt, "Should decode back to original negative integer")
    #expect(offset == encoded.count, "Offset should advance to end of encoded data")
}

@Test("TupleInt64 encoding and decoding - VeryVery Large negative")
func tupleInt64VeryLargeNegative2() throws {
    let testInt: Int64 = -(1 << 60) - 34_897_432
    var encoded = FDB.Bytes()
    testInt.encodeTuple(into: &encoded)
    #expect(testInt.encodedTupleCount == encoded.count, "encodedTupleCount should match encoded length")

    var offset = 1
    let decoded = try Int64.decodeTuple(from: encoded, at: &offset, typeCode: encoded[0])
    #expect(decoded == testInt, "Should decode back to original negative integer")
    #expect(offset == encoded.count, "Offset should advance to end of encoded data")
}

@Test("TupleInt64 encoding and decoding - Large values")
func tupleInt64LargeValues() throws {
    let largePositive = Int64.max
    let largeNegative = Int64.min + 1

    var encodedPos = FDB.Bytes()
    largePositive.encodeTuple(into: &encodedPos)
    #expect(largePositive.encodedTupleCount == encodedPos.count, "encodedTupleCount should match encoded length")
    var encodedNeg = FDB.Bytes()
    largeNegative.encodeTuple(into: &encodedNeg)
    #expect(largeNegative.encodedTupleCount == encodedNeg.count, "encodedTupleCount should match encoded length")

    var offsetPos = 1
    var offsetNeg = 1

    let decodedPos = try Int64.decodeTuple(from: encodedPos, at: &offsetPos, typeCode: encodedPos[0])
    let decodedNeg = try Int64.decodeTuple(from: encodedNeg, at: &offsetNeg, typeCode: encodedNeg[0])

    #expect(decodedPos == largePositive, "Should decode back to Int64.max")
    #expect(decodedNeg == largeNegative, "Should decode back to Int64.min")
}

@Test("TupleInt32 encoding and decoding")
func tupleInt32() throws {
    let testInt: Int32 = -2_034_333_444
    let testTuple = Tuple(testInt)
    let encoded = testTuple.encode()

    let decoded = try Tuple.decode(from: encoded)
    #expect(decoded == testTuple, "Should decode back to original tuple")
}

@Test("TupleInt encoding and decoding")
func tupleInt() throws {
    let testInt = 123_456
    let testTuple = Tuple(testInt)
    let encoded = testTuple.encode()

    let decoded = try Tuple.decode(from: encoded)
    #expect(decoded == testTuple, "Should decode back to original tuple")
}

@Test("TupleNested encoding and decoding")
func tupleNested() throws {
    let innerTuple = Tuple("hello", 42, true)
    let outerTuple = Tuple("outer", innerTuple, "end")

    let encoded = outerTuple.encode()
    let decoded = try Tuple.decode(from: encoded)

    #expect(decoded.count == 3, "Should have 3 elements")

    let decodedString1  = try String.fromTuple(element: decoded[0])
    #expect(decodedString1 == "outer", "First element should be 'outer'")

    let decodedNested = try Tuple.fromTuple(element: decoded[1])
    #expect(decodedNested.count == 3, "Nested tuple should have 3 elements")

    let decodedString2 = try String.fromTuple(element: decoded[2])
    #expect(decodedString2 == "end", "Third element should be 'end'")
}

@Test("Tuple with a zero integer")
func tupleWithZero() throws {
    let tuple = Tuple("hello", 0, "foo")

    let encoded = tuple.encode()
    let decoded = try Tuple.decode(from: encoded)

    #expect(decoded.count == 3, "Should have 3 elements")
    let decodedString1 = try decoded[0].convert(String.self)
    #expect(decodedString1 == "hello")

    let decodedInt = try decoded[1].convert(Int64.self)
    #expect(decodedInt == 0)

    let decodedString2 = try decoded[2, as: String.self]
    #expect(decodedString2 == "foo")
}

@Test("TupleNested deep nesting")
func tupleNestedDeep() throws {
    let level3 = Tuple("deep", 123)
    let level2 = Tuple("middle", level3)
    let level1 = Tuple("top", level2, "bottom")

    let encoded = level1.encode()
    let decoded = try Tuple.decode(from: encoded)

    #expect(decoded.count == 3, "Top level should have 3 elements")

    let topString = try String.fromTuple(element: decoded[0])
    #expect(topString == "top", "First element should be 'top'")

    let middleTuple = try Tuple.fromTuple(element: decoded[1])
    #expect(middleTuple.count == 2, "Middle tuple should have 2 elements")

    let bottomString = try String.fromTuple(element: decoded[2])
    #expect(bottomString == "bottom", "Third element should be 'bottom'")
}

@Test("TupleInt64 encoding and decoding - 1 million distributed integers")
func tupleInt64DistributedIntegers() throws {
    // Deterministic random number generator using LCG algorithm
    var seed: UInt64 = 12345
    func nextRandom() -> Int64 {
        // Generate full 64-bit value
        seed = seed &* 6_364_136_223_846_793_005 &+ 1_442_695_040_888_963_407
        return Int64(bitPattern: seed)
    }

    // Test 10000 integers
    var positive = 0
    var negative = 0
    for _ in 0 ..< 1_000_000 {
        let testInt = nextRandom()
        var encoded = FDB.Bytes()
        testInt.encodeTuple(into: &encoded)
        #expect(testInt.encodedTupleCount == encoded.count, "encodedTupleCount should match encoded length")

        if testInt > 0 {
            positive += 1
        } else if testInt < 0 {
            negative += 1
        }

        var offset = 1
        let decoded = try Int64.decodeTuple(from: encoded, at: &offset, typeCode: encoded[0])
        #expect(decoded == testInt, "Integer \(testInt) should encode and decode correctly")
        #expect(offset == encoded.count, "Offset should advance to end of encoded data")
    }

    print("tested with n_positives = \(positive), n_negatives = \(negative)")
}

@Test("Tuple equality - same values")
func tupleEquality() throws {
    let tuple1 = Tuple("hello", 42, true, 3.14)
    let tuple2 = Tuple("hello", 42, true, 3.14)

    #expect(tuple1 == tuple2, "Tuples with same values should be equal")
}

@Test("Tuple equality - different values")
func tupleInequality() throws {
    let tuple1 = Tuple("hello", 42, true)
    let tuple2 = Tuple("hello", 43, true)

    #expect(tuple1 != tuple2, "Tuples with different values should not be equal")
}

@Test("Tuple equality - different lengths")
func tupleInequalityDifferentLengths() throws {
    let tuple1 = Tuple("hello", 42)
    let tuple2 = Tuple("hello", 42, true)

    #expect(tuple1 != tuple2, "Tuples with different lengths should not be equal")
}

@Test("Tuple equality - nested tuples")
func tupleEqualityNested() throws {
    let inner1 = Tuple("nested", 123)
    let inner2 = Tuple("nested", 123)
    let tuple1 = Tuple("outer", inner1, "end")
    let tuple2 = Tuple("outer", inner2, "end")

    #expect(tuple1 == tuple2, "Tuples with equal nested tuples should be equal")
}

@Test("Tuple hashability - same values produce same hash")
func tupleHashabilitySameValues() throws {
    let tuple1 = Tuple("hello", 42, true, 3.14)
    let tuple2 = Tuple("hello", 42, true, 3.14)

    #expect(tuple1.hashValue == tuple2.hashValue, "Tuples with same values should have same hash")
}

@Test("Tuple hashability - can be used in Set")
func tupleHashabilitySet() throws {
    let tuple1 = Tuple("hello", 42)
    let tuple2 = Tuple("world", 99)
    let tuple3 = Tuple("hello", 42)  // duplicate of tuple1

    var set = Set<Tuple>()
    set.insert(tuple1)
    set.insert(tuple2)
    set.insert(tuple3)

    #expect(set.count == 2, "Set should contain only 2 unique tuples")
    #expect(set.contains(tuple1), "Set should contain tuple1")
    #expect(set.contains(tuple2), "Set should contain tuple2")
    #expect(set.contains(tuple3), "Set should contain tuple3 (same as tuple1)")
}

@Test("Tuple hashability - can be used as Dictionary key")
func tupleHashabilityDictionary() throws {
    let key1 = Tuple("user", 123)
    let key2 = Tuple("user", 456)
    let key3 = Tuple("user", 123)  // duplicate of key1

    var dict: [Tuple: String] = [:]
    dict[key1] = "Alice"
    dict[key2] = "Bob"
    dict[key3] = "Charlie"  // should overwrite key1

    #expect(dict.count == 2, "Dictionary should contain 2 entries")
    #expect(dict[key1] == "Charlie", "key1 value should be overwritten to 'Charlie'")
    #expect(dict[key2] == "Bob", "key2 value should be 'Bob'")
    #expect(dict[key3] == "Charlie", "key3 (same as key1) should retrieve 'Charlie'")
}

// MARK: - Edge Cases

@Test("Tuple equality - Float positive and negative zero are unequal")
func tupleFloatZeroInequality() throws {
    let tuple1 = Tuple(Float(0.0))
    let tuple2 = Tuple(Float(-0.0))

    // Note: These are unequal because they have different bit patterns
    // and encode to different bytes. This differs from Swift's Float equality
    // where 0.0 == -0.0 is true.
    #expect(tuple1 != tuple2, "Positive and negative zero have different encodings")

    // It is okay that they have the same hash.
    #expect(tuple1.hashValue == tuple2.hashValue, "Different values can still have the same hashes")
}

@Test("Tuple equality - Double positive and negative zero are unequal")
func tupleDoubleZeroInequality() throws {
    let tuple1 = Tuple(Double(0.0))
    let tuple2 = Tuple(Double(-0.0))

    #expect(tuple1 != tuple2, "Positive and negative zero have different encodings")
    #expect(tuple1.hashValue == tuple2.hashValue, "Different values can still have the same hashes")
}

@Test("Tuple equality - Float NaN values are equal")
func tupleFloatNaNEquality() throws {
    let tuple1 = Tuple(Float.nan)
    let tuple2 = Tuple(Float.nan)

    // Note: These are equal because they encode to the same bytes
    // (same bit pattern). This differs from Swift's Float equality
    // where Float.nan == Float.nan is false.
    #expect(tuple1 == tuple2, "NaN values with same bit pattern encode to same bytes")
    #expect(tuple1.hashValue == tuple2.hashValue, "Equal values must have same hash")
}

@Test("Tuple equality - Double NaN values are equal")
func tupleDoubleNaNEquality() throws {
    let tuple1 = Tuple(Double.nan)
    let tuple2 = Tuple(Double.nan)

    #expect(tuple1 == tuple2, "NaN values with same bit pattern encode to same bytes")
    #expect(tuple1.hashValue == tuple2.hashValue, "Equal values must have same hash")
}

@Test("Tuple equality - Float infinity values")
func tupleFloatInfinity() throws {
    let tuple1 = Tuple(Float.infinity)
    let tuple2 = Tuple(Float.infinity)
    let tuple3 = Tuple(-Float.infinity)

    #expect(tuple1 == tuple2, "Same infinity values should be equal")
    #expect(tuple1 != tuple3, "Positive and negative infinity should be unequal")
}

@Test("Tuple equality - Double infinity values")
func tupleDoubleInfinity() throws {
    let tuple1 = Tuple(Double.infinity)
    let tuple2 = Tuple(Double.infinity)
    let tuple3 = Tuple(-Double.infinity)

    #expect(tuple1 == tuple2, "Same infinity values should be equal")
    #expect(tuple1 != tuple3, "Positive and negative infinity should be unequal")
}

@Test("Tuple equality - empty tuples")
func tupleEmptyEquality() throws {
    let tuple1 = Tuple()
    let tuple2 = Tuple([])

    #expect(tuple1 == tuple2, "Empty tuples should be equal")
    #expect(tuple1.hashValue == tuple2.hashValue, "Empty tuples should have same hash")
    #expect(tuple1.count == 0, "Empty tuple should have count 0")
}

@Test("Tuple hashability - empty tuples in Set")
func tupleEmptySet() throws {
    let tuple1 = Tuple()
    let tuple2 = Tuple([])

    var set = Set<Tuple>()
    set.insert(tuple1)
    set.insert(tuple2)

    #expect(set.count == 1, "Empty tuples should be deduplicated in Set")
}

@Test("Tuple with nil values")
func tupleWithNil() throws {
    let tuple1 = Tuple(TupleElement.null, "hello", TupleElement.null)
    let tuple2 = Tuple(TupleElement.null, "hello", TupleElement.null)

    #expect(tuple1 == tuple2, "Tuples with nil values should be equal")
    #expect(tuple1.hashValue == tuple2.hashValue, "Tuples with nil values should have same hash")
    #expect(tuple1.count == 3, "Tuple should have 3 elements including nils")
}

@Test("Tuple equality - nil values in different positions are unequal")
func tupleNilPositions() throws {
    let tuple1 = Tuple(TupleElement.null, "hello")
    let tuple2 = Tuple("hello", TupleElement.null)

    #expect(tuple1 != tuple2, "Tuples with nils in different positions should be unequal")
}

@Test("Tuple to Swift Tuple")
func tupleToTuple() throws {
    typealias TupleType = (String, Int, String)

    let swiftTuple: TupleType = ("hello", 2, "foo")
    let tuple = Tuple(swiftTuple)

    let encoded = tuple.encode()
    let decodedTuple = try Tuple.decode(from: encoded, as: TupleType.self)
    #expect(decodedTuple == swiftTuple)

    let decodedTuple1a = try Tuple.decode(from: encoded, as: (String, Int, String).self)
    #expect(decodedTuple == decodedTuple1a)

    let encoded2 = Tuple.encode(swiftTuple)
    #expect(encoded == encoded2)

    let decodedTuple2: TupleType = try Tuple.decode(from: encoded)
    #expect(decodedTuple == decodedTuple2)

    let decodedTuple2a: (String, Int, String) = try Tuple.decode(from: encoded)
    #expect(decodedTuple2 == decodedTuple2a)

    let (s1, i2, s3) = try Tuple.decode<String, Int, String>(from: encoded)
    #expect(decodedTuple == (s1, i2, s3))
}

@Test("fromTuple throws wrongElementType and isConvertible is false for the wrong element case")
func tupleFromTupleWrongElementType() {
    let element = TupleElement.string("text")

    #expect(String.isConvertible(element: element))
    #expect(!Int64.isConvertible(element: element))
    #expect(throws: TupleError.self) { try Int64.fromTuple(element: element) }
    #expect(throws: TupleError.self) { try Tuple("text")[0, as: Int.self] }
    #expect(throws: TupleError.self) { try Tuple("text")[1, as: String.self] }
}

@Test("Int32 is not convertible from an out-of-range integer element")
func tupleInt32OutOfRange() {
    let element = TupleElement.int(Int64(Int32.max) + 1)

    #expect(!Int32.isConvertible(element: element))
    #expect(throws: TupleError.self) { try Int32.fromTuple(element: element) }
    #expect(Int.isConvertible(element: element))
}

@Test("Optional elements encode nil as null and decode back")
func tupleOptionalElements() throws {
    let swiftTuple: (String?, Int?, String?) = ("first", nil, nil)
    let tuple = Tuple(swiftTuple)
    #expect(tuple.elements == [.string("first"), .null, .null])

    let encoded = Tuple.encode(swiftTuple)
    #expect(encoded == tuple.encode())

    let (s1, i2, s3) = try Tuple.decode<String?, Int?, String?>(from: encoded)
    #expect(s1 == "first")
    #expect(i2 == nil)
    #expect(s3 == nil)

    // A present value is still decoded, and the wrong element case still throws.
    #expect(try Optional<Int>.fromTuple(element: .int(5)) == 5)
    #expect(!Optional<Int>.isConvertible(element: .string("x")))
    #expect(throws: TupleError.self) { try Optional<Int>.fromTuple(element: .string("x")) }
}

@Test("Decoding throws when the end is reached before the terminator")
func tupleDecodeUnterminated() throws {
    let unterminated: [FDB.Bytes] = [
        [TupleTypeCode.string.rawValue, 0x61],
        [TupleTypeCode.bytes.rawValue, 0x61],
        [TupleTypeCode.nested.rawValue, TupleTypeCode.string.rawValue, 0x61, 0x00],
    ]
    for encoded in unterminated {
        #expect(throws: TupleError.self) { try Tuple.decode(from: encoded) }
    }

    // Terminated forms still decode, including a terminator in the last byte.
    let tuple = Tuple("a", Tuple("b"), FDB.Bytes([0x00, 0x01]))
    #expect(try Tuple.decode(from: tuple.encode()) == tuple)
}

@Test("Int64 decoding throws when the integer does not fit")
func tupleInt64DecodeOutOfRange() throws {
    let tooLarge: [FDB.Bytes] = [
        // Positive 8-byte magnitude above Int64.max.
        [TupleTypeCode.intZero.rawValue + 8, 0x80, 0, 0, 0, 0, 0, 0, 0],
        // 9-byte integers in both directions.
        [TupleTypeCode.positiveIntEnd.rawValue, 0x09, 1, 0, 0, 0, 0, 0, 0, 0, 0],
        [TupleTypeCode.negativeIntStart.rawValue, 0x09, 1, 0, 0, 0, 0, 0, 0, 0, 0],
    ]
    for encoded in tooLarge {
        var offset = 1
        #expect(throws: TupleError.self) {
            try Int64.decodeTuple(from: encoded, at: &offset, typeCode: encoded[0])
        }
    }

    // The extremes that do fit still decode.
    for value in [Int64.max, Int64.min + 1] {
        let encoded = Tuple(value).encode()
        #expect(try Tuple.decode(from: encoded) == Tuple(value))
    }
}

@Test("Int64 8-byte negative encoding matches the tuple specification")
func tupleInt64EightByteNegative() throws {
    // Negative n-byte integers store value + (2^(8n) - 1), so 8-byte ones store value + 2^64 - 1.
    let cases: [(value: Int64, encoded: FDB.Bytes)] = [
        (Int64.min, [0x0C, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]),
        (Int64.min + 1, [0x0C, 0x80, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]),
        (-(Int64(1) << 56), [0x0C, 0xFE, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]),
    ]

    for (value, expected) in cases {
        var encoded = FDB.Bytes()
        value.encodeTuple(into: &encoded)
        #expect(encoded == expected, "encoding of \(value)")
        #expect(value.encodedTupleCount == encoded.count)

        var offset = 1
        #expect(try Int64.decodeTuple(from: encoded, at: &offset, typeCode: encoded[0]) == value)
        #expect(offset == encoded.count)
    }

    // Ordering is preserved across the 7-byte to 8-byte boundary and at the extremes.
    let ascending: [Int64] = [Int64.min, Int64.min + 1, -(Int64(1) << 56), -(Int64(1) << 56) + 1, -1, 0, 1, Int64.max]
    let encoded = ascending.map { Tuple($0).encode() }
    for (lower, higher) in zip(encoded, encoded.dropFirst()) {
        #expect(lower.lexicographicallyPrecedes(higher))
    }

    // Out-of-range stored values: 0x7FFF...FE would decode below Int64.min, and 0xFFFF...FF is zero.
    for bad: FDB.Bytes in [[0x0C, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFE],
                           [0x0C, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]] {
        var offset = 1
        #expect(throws: TupleError.self) {
            try Int64.decodeTuple(from: bad, at: &offset, typeCode: bad[0])
        }
    }
}

@Test("Tuple.convert throws when the element count does not match")
func tupleConvertWrongElementCount() throws {
    let tuple = Tuple("a", 1, "b")

    #expect(try tuple.convert((String, Int, String).self) == ("a", 1, "b"))
    #expect(throws: TupleError.self) { try tuple.convert((String, Int).self) }
    #expect(throws: TupleError.self) { try tuple.convert((String, Int, String, Int).self) }
    #expect(throws: TupleError.self) { try Tuple.decode(from: tuple.encode(), as: (String, Int).self) }
}

@Test("TupleElement ordering matches the unsigned byte order of its encoding")
func tupleElementOrderingMatchesEncoding() {
    let elements: [TupleElement] = [
        .null,
        .bytes([]), .bytes([0x00]), .bytes([0x00, 0x01]), .bytes([0x01]), .bytes([0xFF]),
        .string(""), .string("a"), .string("a\u{0}"), .string("ab"), .string("é"), .string("z"), .string("\u{1F600}"),
        .nested(Tuple()), .nested(Tuple(nil as Int?)), .nested(Tuple(1)), .nested(Tuple(1, "a")), .nested(Tuple(2)),
        .int(Int64.min), .int(Int64.min + 1), .int(-(Int64(1) << 56)), .int(-256), .int(-255), .int(-1),
        .int(0), .int(1), .int(255), .int(256), .int(Int64.max),
        .float(-.infinity), .float(-1.5), .float(-0.0), .float(0.0), .float(1.5), .float(.infinity), .float(.nan),
        .double(-.infinity), .double(-1.5), .double(-0.0), .double(0.0), .double(1.5), .double(.infinity), .double(.nan),
        .bool(false), .bool(true),
        .uuid(UUID(uuid: (0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1))),
        .uuid(UUID(uuid: (0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0))),
        .uuid(UUID(uuid: (0xFF, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0))),
        .versionstamp(Versionstamp(transactionVersion: [0, 0, 0, 0, 0, 0, 0, 0, 0, 1], userVersion: 5)),
        .versionstamp(Versionstamp(transactionVersion: [0, 0, 0, 0, 0, 0, 0, 0, 0, 1], userVersion: 6)),
        .versionstamp(Versionstamp(transactionVersion: [0, 0, 0, 0, 0, 0, 0, 0, 1, 0], userVersion: 0)),
        .versionstamp(Versionstamp.incomplete(userVersion: 0)),
    ]

    func encoded(_ element: TupleElement) -> FDB.Bytes {
        var bytes = FDB.Bytes()
        if case let .versionstamp(vs) = element {
            vs.encodeIncludingIncomplete(into: &bytes)
        } else {
            element.encode(into: &bytes)
        }
        return bytes
    }

    for lhs in elements {
        for rhs in elements {
            #expect(
                (lhs < rhs) == encoded(lhs).lexicographicallyPrecedes(encoded(rhs)),
                "\(lhs) < \(rhs)")
        }
    }
}
