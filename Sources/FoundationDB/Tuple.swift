/*
 * Tuple.swift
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

public struct TupleError: Error, Sendable, Hashable, CustomStringConvertible {
    // Private so that adding an error is not an API change.
    private enum Code: Sendable, Hashable {
        case invalidTupleElement
        case invalidEncoding
        case invalidDecoding(String)
        case unsupportedType
        case wrongElementType
        case wrongElementCount(expected: Int, actual: Int)
    }

    private let code: Code

    private init(_ code: Code) {
        self.code = code
    }

    public static let invalidTupleElement = TupleError(.invalidTupleElement)
    public static let invalidEncoding = TupleError(.invalidEncoding)
    public static func invalidDecoding(_ message: String) -> TupleError {
        TupleError(.invalidDecoding(message))
    }
    public static let unsupportedType = TupleError(.unsupportedType)
    public static let wrongElementType = TupleError(.wrongElementType)
    public static func wrongElementCount(expected: Int, actual: Int) -> TupleError {
        TupleError(.wrongElementCount(expected: expected, actual: actual))
    }

    public var description: String {
        switch code {
        case .invalidTupleElement:
            return "Invalid tuple element"
        case .invalidEncoding:
            return "Invalid tuple encoding"
        case let .invalidDecoding(message):
            return "Invalid tuple decoding: \(message)"
        case .unsupportedType:
            return "Unsupported tuple element type"
        case .wrongElementType:
            return "Tuple element is not of the requested type"
        case let .wrongElementCount(expected, actual):
            return "Expected \(expected) tuple elements but found \(actual)"
        }
    }
}

// MARK: Elements

enum TupleTypeCode: UInt8, CaseIterable {
    case null = 0x00
    case bytes = 0x01
    case string = 0x02
    case nested = 0x05
    case negativeIntStart = 0x0B
    case intZero = 0x14
    case positiveIntEnd = 0x1D
    case float = 0x20
    case double = 0x21
    case boolFalse = 0x26
    case boolTrue = 0x27
    case uuid = 0x30
    case versionstamp = 0x33
}

/// ## Equality and Hashing
///
/// Tuple equality is based on the encoded byte representation of each element, which matches
/// FoundationDB's tuple comparison semantics. This differs from Swift's native equality for
/// floating-point values in the following ways:
///
/// - **Positive and negative zero**: `Tuple(0.0)` and `Tuple(-0.0)` are **not equal** because
///   they have different bit patterns and encode to different bytes. This differs from Swift,
///   where `0.0 == -0.0` is `true`.
///
/// - **NaN values**: `Tuple(Float.nan)` and `Tuple(Float.nan)` **are equal** if they have the
///   same bit pattern, because they encode to the same bytes. This differs from Swift, where
///   `Float.nan == Float.nan` is `false`.
///
/// These semantic differences ensure consistency with FoundationDB's tuple ordering and are
/// important when using tuples as dictionary keys or in sets.

@nonexhaustive
public enum TupleElement: Sendable, Hashable, Equatable, Comparable {
    case null
    case bytes(FDB.Bytes)
    case string(String)
    case nested(Tuple)
    case int(Int64)
    case float(Float)
    case double(Double)
    case bool(Bool)
    case uuid(UUID)
    case versionstamp(Versionstamp)

    var encodedCount: Int {
        switch self {
        case .null:
            return 1
        case let .bytes(b):
            return b.encodedTupleCount
        case let .string(s):
            return s.encodedTupleCount
        case let .nested(t):
            return t.encodedTupleCount
        case let .int(i):
            return i.encodedTupleCount
        case let .float(f):
            return f.encodedTupleCount
        case let .double(d):
            return d.encodedTupleCount
        case let .bool(b):
            return b.encodedTupleCount
        case let .uuid(u):
            return u.encodedTupleCount
        case let .versionstamp(v):
            return v.encodedTupleCount
        }
    }

    func encode(into encoded: inout FDB.Bytes) {
        switch self {
        case .null:
            encoded.append(TupleTypeCode.null.rawValue)
        case let .bytes(b):
            b.encodeTuple(into: &encoded)
        case let .string(s):
            s.encodeTuple(into: &encoded)
        case let .nested(t):
            t.encodeTuple(into: &encoded)
        case let .int(i):
            i.encodeTuple(into: &encoded)
        case let .float(f):
            f.encodeTuple(into: &encoded)
        case let .double(d):
            d.encodeTuple(into: &encoded)
        case let .bool(b):
            b.encodeTuple(into: &encoded)
        case let .uuid(u):
            u.encodeTuple(into: &encoded)
        case let .versionstamp(v):
            v.encodeTuple(into: &encoded)
        }
    }

    public static func == (lhs: TupleElement, rhs: TupleElement) -> Bool {
        switch lhs {
        case .null:
            switch rhs {
            case .null:
                return true
            default:
                return false
            }
        case let .bytes(bl):
            switch rhs {
            case let .bytes(br):
                return bl == br
            default:
                return false
            }
        case let .string(sl):
            switch rhs {
            case let .string(sr):
                return sl.utf8.elementsEqual(sr.utf8)
            default:
                return false
            }
        case let .nested(tl):
            switch rhs {
            case let .nested(tr):
                return tl == tr
            default:
                return false
            }
        case let .int(il):
            switch rhs {
            case let .int(ir):
                return il == ir
            default:
                return false
            }
        case let .float(fl):
            switch rhs {
            case let .float(fr):
                return fl.bitPattern == fr.bitPattern
            default:
                return false
            }
        case let .double(dl):
            switch rhs {
            case let .double(dr):
                return dl.bitPattern == dr.bitPattern
            default:
                return false
            }
        case let .bool(bl):
            switch rhs {
            case let .bool(br):
                return bl == br
            default:
                return false
            }
        case let .uuid(ul):
            switch rhs {
            case let .uuid(ur):
                return ul == ur
            default:
                return false
            }
        case let .versionstamp(vl):
            switch rhs {
            case let .versionstamp(vr):
                return vl == vr
            default:
                return false
            }
        }
    }

    /// The leading type code of the element's encoding, with every integer mapped to `intZero`.
    /// Elements with different codes order by code; the same code means the same case.
    var canonicalTypeCode: UInt8 {
        switch self {
        case .null:
            return TupleTypeCode.null.rawValue
        case .bytes:
            return TupleTypeCode.bytes.rawValue
        case .string:
            return TupleTypeCode.string.rawValue
        case .nested:
            return TupleTypeCode.nested.rawValue
        case .int:
            return TupleTypeCode.intZero.rawValue
        case .float:
            return TupleTypeCode.float.rawValue
        case .double:
            return TupleTypeCode.double.rawValue
        case let .bool(b):
            return b ? TupleTypeCode.boolTrue.rawValue : TupleTypeCode.boolFalse.rawValue
        case .uuid:
            return TupleTypeCode.uuid.rawValue
        case .versionstamp:
            return TupleTypeCode.versionstamp.rawValue
        }
    }

    /// Orders like the unsigned byte order of the encodings, without encoding.
    public static func < (lhs: TupleElement, rhs: TupleElement) -> Bool {
        let lcode = lhs.canonicalTypeCode
        let rcode = rhs.canonicalTypeCode
        if lcode != rcode {
            return lcode < rcode
        }

        switch (lhs, rhs) {
        case let (.bytes(l), .bytes(r)):
            return l.lexicographicallyPrecedes(r)
        case let (.string(l), .string(r)):
            // Strings encode as UTF-8, so compare code units, not Swift's Unicode ordering.
            return l.utf8.lexicographicallyPrecedes(r.utf8)
        case let (.nested(l), .nested(r)):
            return l < r
        case let (.int(l), .int(r)):
            return l < r
        case let (.float(l), .float(r)):
            // Native `<` differs for NaN and signed zeros; the encoding orders the bit patterns.
            return l.orderedBitPattern < r.orderedBitPattern
        case let (.double(l), .double(r)):
            return l.orderedBitPattern < r.orderedBitPattern
        case let (.uuid(l), .uuid(r)):
            return withUnsafeBytes(of: l.uuid) { lb in
                withUnsafeBytes(of: r.uuid) { rb in
                    lb.lexicographicallyPrecedes(rb)
                }
            }
        case let (.versionstamp(l), .versionstamp(r)):
            return l < r
        default:
            // null, and bool (the code carries the value): equal.
            return false
        }
    }
}

/// public protocol for converting between Swift native types and Tuple element types.
public protocol TupleElementConvertible {
    func tupleElement() -> TupleElement

    /// Whether `fromTuple(element:)` can convert the element: it has the right case and, if the
    /// native type is narrower, a representable value.
    static func isConvertible(element: TupleElement) -> Bool

    /// Return the corresponding native type instance.
    /// - Throws: `TupleError.wrongElementType` if `isConvertible(element:)` is false.
    static func fromTuple(element: TupleElement) throws -> Self
}

extension TupleElement: TupleElementConvertible {
    public func tupleElement() -> TupleElement {
        self
    }

    public static func isConvertible(element: TupleElement) -> Bool {
        true
    }

    public static func fromTuple(element: TupleElement) throws -> TupleElement {
        element
    }
}

/// `nil` converts to and from the tuple `null` element.
extension Optional: TupleElementConvertible where Wrapped: TupleElementConvertible {
    public func tupleElement() -> TupleElement {
        switch self {
        case let .some(wrapped):
            return wrapped.tupleElement()
        case .none:
            return .null
        }
    }

    public static func isConvertible(element: TupleElement) -> Bool {
        if case .null = element {
            return true
        }
        return Wrapped.isConvertible(element: element)
    }

    public static func fromTuple(element: TupleElement) throws -> Wrapped? {
        if case .null = element {
            return nil
        }
        return try Wrapped.fromTuple(element: element)
    }
}

/// internal protocol for converting between Tuple elements and byte strings.
protocol TupleCodable {
    var encodedTupleCount: Int { get }
    func encodeTuple(into: inout FDB.Bytes)
    static func decodeTuple<B: Collection<UInt8>>(from: B, at: inout B.Index, typeCode: UInt8) throws(TupleError) -> Self
}

// MARK: Tuple object

/// A tuple represents an ordered collection of elements that can be encoded to and decoded from bytes.
///
/// Tuples can be used as keys in FoundationDB, and their encoding preserves lexicographic ordering.
///
public struct Tuple: Sendable, Hashable, Equatable, Comparable, CustomStringConvertible {
    public let elements: [TupleElement]

    public init(_ elements: [TupleElement]) {
        self.elements = elements
    }

    public init(_ elements: some Sequence<any TupleElementConvertible>) {
        self.init(elements.map { $0.tupleElement() })
    }

    public init(_ elements: (any TupleElementConvertible)...) {
        self.init(elements)
    }

    public var count: Int {
        elements.count
    }

    public subscript(index: Int) -> TupleElement {
        return elements[index]
    }

    public var encodedCount: Int {
        var result = 0
        for element in elements {
            result += element.encodedCount
        }
        return result
    }

    public func encode() -> FDB.Bytes {
        let count = encodedCount
        var encoded = FDB.Bytes()
        encoded.reserveCapacity(count)
        for element in elements {
            element.encode(into: &encoded)
        }
        return encoded
    }

    public static func decode<B: Collection<UInt8>>(from bytes: B) throws(TupleError) -> Self {
        var offset = bytes.startIndex
        return try decode(from: bytes, at: &offset, nested: false)
    }

    static func decode<B: Collection<UInt8>>(from bytes: B, at offset: inout B.Index, nested: Bool) throws(TupleError) -> Self {
        var elements: [TupleElement] = []
        var terminated = false

        while offset != bytes.endIndex {
            let typeCode = bytes[offset]
            offset = bytes.index(after: offset)

            if nested && typeCode == 0 {
                if offset != bytes.endIndex && bytes[offset] == 0xFF {
                    offset = bytes.index(after: offset)
                } else {
                    terminated = true
                    break
                }
            }

            switch typeCode {
            case TupleTypeCode.null.rawValue:
                elements.append(TupleElement.null)
            case TupleTypeCode.bytes.rawValue:
                let element = try FDB.Bytes.decodeTuple(from: bytes, at: &offset, typeCode: typeCode)
                elements.append(element.tupleElement())
            case TupleTypeCode.string.rawValue:
                let element = try String.decodeTuple(from: bytes, at: &offset, typeCode: typeCode)
                elements.append(element.tupleElement())
            case TupleTypeCode.boolFalse.rawValue, TupleTypeCode.boolTrue.rawValue:
                let element = try Bool.decodeTuple(from: bytes, at: &offset, typeCode: typeCode)
                elements.append(element.tupleElement())
            case TupleTypeCode.float.rawValue:
                let element = try Float.decodeTuple(from: bytes, at: &offset, typeCode: typeCode)
                elements.append(element.tupleElement())
            case TupleTypeCode.double.rawValue:
                let element = try Double.decodeTuple(from: bytes, at: &offset, typeCode: typeCode)
                elements.append(element.tupleElement())
            case TupleTypeCode.uuid.rawValue:
                let element = try UUID.decodeTuple(from: bytes, at: &offset, typeCode: typeCode)
                elements.append(element.tupleElement())
            case TupleTypeCode.versionstamp.rawValue:
                let element = try Versionstamp.decodeTuple(from: bytes, at: &offset, typeCode: typeCode)
                elements.append(element.tupleElement())
            case TupleTypeCode.negativeIntStart.rawValue ... TupleTypeCode.positiveIntEnd.rawValue:
                let element = try Int64.decodeTuple(from: bytes, at: &offset, typeCode: typeCode)
                elements.append(element.tupleElement())
            case TupleTypeCode.nested.rawValue:
                let element = try Tuple.decodeTuple(from: bytes, at: &offset, typeCode: typeCode)
                elements.append(element.tupleElement())
            default:
                throw TupleError.invalidDecoding("Unknown type code: \(typeCode)")
            }
        }

        guard terminated || !nested else {
            throw TupleError.invalidDecoding("Unterminated nested tuple")
        }

        return Self(elements)
    }

    public static func < (lhs: Tuple, rhs: Tuple) -> Bool {
        let lc = lhs.count
        let rc = rhs.count
        for i in 0..<min(lc, rc) {
            let le = lhs.elements[i]
            let re = rhs.elements[i]
            if le < re {
                return true
            }
            if le > re {
                return false
            }
        }
        return lc < rc
    }

    public var description: String {
        elements.description
    }
}

extension TupleElement {
    public func convert<T: TupleElementConvertible>(_: T.Type) throws -> T {
        try T.fromTuple(element: self)
    }
}

extension Tuple {
    public subscript<T: TupleElementConvertible>(index: Int, as type: T.Type) -> T {
        get throws {
            guard index >= 0, index < elements.count else { throw TupleError.invalidTupleElement }
            return try elements[index].convert(type)
        }
    }
}

// MARK: Specific element types

extension String: TupleElementConvertible {
    public func tupleElement() -> TupleElement {
        .string(self)
    }

    public static func isConvertible(element: TupleElement) -> Bool {
        if case .string = element {
            return true
        }
        return false
    }

    public static func fromTuple(element: TupleElement) throws -> String {
        guard case let .string(s) = element else {
            throw TupleError.wrongElementType
        }
        return s
    }
}

extension String: TupleCodable {
    var encodedTupleCount: Int {
        utf8.count + utf8.count { $0 == 0 } + 2
    }

    func encodeTuple(into encoded: inout FDB.Bytes) {
        encoded.append(TupleTypeCode.string.rawValue)
        let utf8Bytes = utf8

        for byte in utf8Bytes {
            if byte == 0x00 {
                encoded.append(contentsOf: [0x00, 0xFF])
            } else {
                encoded.append(byte)
            }
        }
        encoded.append(0x00)
    }

    static func decodeTuple<B: Collection<UInt8>>(from bytes: B, at offset: inout B.Index, typeCode: UInt8) throws(TupleError) -> String {
        var decoded = FDB.Bytes()
        var terminated = false

        while offset != bytes.endIndex {
            let byte = bytes[offset]
            offset = bytes.index(after: offset)

            if byte == 0x00 {
                if offset != bytes.endIndex && bytes[offset] == 0xFF {
                    offset = bytes.index(after: offset)
                    decoded.append(0x00)
                } else {
                    terminated = true
                    break
                }
            } else {
                decoded.append(byte)
            }
        }

        guard terminated else {
            throw TupleError.invalidDecoding("Unterminated string")
        }

        guard let string = String(bytes: decoded, encoding: .utf8) else {
            throw TupleError.invalidDecoding("Invalid UTF8")
        }
        return string
    }
}

extension FDB.Bytes: TupleElementConvertible {
    public func tupleElement() -> TupleElement {
        .bytes(self)
    }

    public static func isConvertible(element: TupleElement) -> Bool {
        if case .bytes = element {
            return true
        }
        return false
    }

    public static func fromTuple(element: TupleElement) throws -> FDB.Bytes {
        guard case let .bytes(b) = element else {
            throw TupleError.wrongElementType
        }
        return b
    }
}

extension FDB.Bytes: TupleCodable {
    var encodedTupleCount: Int {
        self.count + self.count { $0 == 0 } + 2
    }

    func encodeTuple(into encoded: inout FDB.Bytes) {
        encoded.append(TupleTypeCode.bytes.rawValue)
        for byte in self {
            if byte == 0x00 {
                encoded.append(contentsOf: [0x00, 0xFF])
            } else {
                encoded.append(byte)
            }
        }
        encoded.append(0x00)
    }

    static func decodeTuple<B: Collection<UInt8>>(from bytes: B, at offset: inout B.Index, typeCode: UInt8) throws(TupleError) -> FDB.Bytes {
        var decoded = FDB.Bytes()
        var terminated = false

        while offset != bytes.endIndex {
            let byte = bytes[offset]
            offset = bytes.index(after: offset)

            if byte == 0x00 {
                if offset != bytes.endIndex && bytes[offset] == 0xFF {
                    offset = bytes.index(after: offset)
                    decoded.append(0x00)
                } else {
                    terminated = true
                    break
                }
            } else {
                decoded.append(byte)
            }
        }

        guard terminated else {
            throw TupleError.invalidDecoding("Unterminated byte string")
        }

        return decoded
    }
}

extension Bool: TupleElementConvertible {
    public func tupleElement() -> TupleElement {
        .bool(self)
    }

    public static func isConvertible(element: TupleElement) -> Bool {
        if case .bool = element {
            return true
        }
        return false
    }

    public static func fromTuple(element: TupleElement) throws -> Bool {
        guard case let .bool(b) = element else {
            throw TupleError.wrongElementType
        }
        return b
    }
}

extension Bool: TupleCodable {
    var encodedTupleCount: Int {
        1
    }

    func encodeTuple(into encoded: inout FDB.Bytes) {
        encoded.append(self ? TupleTypeCode.boolTrue.rawValue : TupleTypeCode.boolFalse.rawValue)
    }

    static func decodeTuple<B: Collection<UInt8>>(from bytes: B, at offset: inout B.Index, typeCode: UInt8) throws(TupleError) -> Bool {
        switch typeCode {
        case TupleTypeCode.boolTrue.rawValue:
            return true
        case TupleTypeCode.boolFalse.rawValue:
            return false
        default:
            throw TupleError.invalidDecoding("Invalid bool type code: \(typeCode)")
        }
    }
}

extension Float: TupleElementConvertible {
    public func tupleElement() -> TupleElement {
        .float(self)
    }

    public static func isConvertible(element: TupleElement) -> Bool {
        if case .float = element {
            return true
        }
        return false
    }

    public static func fromTuple(element: TupleElement) throws -> Float {
        guard case let .float(f) = element else {
            throw TupleError.wrongElementType
        }
        return f
    }
}

extension Float {
    /// Bit pattern whose unsigned order matches the encoding order: all bits are flipped
    /// for negative values and only the sign bit for positive ones.
    var orderedBitPattern: UInt32 {
        (bitPattern & (1 << 31) != 0) ? ~bitPattern : (bitPattern ^ (1 << 31))
    }
}

extension Float: TupleCodable {
    var encodedTupleCount: Int {
        5
    }

    func encodeTuple(into encoded: inout FDB.Bytes) {
        encoded.append(TupleTypeCode.float.rawValue)
        withUnsafeBytes(of: orderedBitPattern.bigEndian) { bytes in
            encoded.append(contentsOf: bytes)
        }
    }

    static func decodeTuple<B: Collection<UInt8>>(from bytes: B, at offset: inout B.Index, typeCode: UInt8) throws(TupleError) -> Float {
        var offset4 = offset
        guard bytes.formIndex(&offset4, offsetBy: 4, limitedBy: bytes.endIndex) else {
            throw TupleError.invalidDecoding("Not enough bytes for Float")
        }

        var orderedBitPattern: UInt32 = 0
        for byte in bytes[offset ..< offset4] {
            orderedBitPattern = (orderedBitPattern << 8) | UInt32(byte)
        }
        offset = offset4

        let bitPattern = (orderedBitPattern & (1 << 31) == 0) ? (~orderedBitPattern) : (orderedBitPattern ^ (1 << 31))
        return Float(bitPattern: bitPattern)
    }
}

extension Double: TupleElementConvertible {
    public func tupleElement() -> TupleElement {
        .double(self)
    }

    public static func isConvertible(element: TupleElement) -> Bool {
        if case .double = element {
            return true
        }
        return false
    }

    public static func fromTuple(element: TupleElement) throws -> Double {
        guard case let .double(d) = element else {
            throw TupleError.wrongElementType
        }
        return d
    }
}

extension Double {
    /// See `Float.orderedBitPattern`.
    var orderedBitPattern: UInt64 {
        (bitPattern & (1 << 63) != 0) ? ~bitPattern : (bitPattern ^ (1 << 63))
    }
}

extension Double: TupleCodable {
    var encodedTupleCount: Int {
        9
    }

    func encodeTuple(into encoded: inout FDB.Bytes) {
        encoded.append(TupleTypeCode.double.rawValue)
        withUnsafeBytes(of: orderedBitPattern.bigEndian) { bytes in
            encoded.append(contentsOf: bytes)
        }
    }

    static func decodeTuple<B: Collection<UInt8>>(from bytes: B, at offset: inout B.Index, typeCode: UInt8) throws(TupleError) -> Double {
        var offset8 = offset
        guard bytes.formIndex(&offset8, offsetBy: 8, limitedBy: bytes.endIndex) else {
            throw TupleError.invalidDecoding("Not enough bytes for Double")
        }

        var orderedBitPattern: UInt64 = 0
        for byte in bytes[offset ..< offset8] {
            orderedBitPattern = (orderedBitPattern << 8) | UInt64(byte)
        }
        offset = offset8

        let bitPattern = (orderedBitPattern & (1 << 63) == 0) ? (~orderedBitPattern) : (orderedBitPattern ^ (1 << 63))
        return Double(bitPattern: bitPattern)
    }
}

extension UUID: TupleElementConvertible {
    public func tupleElement() -> TupleElement {
        .uuid(self)
    }

    public static func isConvertible(element: TupleElement) -> Bool {
        if case .uuid = element {
            return true
        }
        return false
    }

    public static func fromTuple(element: TupleElement) throws -> UUID {
        guard case let .uuid(u) = element else {
            throw TupleError.wrongElementType
        }
        return u
    }
}

extension UUID: TupleCodable {
    var encodedTupleCount: Int {
        17
    }

    func encodeTuple(into encoded: inout FDB.Bytes) {
        encoded.append(TupleTypeCode.uuid.rawValue)
        let (u1, u2, u3, u4, u5, u6, u7, u8, u9, u10, u11, u12, u13, u14, u15, u16) = uuid
        encoded.append(contentsOf: [
            u1, u2, u3, u4, u5, u6, u7, u8, u9, u10, u11, u12, u13, u14, u15, u16,
        ])
    }

    static func decodeTuple<B: Collection<UInt8>>(from bytes: B, at offset: inout B.Index, typeCode: UInt8) throws(TupleError) -> UUID {
        var offset16 = offset
        guard bytes.formIndex(&offset16, offsetBy: 16, limitedBy: bytes.endIndex) else {
            throw TupleError.invalidDecoding("Not enough bytes for UUID")
        }

        var uuid: uuid_t = (0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
        withUnsafeMutableBytes(of: &uuid) { $0.copyBytes(from: bytes[offset ..< offset16]) }
        offset = offset16

        return UUID(uuid: uuid)
    }
}

extension Versionstamp: TupleElementConvertible {
    public func tupleElement() -> TupleElement {
        .versionstamp(self)
    }

    public static func isConvertible(element: TupleElement) -> Bool {
        if case .versionstamp = element {
            return true
        }
        return false
    }

    public static func fromTuple(element: TupleElement) throws -> Versionstamp {
        guard case let .versionstamp(v) = element else {
            throw TupleError.wrongElementType
        }
        return v
    }
}

extension Versionstamp: TupleCodable {
    var encodedTupleCount: Int {
        Versionstamp.totalSize + 1
    }

    func encodeTuple(into encoded: inout FDB.Bytes) {
        guard isComplete else {
            fatalError("Incomplete versionstamp cannot be encoded; use Tuple.encodeWithVersionstamp")
        }
        encodeIncludingIncomplete(into: &encoded)
    }

    /// Encodes without the completeness check, for `Tuple.encodeWithVersionstamp`.
    func encodeIncludingIncomplete(into encoded: inout FDB.Bytes) {
        encoded.append(TupleTypeCode.versionstamp.rawValue)
        appendBytes(to: &encoded)
    }

    public static func decodeTuple<B: Collection<UInt8>>(from bytes: B, at offset: inout B.Index, typeCode: UInt8) throws(TupleError) -> Versionstamp {
        var offsetV = offset
        guard bytes.formIndex(&offsetV, offsetBy: Versionstamp.totalSize, limitedBy: bytes.endIndex) else {
            throw TupleError.invalidDecoding("Not enough bytes for versionstamp")
        }

        let versionstamp = try Versionstamp.fromBytes(bytes[offset..<offsetV])
        offset = offsetV
        return versionstamp
    }
}

private let sizeLimits: [UInt64] = [
    (1 << (0 * 8)) - 1,
    (1 << (1 * 8)) - 1,
    (1 << (2 * 8)) - 1,
    (1 << (3 * 8)) - 1,
    (1 << (4 * 8)) - 1,
    (1 << (5 * 8)) - 1,
    (1 << (6 * 8)) - 1,
    (1 << (7 * 8)) - 1,
    UInt64.max, // (1 << (8 * 8)) - 1 would overflow, so use UInt64.max instead
]

private func bisectLeft(_ value: UInt64) -> Int {
    var n = 0
    while n < sizeLimits.count && sizeLimits[n] < value {
        n += 1
    }
    return n
}

extension Int64: TupleElementConvertible {
    public func tupleElement() -> TupleElement {
        .int(self)
    }

    public static func isConvertible(element: TupleElement) -> Bool {
        if case .int = element {
            return true
        }
        return false
    }

    public static func fromTuple(element: TupleElement) throws -> Int64 {
        guard case let .int(i) = element else {
            throw TupleError.wrongElementType
        }
        return i
    }
}

extension Int64: TupleCodable {
    var encodedTupleCount: Int {
        if self == 0 {
            return 1
        } else {
            return bisectLeft(magnitude) + 1
        }
    }

    func encodeTuple(into encoded: inout FDB.Bytes) {
        if self == 0 {
            encoded.append(TupleTypeCode.intZero.rawValue)
        } else if self > 0 {
            let n = bisectLeft(UInt64(self))
            encoded.append(TupleTypeCode.intZero.rawValue + UInt8(n))
            let bigEndianValue = UInt64(bitPattern: self).bigEndian
            withUnsafeBytes(of: bigEndianValue) { bytes in
                encoded.append(contentsOf: bytes.suffix(n))
            }
        } else {
            let n = bisectLeft(magnitude)
            encoded.append(TupleTypeCode.intZero.rawValue - UInt8(n))

            if n < 8 {
                let offset = UInt64(sizeLimits[n]) &+ UInt64(bitPattern: self)
                let bigEndianValue = offset.bigEndian
                withUnsafeBytes(of: bigEndianValue) { bytes in
                    encoded.append(contentsOf: bytes.suffix(n))
                }
            } else {
                // n == 8: sizeLimits[8] is 2^64 - 1, so the offset is self + 2^64 - 1.
                let offset = UInt64(bitPattern: self) &- 1
                let bigEndianValue = offset.bigEndian
                withUnsafeBytes(of: bigEndianValue) { bytes in
                    encoded.append(contentsOf: bytes)
                }
            }
        }
    }

    static func decodeTuple<B: Collection<UInt8>>(from bytes: B, at offset: inout B.Index, typeCode: UInt8) throws(TupleError) -> Int64 {
        if typeCode == TupleTypeCode.intZero.rawValue {
            return 0
        }

        var n = Int(typeCode) - Int(TupleTypeCode.intZero.rawValue)
        var neg = false
        if n < 0 {
            n = -n
            neg = true
        }
        guard n <= 8 else {
            throw TupleError.invalidDecoding("Integer does not fit in Int64")
        }

        var offsetN = offset
        guard bytes.formIndex(&offsetN, offsetBy: n, limitedBy: bytes.endIndex) else {
            throw TupleError.invalidDecoding("Not enough bytes for integer")
        }

        var ret: Int64 = 0
        for byte in bytes[offset..<offsetN] {
            ret = (ret << 8) | Int64(byte)
        }
        offset = offsetN

        // With 8 bytes, the shifts above wrap, so the sign bit shows an out-of-range magnitude.
        if neg {
            if n == 8 {
                // Inverse of the encoder's offset; the result must be negative.
                let value = ret &+ 1
                guard value < 0 else {
                    throw TupleError.invalidDecoding("Integer does not fit in Int64")
                }
                return value
            } else {
                return ret - Int64(sizeLimits[n])
            }
        }

        guard ret >= 0 else {
            throw TupleError.invalidDecoding("Integer does not fit in Int64")
        }
        return ret
    }
}

extension Tuple: TupleElementConvertible {
    public func tupleElement() -> TupleElement {
        .nested(self)
    }

    public static func isConvertible(element: TupleElement) -> Bool {
        if case .nested = element {
            return true
        }
        return false
    }

    public static func fromTuple(element: TupleElement) throws -> Tuple {
        guard case let .nested(t) = element else {
            throw TupleError.wrongElementType
        }
        return t
    }
}

extension Tuple: TupleCodable {
    var encodedTupleCount: Int {
        var result = 2
        for element in elements {
            switch element {
            case .null:
                result += 2
            default:
                result += element.encodedCount
            }
        }
        return result
    }

    func encodeTuple(into encoded: inout FDB.Bytes) {
        encoded.append(TupleTypeCode.nested.rawValue)
        for element in elements {
            switch element {
            case .null:
                encoded.append(contentsOf: [0x00, 0xFF])
            default:
                element.encode(into: &encoded)
            }
        }
        encoded.append(0x00)
    }

    static func decodeTuple<B: Collection<UInt8>>(from bytes: B, at offset: inout B.Index, typeCode: UInt8) throws(TupleError) -> Tuple {
        return try decode(from: bytes, at: &offset, nested: true)
    }
}

extension Int: TupleElementConvertible {
    public func tupleElement() -> TupleElement {
        .int(Int64(self))
    }

    public static func isConvertible(element: TupleElement) -> Bool {
        if case .int = element {
            return true
        }
        return false
    }

    public static func fromTuple(element: TupleElement) throws -> Int {
        guard case let .int(i) = element else {
            throw TupleError.wrongElementType
        }
        return Int(i)
    }
}

extension Int32: TupleElementConvertible {
    public func tupleElement() -> TupleElement {
        .int(Int64(self))
    }

    public static func isConvertible(element: TupleElement) -> Bool {
        if case let .int(i) = element {
            return Int32(exactly: i) != nil
        }
        return false
    }

    public static func fromTuple(element: TupleElement) throws -> Int32 {
        guard case let .int(i) = element, let result = Int32(exactly: i) else {
            throw TupleError.wrongElementType
        }
        return result
    }
}

// MARK: Versionstamp support

extension Tuple {

    /// Pack tuple with an incomplete versionstamp and append offset
    ///
    /// This method packs a tuple that contains exactly one incomplete versionstamp,
    /// and appends the byte offset where the versionstamp appears.
    ///
    /// The offset is always 4 bytes (uint32, little-endian) as per API version 520+.
    /// API versions prior to 520 used 2-byte offsets but are no longer supported.
    ///
    /// The resulting key can be used with `SET_VERSIONSTAMPED_KEY` atomic operation.
    /// At commit time, FoundationDB will replace the 10-byte placeholder with the
    /// actual transaction versionstamp.
    ///
    /// - Parameter prefix: Optional prefix bytes to prepend (default: empty)
    /// - Returns: Packed bytes with offset appended
    /// - Throws: `TupleError.invalidEncoding` if:
    ///   - No incomplete versionstamp found
    ///   - Multiple incomplete versionstamps found
    ///   - Offset exceeds maximum value (65535 for API < 520, 4294967295 for API >= 520)
    ///
    /// Example usage:
    /// ```swift
    /// let vs = Versionstamp.incomplete(userVersion: 0)
    /// let tuple = Tuple("user", 12345, vs)
    /// let key = try tuple.encodeWithVersionstamp()
    ///
    /// transaction.atomicOp(
    ///     key: key,
    ///     param: [],
    ///     mutationType: .setVersionstampedKey
    /// )
    /// ```
    public func encodeWithVersionstamp(prefix: FDB.Bytes = []) throws -> FDB.Bytes {
        var encoded = FDB.Bytes()
        encoded.reserveCapacity(prefix.count + encodedCount + 4)
        encoded.append(contentsOf: prefix)

        var versionstampPosition: Int? = nil
        var incompleteCount = 0
        encodeElementsTrackingVersionstamps(
            into: &encoded, nested: false, position: &versionstampPosition, count: &incompleteCount)

        // Validate exactly one incomplete versionstamp
        guard incompleteCount == 1, let position = versionstampPosition else {
            throw TupleError.invalidEncoding
        }

        // For API versions 520+, the offset is encoded with 4 bytes
        // API versions < 520 used a 2-byte offset, but they are no longer supported

        // API >= 520: Use 4-byte offset (uint32, little-endian)
        guard position <= UInt32.max else {
            throw TupleError.invalidEncoding
        }

        let offset = UInt32(position)
        withUnsafeBytes(of: offset.littleEndian) { encoded.append(contentsOf: $0) }

        return encoded
    }

    /// Encodes the elements, recursing into nested tuples. `position` receives the
    /// offset of the first incomplete versionstamp's 10-byte placeholder.
    private func encodeElementsTrackingVersionstamps(
        into encoded: inout FDB.Bytes, nested: Bool, position: inout Int?, count: inout Int
    ) {
        for element in elements {
            switch element {
            case let .versionstamp(vs):
                if !vs.isComplete {
                    count += 1
                    if position == nil {
                        position = encoded.count + 1  // skip type code (0x33)
                    }
                }
                vs.encodeIncludingIncomplete(into: &encoded)
            case let .nested(t):
                encoded.append(TupleTypeCode.nested.rawValue)
                t.encodeElementsTrackingVersionstamps(
                    into: &encoded, nested: true, position: &position, count: &count)
                encoded.append(0x00)
            case .null where nested:
                encoded.append(contentsOf: [0x00, 0xFF])
            default:
                element.encode(into: &encoded)
            }
        }
    }

    /// Check if tuple contains an incomplete versionstamp, including in nested tuples
    /// - Returns: true if any element is an incomplete versionstamp
    public func hasIncompleteVersionstamp() -> Bool {
        return elements.contains { element in
            switch element {
            case let .versionstamp(vs):
                return !vs.isComplete
            case let .nested(t):
                return t.hasIncompleteVersionstamp()
            default:
                return false
            }
        }
    }

    /// Count incomplete versionstamps in tuple, including in nested tuples
    /// - Returns: Number of incomplete versionstamps
    public func countIncompleteVersionstamps() -> Int {
        return elements.reduce(0) { total, element in
            switch element {
            case let .versionstamp(vs):
                return total + (vs.isComplete ? 0 : 1)
            case let .nested(t):
                return total + t.countIncompleteVersionstamps()
            default:
                return total
            }
        }
    }

    /// Validate tuple for use with encodeWithVersionstamp()
    /// - Throws: `TupleError.invalidEncoding` if validation fails
    public func validateForVersionstamp() throws {
        let incompleteCount = countIncompleteVersionstamps()

        if incompleteCount != 1 {
            throw TupleError.invalidEncoding
        }
    }
}

// MARK: Type-safe tuples

extension Tuple {
    init<each T: TupleElementConvertible>(_ elements: (repeat each T)) {
        var tupleElements: [TupleElement] = []
        for e in repeat each elements {
            tupleElements.append(e.tupleElement())
        }
        self.init(tupleElements)
    }

    public static func encode<each T: TupleElementConvertible>(_ elements: (repeat each T)) -> FDB.Bytes {
        // TODO: The DRY version of this that uses the above crashes / hangs the compiler.
        var tupleElements: [TupleElement] = []
        for e in repeat each elements {
            tupleElements.append(e.tupleElement())
        }
        return Tuple(tupleElements).encode()
    }

    public func convert<each T: TupleElementConvertible>(_ type:(repeat each T).Type) throws -> (repeat each T) {
        var expected = 0
        for _ in repeat (each T).self {
            expected += 1
        }
        guard elements.count == expected else {
            throw TupleError.wrongElementCount(expected: expected, actual: elements.count)
        }

        var i = 0
        func _next() -> TupleElement {
            let e = self[i]
            i += 1
            return e
        }
        let st = (repeat try (each T).fromTuple(element: _next()))
        return st
    }

    public static func decode<each T: TupleElementConvertible>(from bytes: FDB.Bytes, as type:(repeat each T).Type = (repeat each T).self) throws -> (repeat each T) {
        let t = try Tuple.decode(from: bytes)
        return try t.convert(type)
    }
}
