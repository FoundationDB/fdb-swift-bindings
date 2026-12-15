/*
 * FDB+AsyncKVSequence.swift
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

/// Provides async sequence support for iterating over FoundationDB key-value ranges.
///
/// The sequence is only ever handed to the `handler` passed to `getRange(begin:end:...handler:)`.
/// That call owns a task group which reads the range in the background, so it can read the next batch
/// while the handler processes the current one, and it guarantees that every background read has
/// finished (or been cancelled) before `getRange` returns. No read is therefore ever in flight once
/// the caller moves on, for example to `commit()`.

import Synchronization

extension FDB {
    /// An asynchronous sequence of the key-value pairs in a range, with the next batch pre-fetched.
    ///
    /// Obtain one through ``TransactionProtocol/getRange(begin:end:snapshot:limit:reverse:handler:)``;
    /// it is only valid for the duration of that call's `handler`.
    ///
    /// ```swift
    /// let total = try await transaction.getRange(begin: "user:", end: "user;") { sequence in
    ///     var total = 0
    ///     for try await (key, value) in sequence {
    ///         total += value.count
    ///     }
    ///     return total
    /// }
    /// ```
    ///
    /// ## Pre-fetching
    ///
    /// A child task of `getRange` reads batches ahead of the consumer. It starts reading the first
    /// batch immediately, and reads batch *n + 1* as soon as the iterator has received batch *n*, so at
    /// most one batch is being read, and one is being consumed. It never reads further ahead.
    ///
    /// ## Single pass
    ///
    /// The sequence can be iterated once, by one task. Calling `makeAsyncIterator()` a second time
    /// (on this sequence or a copy of it) is a programmer error and traps: a second
    /// iterator would share the underlying stream with the first and silently skip elements. Iterating from
    /// several tasks is also not supported.
    public struct AsyncKVSequence: AsyncSequence {
        public typealias Element = (key: Bytes, value: Bytes)
        public typealias Failure = any Error

        private let batches: AsyncThrowingStream<ResultRange, any Error>
        private let credits: AsyncStream<Void>.Continuation
        /// Shared by all copies of this sequence, so that every copy counts towards the single iterator.
        private let iteratorCreated = IteratorFlag()

        private final class IteratorFlag: Sendable {
            let created = Mutex(false)
        }

        init(batches: AsyncThrowingStream<ResultRange, any Error>, credits: AsyncStream<Void>.Continuation) {
            self.batches = batches
            self.credits = credits
        }

        public func makeAsyncIterator() -> AsyncIterator {
            let alreadyCreated = iteratorCreated.created.withLock { created in
                defer { created = true }
                return created
            }
            precondition(
                !alreadyCreated,
                "FDB.AsyncKVSequence supports only a single iterator; makeAsyncIterator() was called more than once"
            )
            return AsyncIterator(batches: batches.makeAsyncIterator(), credits: credits)
        }

        public struct AsyncIterator: AsyncIteratorProtocol {
            private var batches: AsyncThrowingStream<ResultRange, any Error>.AsyncIterator
            private let credits: AsyncStream<Void>.Continuation
            private var current: ResultRange = .init(records: [], more: true)
            private var index = 0

            fileprivate init(
                batches: AsyncThrowingStream<ResultRange, any Error>.AsyncIterator,
                credits: AsyncStream<Void>.Continuation
            ) {
                self.batches = batches
                self.credits = credits
            }

            public mutating func next(isolation actor: isolated (any Actor)? = #isolation) async throws -> Element? {
                // Skip empty batches (the final batch may be empty).
                while index >= current.records.count {
                    guard let batch = try await batches.next(isolation: actor) else {
                        return nil
                    }
                    current = batch
                    index = 0
                    // Having received a batch, let the reader start on the next one.
                    credits.yield()
                }
                let record = current.records[index]
                index += 1
                return record
            }
        }
    }

    /// Reads `begin ..< end` in batches, sending each to `batches` once the reader has been granted
    /// a credit by the consumer. Runs as a child task of `getRange` and ends when the range is
    /// exhausted, the limit is reached, an error occurs, or the task is cancelled.
    static func readBatches<Transaction: TransactionProtocol>(
        transaction: Transaction,
        begin: KeySelector,
        end: KeySelector,
        snapshot: Bool,
        limit: Int,
        reverse: Bool,
        credits: AsyncStream<Void>,
        batches: AsyncThrowingStream<ResultRange, any Error>.Continuation
    ) async {
        var begin = begin
        var end = end
        var remaining = limit
        do {
            // The stream of credits ends when the consumer is done or this task is cancelled.
            for await _ in credits {
                let range = try await transaction.getRangeNative(
                    beginSelector: begin, endSelector: end, limit: remaining, snapshot: snapshot, reverse: reverse
                )
                // Subtract the records read from the limit (a limit of 0 means unlimited).
                if limit != 0 {
                    remaining -= range.records.count
                }
                let moreToRead = (limit == 0 || remaining > 0) && range.more
                batches.yield(range)
                guard moreToRead else { break }

                guard let lastKey = range.records.last?.0 else {
                    throw FDBError(.rangeLimitsInvalid)
                }
                if reverse {
                    end = .firstGreaterOrEqual(lastKey)
                } else {
                    begin = .firstGreaterThan(lastKey)
                }
            }
            batches.finish()
        } catch {
            batches.finish(throwing: error)
        }
    }
}
