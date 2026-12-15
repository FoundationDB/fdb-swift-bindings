/*
 * NetworkOptions.swift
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

/// A collection of ``FDB.NetworkOption``s and their associated values to be applied at
/// network initialization. This can be used to specify things like the default trace log directory
/// or special FDB client knobs. These options can generally only be set when the client is
/// first initialized, and so should be passed into ``FDBClient.withClient`` when the client
/// is created.
public struct NetworkOptions: Equatable, Hashable, Sendable {
    private(set) var options: [FDB.NetworkOption: [UInt8]?]

    /// Create a new collection of network options.
    ///
    /// - Parameter options: A dictory from network options to their associated values.
    public init(options: [FDB.NetworkOption: [UInt8]?] = [:]) {
        self.options = options
    }

    /// Set an option value. Note that different ``FDB.NetworkOption``s require
    /// different types of values. For Boolean-valued options, the `nil` value is sufficient to indicate
    /// that the option has been set. For options that take a string, the value should contain the UTF-8
    /// encoded bytes. See the accompanying helper methods for more information.
    ///
    /// - Parameters:
    ///   - value: The configured value.
    ///   - option: The ``FDB.NetworkOption`` to configure.
    public mutating func withOption(_ value: [UInt8]?, forOption option: FDB.NetworkOption) {
        options[option] = value
    }

    /// Set an option value. This overload should be preferred in cases where the
    /// ``FDB.NetworkOption`` requires a string.
    ///
    /// - Parameters:
    ///   - value: The configured value.
    ///   - option: The ``FDB.NetworkOption`` to configure.
    public mutating func withOption(_ value: String, forOption option: FDB.NetworkOption) {
        withOption(Array(value.utf8), forOption: option)
    }

    /// Set an option value. This overload should be preferred in cases where the
    /// ``FDB.NetworkOption`` is Boolean-valued. In this case, the mere presence of the option is
    /// enough to enable the option in the FDB client.
    ///
    /// - Parameters:
    ///   - option: The ``FDB.NetworkOption`` to configure.
    public mutating func withOption(_ option: FDB.NetworkOption) {
        withOption(nil, forOption: option)
    }

    /// Removes a previously configured option. This can be used to return a
    /// ``FDB.NetworkOption`` to its default configured value.
    ///
    /// - Parameters:
    ///   - option: The ``FDB.NetworkOption`` to remove from configuration.
    public mutating func withoutOption(forOption option: FDB.NetworkOption) {
        options.removeValue(forKey: option)
    }

    /// Apply the ``FDB.NetworkOption``s to an ``FDBNetwork``. This must be invoked after the
    /// API version is selected (the C client cannot be used before that) and before the network is set up.
    ///
    /// - Parameter network: The ``FDBNetwork`` to configure with this objects options.
    func apply(network: FDBNetwork) throws {
        for (k, v) in options {
            try network.setNetworkOption(to: v, forOption: k)
        }
    }
}

