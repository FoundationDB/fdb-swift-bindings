/*
 * Network.swift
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
import Synchronization

#if canImport(Darwin)
    import Darwin
#elseif canImport(Glibc)
    import Glibc
#endif

/// A `Sendable` stand-in for the `pthread_t` of the network thread. A `pthread_t` is a pointer on Darwin and an
/// integer on Linux, so it is kept as an integer to be stored in a lock and handed between threads.
struct ThreadHandle: Sendable {
    private let bits: UInt

    #if canImport(Darwin)
        init(_ thread: pthread_t) { bits = UInt(bitPattern: thread) }
        var pthread: pthread_t { pthread_t(bitPattern: bits)! }
    #else
        init(_ thread: pthread_t) { bits = UInt(thread) }
        var pthread: pthread_t { pthread_t(bits) }
    #endif
}

/// Singleton network manager for FoundationDB operations.
///
/// `FDBNetwork` manages the FoundationDB network layer, including initialization,
/// network thread management, and network option configuration. It follows the
/// singleton pattern to ensure only one network instance exists per process.
///
/// ## Lifecycle
///
/// The C client allows the network to be set up and run at most once per process, and requires that it be
/// stopped (and the network thread waited for) before the process exits. The network therefore moves
/// through the phases `idle` -> `running` -> `stopping` -> `stopped`, and never backwards:
///
///  * ``initialize()`` starts the network, and registers an `atexit` handler that stops it.
///  * ``shutdown()`` (or, at process exit, ``shutdownBlocking()``) stops it. Both are idempotent, and safe
///    to call concurrently with each other.
///
/// Calling ``shutdown()`` is the dependable way to stop the network. The `atexit` handler is a safety net for
/// processes that don't, and it is limited by something that can't be controlled from here: handlers run in the
/// reverse of the order they were registered in, and the C client creates some of its statics lazily, the first
/// time an operation is run. Their destructors run before a handler that was registered earlier than that,
/// so stopping the network after them can make the network thread fail instead of finishing cleanly. To
/// make that less likely, the handler is registered again after the first operation completes (see
/// ``firstOperationCompleted()``), and a failure of the network thread while it is being stopped is tolerated.
///
/// Once the network has been stopped, any asynchronous operation against the client fails (the C client
/// fails them with `broken_promise`), and the client cannot be started again.
final class FDBNetwork: Sendable {
    /// The shared singleton instance of the network manager. This shared singleton exists because
    /// FDB does not allow for multiple networks to be created on the same process. Even if the network
    /// is shutdown, the underlying C library will block and prevent a second network from starting.
    /// To get around this, we have to preserve the network object for the duration of the process.
    static let shared = Mutex<FDBNetwork?>(nil)

    let apiVersion: Int32
    let options: NetworkOptions

    private enum Phase {
        case idle
        case running(ThreadHandle)
        case stopping
        case stopped
    }

    private let phase = Mutex<Phase>(.idle)

    /// Records that the network thread has left `fdb_run_network`. There is only one network thread per
    /// process, so this is static: it is signalled from the (non-capturing) thread entry point.
    private struct ExitSignal {
        var exited = false
        var waiters: [CheckedContinuation<Void, Never>] = []
    }

    private static let exitSignal = Mutex<ExitSignal>(ExitSignal())

    init(apiVersion: Int32, options: NetworkOptions) {
        self.apiVersion = apiVersion
        self.options = options
    }

    /// Returns true if the network thread has been started and has not yet been asked to stop.
    static func isRunning() -> Bool {
        shared.withLock { network in
            network?.isRunning ?? false
        }
    }

    static func selectApiVersion(apiVersion: Int32, options: NetworkOptions) throws {
        try shared.withLock { maybeNetwork in
            if let network = maybeNetwork {
                if network.apiVersion != apiVersion {
                    throw FDBError(.apiVersionAlreadySet)
                }
                // The network is only ever started once per process, so one that has been shut down
                // cannot be replaced. Say so, rather than handing out a client that cannot work.
                guard network.isRunning else {
                    throw FDBError(.networkAlreadySetup)
                }
            } else {
                let network = FDBNetwork(apiVersion: apiVersion, options: options)
                try network.initialize()
                maybeNetwork = network
            }
        }
    }

    /// Initializes the FoundationDB network with this object's API version and options.
    ///
    /// This method performs the complete network initialization sequence, in the order the C client
    /// requires: selecting the API version, applying the network options, setting up the network, and
    /// starting the network thread. In particular, the API version must be selected before any network
    /// option is set, as the C client is not usable until then.
    ///
    /// It also registers an `atexit` handler that stops the network, so that a process that calls `exit()` (or
    /// returns from `main`) without calling ``shutdown()`` still stops the network thread before the C
    /// client's own static destructors run, as the C client requires.
    ///
    /// - Throws: `FDBError` if any step of initialization fails.
    func initialize() throws {
        try phase.withLock { phase in
            guard case .idle = phase else {
                throw FDBError(.networkAlreadySetup)
            }

            try selectAPIVersion(apiVersion)
            try options.apply(network: self)
            try setupNetwork()
            phase = .running(try startNetwork())
        }

        FDBNetwork.registerExitHook()
    }

    /// Registers a handler that stops the network when the process exits. The handler is idempotent, so it is
    /// harmless to register it more than once, and registering it later makes it run earlier.
    private static func registerExitHook() {
        _ = atexit {
            FDBNetwork.shared.withLock { $0 }?.shutdownBlocking()
        }
    }

    private static let registeredHookAfterFirstOperation = Atomic<Bool>(false)

    /// Called when the first operation against the client completes. The exit hook is registered again, as
    /// by now the C client has created whatever it creates lazily the first time an operation is run, and
    /// handlers that are registered after that run before the destructors of those objects.
    static func firstOperationCompleted() {
        if registeredHookAfterFirstOperation.load(ordering: .relaxed) {
            return
        }
        let (isFirst, _) = registeredHookAfterFirstOperation.compareExchange(
            expected: false, desired: true, ordering: .relaxed)
        if isFirst {
            registerExitHook()
        }
    }

    /// Set once the network has been asked to stop, so that the network thread can tell an expected end from a failure.
    private static let stopRequested = Atomic<Bool>(false)

    /// Returns true if the network thread is running and has not been asked to stop.
    var isRunning: Bool {
        phase.withLock { phase in
            if case .running = phase { return true }
            return false
        }
    }

    private enum StopRequest {
        /// There is no running network, because it was never started or has already stopped.
        case notRunning
        /// Another caller is already stopping the network.
        case inProgress
        /// This caller must stop the network.
        case mustStop(ThreadHandle)
    }

    /// Atomically claims the right to stop the network, so that exactly one caller does it.
    private func beginStopping() -> StopRequest {
        phase.withLock { phase in
            switch phase {
            case .running(let thread):
                phase = .stopping
                return .mustStop(thread)
            case .stopping:
                return .inProgress
            case .idle, .stopped:
                return .notRunning
            }
        }
    }

    /// Asks the network thread to stop. If that fails, the network is still running, so the phase is restored
    /// and the error is thrown.
    private func requestStop(of thread: ThreadHandle) throws {
        FDBNetwork.stopRequested.store(true, ordering: .relaxed)
        let error = fdb_stop_network()
        if error != 0 {
            FDBNetwork.stopRequested.store(false, ordering: .relaxed)
            phase.withLock { $0 = .running(thread) }
            throw FDBError(code: error)
        }
    }

    private func finishStopping(thread: ThreadHandle) {
        // The C client requires waiting for the network thread to finish, so that nothing it owns is
        // torn down while it is still running.
        pthread_join(thread.pthread, nil)
        phase.withLock { $0 = .stopped }
    }

    /// Stops the FoundationDB network and waits for the network thread to finish. This does nothing if the
    /// network was never started or has already stopped. If another call is already stopping the network, this
    /// waits for that to finish (and stops the network itself if that call failed).
    ///
    /// Everything that uses the client (databases, transactions, and in-flight operations) must be finished
    /// first: afterwards, operations on them fail.
    ///
    /// - Throws: `FDBError` if the network could not be asked to stop. The network is still running then.
    func shutdown() async throws {
        while true {
            switch beginStopping() {
            case .notRunning:
                return
            case .mustStop(let thread):
                try requestStop(of: thread)
                // Wait for the thread to leave `fdb_run_network` without blocking one of the cooperative
                // threads, so the join below returns right away.
                await FDBNetwork.waitForNetworkThreadToExit()
                finishStopping(thread: thread)
                return
            case .inProgress:
                // This only happens when shutdown calls overlap, so polling briefly is fine. After it,
                // look again: the other call may have failed, which puts the network back to running.
                try? await Task.sleep(for: .milliseconds(1))
                await Task.yield()
            }
        }
    }

    /// Stops the FoundationDB network and blocks until the network thread has finished. This is for
    /// contexts that cannot suspend, which is to say the `atexit` handler. It has the same semantics as
    /// ``shutdown()``, except that failures can't be reported.
    func shutdownBlocking() {
        while true {
            switch beginStopping() {
            case .notRunning:
                return
            case .mustStop(let thread):
                do {
                    try requestStop(of: thread)
                } catch {
                    // Nothing useful to do about it while the process is exiting.
                    return
                }
                finishStopping(thread: thread)
                return
            case .inProgress:
                usleep(100)
            }
        }
    }

    private static func waitForNetworkThreadToExit() async {
        await withCheckedContinuation { (continuation: CheckedContinuation<Void, Never>) in
            let alreadyExited = exitSignal.withLock { signal -> Bool in
                if signal.exited { return true }
                signal.waiters.append(continuation)
                return false
            }
            if alreadyExited {
                continuation.resume()
            }
        }
    }

    /// Called by the network thread, as the last thing it does.
    private static func networkThreadDidExit() {
        let waiters = exitSignal.withLock { signal -> [CheckedContinuation<Void, Never>] in
            signal.exited = true
            let waiters = signal.waiters
            signal.waiters = []
            return waiters
        }
        for waiter in waiters {
            waiter.resume()
        }
    }

    /// Sets a network option with an optional byte array value.
    ///
    /// - Parameters:
    ///   - value: Optional byte array value for the option.
    ///   - option: The network option to set.
    /// - Throws: `FDBError` if the option cannot be set.
    func setNetworkOption(to value: [UInt8]? = nil, forOption option: FDB.NetworkOption) throws {
        let error: Int32
        if let value = value {
            error = value.withUnsafeBytes { bytes in
                fdb_network_set_option(
                    FDBNetworkOption(option.rawValue),
                    bytes.bindMemory(to: UInt8.self).baseAddress,
                    Int32(value.count)
                )
            }
        } else {
            error = fdb_network_set_option(FDBNetworkOption(option.rawValue), nil, 0)
        }

        if error != 0 {
            throw FDBError(code: error)
        }
    }

    /// Sets a network option with a string value.
    ///
    /// - Parameters:
    ///   - value: String value for the option (automatically converted to UTF-8 bytes).
    ///   - option: The network option to set.
    /// - Throws: `FDBError` if the option cannot be set.
    func setNetworkOption(to value: String, forOption option: FDB.NetworkOption) throws {
        try setNetworkOption(to: [UInt8](value.utf8), forOption: option)
    }

    /// Sets a network option with an integer value.
    ///
    /// - Parameters:
    ///   - value: Integer value for the option (automatically converted to 64-bit bytes).
    ///   - option: The network option to set.
    /// - Throws: `FDBError` if the option cannot be set.
    func setNetworkOption(to value: Int, forOption option: FDB.NetworkOption) throws {
        let valueBytes = withUnsafeBytes(of: Int64(value)) { [UInt8]($0) }
        try setNetworkOption(to: valueBytes, forOption: option)
    }

    /// Selects the FoundationDB API version.
    ///
    /// - Throws: `FDBError` if the API version cannot be selected, or is below 520.
    ///   Earlier versions use the old versionstamp offset format, which the tuple layer does not support.
    private func selectAPIVersion(_ version: Int32) throws {
        guard apiVersion >= 520 else {
            throw FDBError(.apiVersionInvalid)
        }
        let error = fdb_select_api_version_impl(version, FDB_API_VERSION)
        if error != 0 {
            throw FDBError(code: error)
        }
    }

    /// Sets up the FoundationDB network layer.
    ///
    /// This method must be called before starting the network thread.
    ///
    /// - Throws: `FDBError` if network setup fails or if already set up.
    private func setupNetwork() throws {
        let error = fdb_setup_network()
        if error != 0 {
            throw FDBError(code: error)
        }
    }

    /// Starts the FoundationDB network thread.
    ///
    /// Creates and starts a pthread that runs the FoundationDB network event loop.
    /// The network must be set up before calling this method.
    private func startNetwork() throws -> ThreadHandle {
        #if canImport(Darwin)
            var thread: pthread_t? = nil
        #else
            var thread: pthread_t = 0
        #endif
        let result = pthread_create(&thread, nil, { _ in
            let error = fdb_run_network()
            // A failure while the network was being stopped is not worth taking the process down for: it is
            // already ending, and the one thing that matters, that the thread has finished, is true. This
            // happens at process exit when the C client's own statics were destroyed first (see above).
            if error != 0 && !FDBNetwork.stopRequested.load(ordering: .relaxed) {
                fatalError("Network thread error: \(FDBError(code: error).description)")
            }
            FDBNetwork.networkThreadDidExit()
            return nil
        }, nil)

        if result != 0 {
            throw FDBError(.networkNotSetup)
        }

        #if canImport(Darwin)
            return ThreadHandle(thread!)
        #else
            return ThreadHandle(thread)
        #endif
    }
}
