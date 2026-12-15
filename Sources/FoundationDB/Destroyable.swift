/*
 * Destroyable.swift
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

/// Protocol marking native resources as needing to be destroyed. Objects that originate from the
/// FDB C client are internally referenced counted from within the runtime. At the end of their
/// lifetime, they need to be destroyed in order to free up resources.
///
/// Deinitializers could theoretically be used for this purpose. However, the execution time  for deinitializers
/// is hard to predict. For that reason, `Destroyable` objects should generally be accessed via
/// `with` methods that take a closure. That method is then responsible both for
/// creating the object, the closure performs the user action, and then that method finally cleans
/// up the object by invoking its destroy.
///
/// This protocol is deliberately internal. Calling `destroy` is the responsibility of the library's `with`
/// methods, never of its users: a second call, or any use after the call, would operate on an object the
/// C client may already have freed.
///
/// It is important that the object is not referenced after `destroy` is invoked. Generally, this
/// also means that the closure should not allow the referenced object to escape. This protocol
/// may be modified in the future to imply `~Escapable`.
protocol Destroyable {
    /// Destroy the resources owned by this object. This signals to the underlying
    /// C library that the object's memory can be released. Generally, this will
    /// internally decrement a reference counter, which may result in a decrease
    /// in the amount of memory held.
    consuming func destroy()
}
