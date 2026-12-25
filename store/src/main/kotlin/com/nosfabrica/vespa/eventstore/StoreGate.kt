/*
 * Copyright (c) 2026 NosFabrica
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of
 * this software and associated documentation files (the "Software"), to deal in
 * the Software without restriction, including without limitation the rights to use,
 * copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the
 * Software, and to permit persons to whom the Software is furnished to do so,
 * subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
 * FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
 * COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN
 * AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION
 * WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 */
package com.nosfabrica.vespa.eventstore

import com.nosfabrica.vespa.eventstore.engine.client.EngineGate
import com.nosfabrica.vespa.eventstore.engine.client.EngineGateSettings
import com.nosfabrica.vespa.eventstore.engine.client.PartialAnswer

/** The facade's names for the engine's readiness gate, so a consumer need not reach into the engine. */
typealias StoreGateSettings = EngineGateSettings

typealias StoreGateState = EngineGate.State

typealias StoreHold = EngineGate.Hold

/** Whether [this], or what it wraps, is a read the store's gate never sent: the engine is reloading, so ask again later. */
fun Throwable.isStoreNotReady(): Boolean = generateSequence(this) { it.cause }.take(8).any { it is PartialAnswer && it.degradation == PartialAnswer.NOT_READY }
