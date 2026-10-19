/*
 * Copyright © 2026 Lolaf.org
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
package org.lolaf.shardos.primos;

import java.nio.ByteBuffer;
import java.util.concurrent.atomic.AtomicLong;

import lombok.RequiredArgsConstructor;
import org.lolaf.primos.transport.Transport;

/**
 * A primos transport that can be cut, so a node can die the way a crashed process does: without saying it is leaving.
 */
@RequiredArgsConstructor
final class SeverableTransport implements Transport {

    private final Transport delegate;
    private final AtomicLong dropped = new AtomicLong();
    private volatile boolean cut;

    void cut() {
        cut = true;
    }

    @Override
    public void send(int peerId, ByteBuffer datagram) {
        if (cut) {
            dropped.incrementAndGet();
            return;
        }
        delegate.send(peerId, datagram);
    }

    @Override
    public int poll(long timeoutNanos, org.lolaf.primos.transport.DatagramHandler handler) {
        return delegate.poll(timeoutNanos, datagram -> {
            if (!cut) {
                handler.onDatagram(datagram);
            }
        });
    }

    @Override
    public long sendsDropped() {
        return delegate.sendsDropped() + dropped.get();
    }

    @Override
    public void wakeup() {
        delegate.wakeup();
    }

    @Override
    public void confirmSender(int senderId) {
        delegate.confirmSender(senderId);
    }

    @Override
    public void forgetSender(int senderId) {
        delegate.forgetSender(senderId);
    }

    @Override
    public void close() {
        delegate.close();
    }
}
