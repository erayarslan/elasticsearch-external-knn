/*
 * Copyright 2026 Eray Arslan and contributors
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

package org.elasticsearch.plugin.externalknn.http;

import org.elasticsearch.common.settings.MockSecureSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugin.externalknn.engine.ExternalKnnSettings;
import org.elasticsearch.plugin.externalknn.spi.BackendProtocolException;
import org.elasticsearch.test.ESTestCase;

import java.net.http.HttpClient;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

public class HttpClientSupportTests extends ESTestCase {

    private static final class TestProtocolException extends BackendProtocolException {
        TestProtocolException(String message) {
            super(message);
        }
    }

    public void testBoundedSubscriberCompletesFutureBeforeCancellingOnOverflow() {
        BoundedByteArraySubscriber sub = new BoundedByteArraySubscriber(200, 10, true, TestProtocolException::new);
        AtomicBoolean bodyAlreadyCompletedAtCancel = new AtomicBoolean(false);
        AtomicBoolean cancelled = new AtomicBoolean(false);

        sub.onSubscribe(new Flow.Subscription() {
            @Override
            public void request(long n) {}

            @Override
            public void cancel() {
                cancelled.set(true);
                bodyAlreadyCompletedAtCancel.set(sub.getBody().toCompletableFuture().isDone());
            }
        });

        sub.onNext(List.of(ByteBuffer.wrap("0123456789EXTRA".getBytes(StandardCharsets.UTF_8))));

        assertTrue("Subscription must be cancelled on overflow", cancelled.get());
        assertTrue("bodyFuture must complete BEFORE subscription.cancel() runs", bodyAlreadyCompletedAtCancel.get());
        assertThat(sub.overflowError(), notNullValue());
        CompletionException ex = expectThrows(CompletionException.class, () -> sub.getBody().toCompletableFuture().join());
        assertTrue(ex.getCause() instanceof TestProtocolException);
        assertThat(ex.getCause().getMessage(), containsString("[10]"));
    }

    public void testBoundedSubscriberCompletesTruncatedErrorBodyBeforeCancelling() {
        BoundedByteArraySubscriber sub = new BoundedByteArraySubscriber(400, 8, false, TestProtocolException::new);
        AtomicBoolean bodyAlreadyCompletedAtCancel = new AtomicBoolean(false);

        sub.onSubscribe(new Flow.Subscription() {
            @Override
            public void request(long n) {}

            @Override
            public void cancel() {
                bodyAlreadyCompletedAtCancel.set(sub.getBody().toCompletableFuture().isDone());
            }
        });

        sub.onNext(List.of(ByteBuffer.wrap("BAD_REQUEST_LONG_BODY".getBytes(StandardCharsets.UTF_8))));

        assertTrue("bodyFuture must complete BEFORE subscription.cancel() runs", bodyAlreadyCompletedAtCancel.get());
        assertThat(sub.statusCode(), equalTo(400));
        assertThat(sub.overflowError(), nullValue());
        assertThat(new String(sub.truncatedBody(), StandardCharsets.UTF_8), equalTo("BAD_REQU"));
        assertThat(new String(sub.getBody().toCompletableFuture().join(), StandardCharsets.UTF_8), equalTo("BAD_REQU"));
    }

    public void testClientLeaseDefersShutdownUntilInFlightDispatchesRelease() {
        HttpClient mockClient = mock(HttpClient.class);
        HttpClientSupport.ClientLease lease = new HttpClientSupport.ClientLease(mockClient);

        assertTrue(lease.tryAcquireDispatch());
        assertTrue(lease.tryAcquireDispatch());

        lease.markRetired();
        verify(mockClient, never()).shutdown();
        assertFalse(lease.tryAcquireDispatch());

        lease.releaseDispatch();
        verify(mockClient, never()).shutdown();

        lease.releaseDispatch();
        verify(mockClient, times(1)).shutdown();
    }

    public void testExtractOptionalPemBytesDoesNotTreatNonAsciiOrControlBytesAsBlank() {
        // ASCII whitespace only -> treated as unset (null)
        MockSecureSettings blankSecure = new MockSecureSettings();
        blankSecure.setString("external_knn.providers.p.tls.ca_cert", "  \t\r\n  ");
        Settings blankSettings = Settings.builder().setSecureSettings(blankSecure).build();
        assertThat(
            HttpClientSupport.extractOptionalPemBytes(blankSettings, ExternalKnnSettings.PROVIDER_TLS_CA_CERT, "p"),
            nullValue()
        );

        // Non-ASCII UTF-8 bytes (negative signed bytes in Java) must NOT be treated as blank
        MockSecureSettings nonAsciiSecure = new MockSecureSettings();
        nonAsciiSecure.setString("external_knn.providers.p.tls.ca_cert", "\u00E9\u00FC");
        Settings nonAsciiSettings = Settings.builder().setSecureSettings(nonAsciiSecure).build();
        byte[] nonAsciiBytes = HttpClientSupport.extractOptionalPemBytes(nonAsciiSettings, ExternalKnnSettings.PROVIDER_TLS_CA_CERT, "p");
        assertThat(nonAsciiBytes, notNullValue());
        expectThrows(
            IllegalArgumentException.class,
            () -> HttpClientSupport.buildSslContextFromPem(nonAsciiBytes, "external_knn.providers.p.tls.ca_cert")
        );

        // NUL control byte must NOT be treated as blank
        MockSecureSettings nulSecure = new MockSecureSettings();
        nulSecure.setString("external_knn.providers.p.tls.ca_cert", "\u0000");
        Settings nulSettings = Settings.builder().setSecureSettings(nulSecure).build();
        assertThat(
            HttpClientSupport.extractOptionalPemBytes(nulSettings, ExternalKnnSettings.PROVIDER_TLS_CA_CERT, "p"),
            notNullValue()
        );
    }
}
