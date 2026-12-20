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

package org.elasticsearch.plugin.externalknn.es;

import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.PointValues;
import org.elasticsearch.core.Nullable;

import java.io.IOException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Inverts immutable one-dimensional points once for frequently searched segments.
 * No reader, live-doc bits, external hits or scores are retained. Lucene applies the
 * current reader's live-doc mask to the scorer, exactly as for a BKD intersection.
 */
final class SegmentIdLookupCache {
    // Bound both per-query build work and the number of tracked cold fields.
    static final int MAX_POINTS = 262_144;
    private static final int MAX_FIELDS = 4096;
    private static final int MIN_SEARCHES = 8;

    private record Key(IndexReader.CacheKey core, String field) {}

    private static final class Entry {
        final AtomicInteger remainingWork;
        volatile Table table;
        volatile boolean loadingOrDisabled;
        long bytes;

        Entry(int size) {
            remainingWork = new AtomicInteger(size);
        }
    }

    private final ConcurrentHashMap<Key, Entry> entries = new ConcurrentHashMap<>();
    private final long maxBytes;
    private long reservedBytes;

    SegmentIdLookupCache(long maxBytes) {
        this.maxBytes = maxBytes;
    }

    @Nullable
    Table get(@Nullable IndexReader.CacheHelper helper, String field, PointValues points, int candidates) throws IOException {
        long size = points.size();
        if (helper == null || size < 256 || size > MAX_POINTS) {
            return null;
        }
        Key key = new Key(helper.getKey(), field);
        Entry entry = entries.get(key);
        if (entry == null) {
            entry = register(helper, key, (int) size);
            if (entry == null) {
                return null;
            }
        }
        Table table = entry.table;
        if (table != null) {
            return table;
        }

        // Small candidate lists typically touch few BKD leaves. Delay the full pass until
        // the cumulative lookup work justifies it. Other searches keep using BKD while loading.
        int work = (int) Math.min(size / MIN_SEARCHES, (long) candidates * 128);
        if (entry.loadingOrDisabled || entry.remainingWork.addAndGet(-work) > 0) {
            return null;
        }
        if (reserve(key, entry, (int) size) == false) {
            return null;
        }
        try {
            Builder builder = new Builder((int) size);
            points.intersect(builder);
            // Some codecs can visit points out of order. Use the original BKD path for those.
            if (builder.sorted && builder.count == size) {
                entry.table = builder.table;
            }
            return entry.table;
        } finally {
            if (entry.table == null) {
                synchronized (this) {
                    release(entry);
                }
            }
        }
    }

    @Nullable
    private synchronized Entry register(IndexReader.CacheHelper helper, Key key, int size) {
        Entry existing = entries.get(key);
        if (existing != null || entries.size() >= MAX_FIELDS) {
            return existing;
        }
        Entry entry = new Entry(size);
        helper.addClosedListener(ignored -> remove(key));
        entries.put(key, entry);
        return entry;
    }

    private synchronized boolean reserve(Key key, Entry entry, int size) {
        long bytes = (long) size * (Long.BYTES + Integer.BYTES);
        if (entry.loadingOrDisabled || entries.get(key) != entry) {
            return false;
        }
        if (bytes > maxBytes - reservedBytes) {
            entry.remainingWork.set(size);
            return false;
        }
        entry.loadingOrDisabled = true;
        reservedBytes += bytes;
        entry.bytes = bytes;
        return true;
    }

    private synchronized void remove(Key key) {
        Entry entry = entries.remove(key);
        if (entry != null) {
            release(entry);
        }
    }

    private void release(Entry entry) {
        reservedBytes -= entry.bytes;
        entry.bytes = 0;
    }

    record Table(long[] ids, int[] docs) {
        int lowerBound(long target, int from) {
            int hi = ids.length;
            while (from < hi) {
                int mid = (from + hi) >>> 1;
                if (ids[mid] < target) {
                    from = mid + 1;
                } else {
                    hi = mid;
                }
            }
            return from;
        }
    }

    private static final class Builder implements PointValues.IntersectVisitor {
        private final Table table;
        private int count;
        private boolean sorted = true;

        Builder(int size) {
            table = new Table(new long[size], new int[size]);
        }

        @Override
        public void visit(int docID) {
            throw new UnsupportedOperationException("Point values are required");
        }

        @Override
        public void visit(int docID, byte[] packedValue) {
            long value = LongPoint.decodeDimension(packedValue, 0);
            if (count > 0 && table.ids[count - 1] > value) {
                sorted = false;
            }
            table.ids[count] = value;
            table.docs[count++] = docID;
        }

        @Override
        public PointValues.Relation compare(byte[] minPackedValue, byte[] maxPackedValue) {
            return PointValues.Relation.CELL_CROSSES_QUERY;
        }
    }
}
