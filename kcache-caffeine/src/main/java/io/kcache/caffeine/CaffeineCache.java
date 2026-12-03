/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.kcache.caffeine;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.Scheduler;
import io.kcache.CacheLoader;
import io.kcache.utils.InMemoryCache;
import java.time.Duration;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * An in-memory cache with bounded size.
 */
public class CaffeineCache<K, V> extends InMemoryCache<K, V> {

    private final com.github.benmanes.caffeine.cache.Cache<K, V> cache;
    private final CacheLoader<K, V> loader;

    public CaffeineCache(Comparator<? super K> comparator) {
        this(null, null, null, comparator);
    }

    public CaffeineCache(
        Integer maximumSize,
        Duration expireAfterWrite,
        CacheLoader<K, V> loader
    ) {
        super();
        this.loader = loader;
        this.cache = createCache(maximumSize, expireAfterWrite);
    }

    public CaffeineCache(
        Integer maximumSize,
        Duration expireAfterWrite,
        CacheLoader<K, V> loader,
        Comparator<? super K> comparator
    ) {
        super(comparator);
        this.loader = loader;
        this.cache = createCache(maximumSize, expireAfterWrite);
    }

    private com.github.benmanes.caffeine.cache.Cache<K, V> createCache(
        Integer maximumSize, Duration expireAfterWrite
    ) {
        // Evictions (size or expiry) are mirrored to the delegate atomically
        // with the removal from the Caffeine cache.  Explicit writes and
        // removals are mirrored via the asMap() compute methods below.
        Caffeine<K, V> caffeine = Caffeine.newBuilder()
            .evictionListener((K key, V value, RemovalCause cause) -> {
                if (key != null && value != null) {
                    delegate().remove(key, value);
                }
            });
        if (maximumSize != null && maximumSize >= 0) {
            caffeine = caffeine.maximumSize(maximumSize);
        }
        if (expireAfterWrite != null && !expireAfterWrite.isNegative()) {
            caffeine = caffeine
                .scheduler(Scheduler.systemScheduler())
                .expireAfterWrite(expireAfterWrite);
        }
        if (loader != null) {
            return caffeine.build(
                key -> {
                    V value = loader.load(key);
                    if (value != null) {
                        delegate().put(key, value);
                    }
                    return value;
                }
            );
        } else {
            return caffeine.build();
        }
    }

    @Override
    public boolean containsKey(final Object key) {
        return get(key) != null;
    }

    @Override
    @SuppressWarnings("unchecked")
    public V get(final Object key) {
        if (loader != null) {
            return ((LoadingCache<K, V>) cache).get((K) key);
        } else {
            return super.get(key);
        }
    }

    @Override
    public V put(final K key, final V value) {
        final V originalValue = get(key);
        write(key, value);
        return originalValue;
    }

    @Override
    public void putAll(Map<? extends K, ? extends V> entries) {
        entries.forEach(this::write);
    }

    @Override
    @SuppressWarnings("unchecked")
    public V remove(final Object key) {
        final V originalValue = get(key);
        if (key != null) {
            delete((K) key);
        }
        return originalValue;
    }

    @Override
    public void clear() {
        // Collect keys from both maps: the delegate holds expired entries that
        // Caffeine's views skip, and Caffeine can hold entries removed from the
        // delegate through subCache()/descendingCache() views.
        Set<K> keys = new HashSet<>(delegate().keySet());
        keys.addAll(cache.asMap().keySet());
        for (K key : keys) {
            delete(key);
        }
    }

    /**
     * Performs any pending maintenance, such as evictions, synchronously.
     */
    void cleanUp() {
        cache.cleanUp();
    }

    private void write(K key, V value) {
        cache.asMap().compute(key, (k, oldValue) -> {
            delegate().put(k, value);
            return value;
        });
    }

    private void delete(K key) {
        // Use compute rather than computeIfPresent, since the latter skips
        // entries that have expired but not yet been evicted, which would
        // leave them in the delegate until maintenance runs.
        cache.asMap().compute(key, (k, oldValue) -> {
            delegate().remove(k);
            return null;
        });
    }
}