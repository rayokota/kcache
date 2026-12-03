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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

import java.time.Duration;
import java.util.Comparator;
import org.junit.Test;

public class CaffeineCacheTest {

    @Test
    public void testSizeEvictionRemovesFromDelegate() {
        CaffeineCache<Integer, String> cache =
            new CaffeineCache<>(10, null, null, Comparator.naturalOrder());
        for (int i = 0; i < 100; i++) {
            cache.put(i, "value" + i);
        }
        cache.cleanUp();
        assertEquals(10, cache.size());
    }

    @Test
    public void testExpirationRemovesFromDelegate() throws Exception {
        CaffeineCache<Integer, String> cache =
            new CaffeineCache<>(null, Duration.ofMillis(100), null, Comparator.naturalOrder());
        cache.put(1, "one");
        cache.put(2, "two");
        assertEquals(2, cache.size());
        Thread.sleep(300);
        cache.cleanUp();
        assertTrue(cache.isEmpty());
        assertNull(cache.get(1));
    }

    @Test
    public void testRewriteOfExpiredEntryIsKept() throws Exception {
        CaffeineCache<Integer, String> cache =
            new CaffeineCache<>(null, Duration.ofSeconds(1), null, Comparator.naturalOrder());
        cache.put(1, "one");
        Thread.sleep(1500);
        // The expired entry's eviction notice must not remove the new, equal value
        cache.put(1, "one");
        cache.cleanUp();
        assertEquals("one", cache.get(1));
        assertEquals(1, cache.size());
    }

    @Test
    public void testRemoveAndClear() {
        CaffeineCache<Integer, String> cache =
            new CaffeineCache<>(10, null, null, Comparator.naturalOrder());
        cache.put(1, "one");
        cache.put(2, "two");
        cache.put(3, "three");
        assertEquals("one", cache.remove(1));
        assertNull(cache.get(1));
        assertEquals(2, cache.size());
        cache.clear();
        assertTrue(cache.isEmpty());
    }

    @Test
    public void testRemoveAndClearOfExpiredEntries() throws Exception {
        CaffeineCache<Integer, String> cache =
            new CaffeineCache<>(null, Duration.ofMillis(100), null, Comparator.naturalOrder());
        cache.put(1, "one");
        cache.put(2, "two");
        cache.put(3, "three");
        Thread.sleep(300);
        // Expired entries must be removed from the delegate synchronously,
        // without waiting for Caffeine's maintenance to run
        cache.remove(1);
        assertNull(cache.get(1));
        cache.clear();
        assertTrue(cache.isEmpty());
        assertNull(cache.get(2));
    }
}
