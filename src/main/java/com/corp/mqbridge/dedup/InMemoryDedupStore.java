package com.corp.mqbridge.dedup;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;

import java.time.Duration;

/**
 * In-memory deduplication store backed by Caffeine cache with TTL eviction.
 * Suitable for single-instance deployments or when Redis is unavailable.
 */
public class InMemoryDedupStore implements DedupStore {

    private final Cache<String, Boolean> cache;

    public InMemoryDedupStore(int windowMinutes) {
        this.cache = Caffeine.newBuilder()
                .expireAfterWrite(Duration.ofMinutes(windowMinutes))
                .maximumSize(1_000_000)
                .build();
    }

    @Override
    public boolean exists(String key) {
        return cache.getIfPresent(key) != null;
    }

    @Override
    public void record(String key) {
        cache.put(key, Boolean.TRUE);
    }

    @Override
    public long size() {
        cache.cleanUp();
        return cache.estimatedSize();
    }

    @Override
    public void clear() {
        cache.invalidateAll();
    }
}
