package com.corp.mqbridge.dedup;

/**
 * Interface for deduplication key stores.
 * Implementations track message IDs within a TTL window to suppress duplicates.
 */
public interface DedupStore {

    /**
     * Check if a key already exists in the store.
     */
    boolean exists(String key);

    /**
     * Record a key in the store.
     */
    void record(String key);

    /**
     * Get current store size (for metrics).
     */
    long size();

    /**
     * Clear the store.
     */
    void clear();
}
