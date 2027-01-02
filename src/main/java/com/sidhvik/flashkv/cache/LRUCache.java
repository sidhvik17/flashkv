package com.sidhvik.flashkv.cache;

import java.util.HashMap;
import java.util.Map;
import java.util.function.ToLongBiFunction;

/**
 * Hand-rolled LRU cache: HashMap for O(1) lookup plus an intrusive doubly
 * linked list (with sentinel head/tail) for O(1) recency updates and
 * eviction. Entries are bounded by total weight (bytes in the engine),
 * with O(1) amortized put and O(1) get/remove.
 *
 * Not thread-safe on its own; the engine serializes access.
 */
public final class LRUCache<K, V> {

    private static final class Node<K, V> {
        K key;
        V value;
        long weight;
        Node<K, V> prev;
        Node<K, V> next;
    }

    private final long maxWeight;
    private final ToLongBiFunction<K, V> weigher;
    private final Map<K, Node<K, V>> map = new HashMap<>();
    private final Node<K, V> head = new Node<>();
    private final Node<K, V> tail = new Node<>();
    private long currentWeight = 0;

    /** Creates an entry-count bounded cache where every entry has weight 1. */
    public LRUCache(long maxEntries) {
        this(maxEntries, (key, value) -> 1L);
    }

    /** Creates a weight-bounded cache using {@code weigher} to measure each entry. */
    public LRUCache(long maxWeight, ToLongBiFunction<K, V> weigher) {
        if (maxWeight <= 0) {
            throw new IllegalArgumentException("maxWeight must be positive: " + maxWeight);
        }
        if (weigher == null) {
            throw new IllegalArgumentException("weigher must be non-null");
        }
        this.maxWeight = maxWeight;
        this.weigher = weigher;
        head.next = tail;
        tail.prev = head;
    }

    public V get(K key) {
        Node<K, V> node = map.get(key);
        if (node == null) {
            return null;
        }
        moveToFront(node);
        return node.value;
    }

    public void put(K key, V value) {
        long weight = weigh(key, value);
        if (weight > maxWeight) {
            // Drop any stale entry for this key so callers never read an old value.
            remove(key);
            return;
        }

        Node<K, V> node = map.get(key);
        if (node != null) {
            currentWeight -= node.weight;
            node.value = value;
            node.weight = weight;
            moveToFront(node);
        } else {
            node = new Node<>();
            node.key = key;
            node.value = value;
            node.weight = weight;
            map.put(key, node);
            insertAfterHead(node);
        }

        // Subtract before comparing to avoid long overflow when maxWeight is near Long.MAX_VALUE.
        // The newly inserted/updated node sits at the head with weight <= maxWeight, so it is never evicted.
        while (weight > maxWeight - currentWeight) {
            Node<K, V> lru = tail.prev;
            unlink(lru);
            map.remove(lru.key);
            currentWeight -= lru.weight;
        }
        currentWeight += weight;
    }

    public void remove(K key) {
        Node<K, V> node = map.remove(key);
        if (node != null) {
            unlink(node);
            currentWeight -= node.weight;
        }
    }

    public int size() {
        return map.size();
    }

    public long weight() {
        return currentWeight;
    }

    private long weigh(K key, V value) {
        long weight = weigher.applyAsLong(key, value);
        if (weight < 0) {
            throw new IllegalArgumentException("weight must be non-negative: " + weight);
        }
        return weight;
    }

    private void moveToFront(Node<K, V> node) {
        unlink(node);
        insertAfterHead(node);
    }

    private void insertAfterHead(Node<K, V> node) {
        node.next = head.next;
        node.prev = head;
        head.next.prev = node;
        head.next = node;
    }

    private void unlink(Node<K, V> node) {
        node.prev.next = node.next;
        node.next.prev = node.prev;
    }
}
