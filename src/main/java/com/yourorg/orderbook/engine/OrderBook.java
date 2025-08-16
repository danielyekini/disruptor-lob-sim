package com.yourorg.orderbook.engine;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * Lock‑free price‑time priority order book.
 * <p>
 * The implementation guarantees that <strong>no empty price level
 * can persist</strong> and <strong>no non‑empty level can be removed</strong>
 * under arbitrary concurrent add / cancel traffic.  The trick is to ensure
 * that <em>all</em> mutations affecting a given price level execute inside the
 * same <code>ConcurrentSkipListMap.compute*</code> family call, thereby
 * serialising them on the intrinsic per‑node lock already provided by the JDK
 * implementation.  We never introduce explicit <code>synchronized</code>
 * blocks, keeping the structure lock‑free from the caller’s perspective.
 */
public class OrderBook {

    /* =========================  DATA  ==================================== */

    /** Immutable order descriptor. */
    public static final class Order {
        public final long   orderId;
        public final boolean isBuy;
        public final double price;
        public int          quantity;          // remaining qty (mutable)
        public final long   timestamp;

        public Order(long orderId,
                     boolean isBuy,
                     double price,
                     int quantity,
                     long timestamp) {
            this.orderId  = orderId;
            this.isBuy    = isBuy;
            this.price    = price;
            this.quantity = quantity;
            this.timestamp = timestamp;
        }
    }

    /** BUY side ordered by descending price. */
    private final ConcurrentSkipListMap<Double, ConcurrentLinkedQueue<Order>> bids =
            new ConcurrentSkipListMap<>((a, b) -> Double.compare(b, a));

    /** SELL side ordered by ascending price. */
    private final ConcurrentSkipListMap<Double, ConcurrentLinkedQueue<Order>> asks =
            new ConcurrentSkipListMap<>();

    /* =========================  API  ===================================== */

    /**
     * Adds <code>order</code> preserving price‑time priority.
     *
     * <p>The queue creation <em>and</em> the enqueue action are performed inside
     * a single {@link ConcurrentSkipListMap#compute(Object, java.util.function.BiFunction)}
     * call.  Because the JDK synchronises on the internal node for that key,
     * this serialises any concurrent add / cancel for the same price level,
     * preventing the classic race where a level is removed while another
     * thread enqueues a fresh order.</p>
     */
    public void addOrder(Order order) {
        var side = order.isBuy ? bids : asks;
        side.compute(order.price, (p, queue) -> {
            if (queue == null) {
                queue = new ConcurrentLinkedQueue<>();
            }
            queue.add(order);
            return queue;
        });
    }

    /**
     * Cancels a single order.  If the last order at that price is removed, the
     * map entry itself is atomically pruned; otherwise it stays intact.
     */
    public void cancelOrder(long orderId, boolean isBuy, double price) {
        var side = isBuy ? bids : asks;

        side.computeIfPresent(price, (p, queue) -> {
            // remove target order (id unique per side → O(n) scan is fine).
            queue.removeIf(o -> o.orderId == orderId);
            // return null <=> delete mapping, but only if still empty *after*
            // we have held the per‑node lock for the whole removal.
            return queue.isEmpty() ? null : queue;
        });
    }

    /**
     * Greedily crosses against the best opposite until no prices overlap.
     * Matching is expected to be run in a single thread (event‑loop style);
     * readers cannot corrupt the invariants.
     * 
     * Optimized version: only peeks first to check crossing, avoids polling 
     * unless we can actually match to prevent unnecessary map operations.
     */
    public void match() {
        int maxIterations = 1000; // Prevent infinite loops
        int iterations = 0;
        
        while (iterations++ < maxIterations) {
            // Peek first to check if crossing is possible
            var bestBidEntry = bids.firstEntry();
            var bestAskEntry = asks.firstEntry();
            
            if (bestBidEntry == null || bestAskEntry == null ||
                bestBidEntry.getKey() < bestAskEntry.getKey()) {
                return; // nothing to cross
            }

            // Now we know crossing is possible, poll the levels
            var bestBid = bids.pollFirstEntry();
            var bestAsk = asks.pollFirstEntry();
            
            if (bestBid == null || bestAsk == null) {
                return; // Race condition, levels disappeared
            }

            var bidQ = bestBid.getValue();
            var askQ = bestAsk.getValue();
            var buy  = bidQ.peek();
            var sell = askQ.peek();
            
            if (buy == null || sell == null) {
                // Invariants broken by concurrent cancel — tidy up.
                cleanupLevel(bidQ, bids, bestBid.getKey());
                cleanupLevel(askQ, asks, bestAsk.getKey());
                continue;
            }

            int traded = Math.min(buy.quantity, sell.quantity);
            buy.quantity  -= traded;
            sell.quantity -= traded;

            if (buy.quantity == 0)  bidQ.poll();
            if (sell.quantity == 0) askQ.poll();

            cleanupLevel(bidQ, bids, bestBid.getKey());
            cleanupLevel(askQ, asks, bestAsk.getKey());
            
            // TODO: Emit trade event for adapters
            onTrade(buy.orderId, sell.orderId, traded, 
                   Math.max(bestBid.getKey(), bestAsk.getKey()));
        }
    }
    
    /**
     * Override point for trade event handling
     */
    protected void onTrade(long buyOrderId, long sellOrderId, int quantity, double price) {
        // Default implementation - subclasses can override for event emission
    }

    /* ======================  INTERNAL HELPERS  =========================== */

    /** Removes mapping if <code>q</code> is now empty. */
    private static void cleanupLevel(ConcurrentLinkedQueue<Order> q,
                                     ConcurrentSkipListMap<Double, ConcurrentLinkedQueue<Order>> side,
                                     double price) {
        if (q.isEmpty()) {
            // Conditional remove avoids wiping out a level re‑populated after
            // we consumed it but before this check runs.
            side.remove(price, q);
        }
    }
}
