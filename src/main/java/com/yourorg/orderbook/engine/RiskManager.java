package com.yourorg.orderbook.engine;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicInteger;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * High-performance risk management system with configurable throttles.
 * Designed for ultra-low latency trading systems with nanosecond precision.
 * 
 * Risk controls:
 * - Order rate limiting (orders per second per client)
 * - Position limits (max long/short position per symbol)
 * - Notional limits (max dollar exposure per client)
 * - Price deviation checks (max % deviation from reference price)
 * - Duplicate order detection
 * 
 * All checks are lock-free for optimal performance.
 */
public class RiskManager {
    
    // Risk configuration
    private final int maxOrdersPerSecond;
    private final double maxPositionSize;
    private final double maxNotionalExposure;
    private final double maxPriceDeviation; // percentage
    private final long duplicateOrderWindowNanos;
    
    // Risk tracking structures (lock-free)
    private final ConcurrentHashMap<String, ClientRiskState> clientRiskMap;
    private final ConcurrentHashMap<String, AtomicLong> symbolPositions;
    private final ConcurrentHashMap<String, Double> lastKnownPrices;
    private final ConcurrentHashMap<OrderKey, Long> recentOrders; // For duplicate detection
    
    public static class RiskViolation extends Exception {
        public final RiskType type;
        public final String details;
        
        public RiskViolation(RiskType type, String details) {
            super(type + ": " + details);
            this.type = type;
            this.details = details;
        }
    }
    
    public enum RiskType {
        ORDER_RATE_LIMIT,
        POSITION_LIMIT,
        NOTIONAL_LIMIT,
        PRICE_DEVIATION,
        DUPLICATE_ORDER,
        INVALID_ORDER
    }
    
    /**
     * Client-specific risk state with atomic counters for thread safety
     */
    private static class ClientRiskState {
        final AtomicInteger orderCount = new AtomicInteger(0);
        final AtomicLong lastResetTime = new AtomicLong(System.nanoTime());
        final AtomicLong totalNotional = new AtomicLong(0); // In cents to avoid floating point
        final AtomicLong lastOrderTime = new AtomicLong(0);
    }
    
    /**
     * Composite key for duplicate order detection
     */
    private static class OrderKey {
        final String clientId;
        final String symbol;
        final double price;
        final int quantity;
        final boolean isBuy;
        final int hashCode;
        
        OrderKey(String clientId, String symbol, double price, int quantity, boolean isBuy) {
            this.clientId = clientId;
            this.symbol = symbol;
            this.price = price;
            this.quantity = quantity;
            this.isBuy = isBuy;
            this.hashCode = computeHashCode();
        }
        
        private int computeHashCode() {
            int result = clientId.hashCode();
            result = 31 * result + symbol.hashCode();
            result = 31 * result + Double.hashCode(price);
            result = 31 * result + quantity;
            result = 31 * result + Boolean.hashCode(isBuy);
            return result;
        }
        
        @Override
        public boolean equals(Object obj) {
            if (this == obj) return true;
            if (!(obj instanceof OrderKey)) return false;
            OrderKey other = (OrderKey) obj;
            return clientId.equals(other.clientId) &&
                   symbol.equals(other.symbol) &&
                   Double.compare(price, other.price) == 0 &&
                   quantity == other.quantity &&
                   isBuy == other.isBuy;
        }
        
        @Override
        public int hashCode() {
            return hashCode;
        }
    }
    
    public RiskManager(int maxOrdersPerSecond, double maxPositionSize, 
                      double maxNotionalExposure, double maxPriceDeviation) {
        this.maxOrdersPerSecond = maxOrdersPerSecond;
        this.maxPositionSize = maxPositionSize;
        this.maxNotionalExposure = maxNotionalExposure;
        this.maxPriceDeviation = maxPriceDeviation;
        this.duplicateOrderWindowNanos = 1_000_000_000L; // 1 second window
        
        this.clientRiskMap = new ConcurrentHashMap<>();
        this.symbolPositions = new ConcurrentHashMap<>();
        this.lastKnownPrices = new ConcurrentHashMap<>();
        this.recentOrders = new ConcurrentHashMap<>();
        
        // Start cleanup thread for expired entries
        startCleanupThread();
    }
    
    /**
     * Fast risk check for order acceptance (optimized for hot path)
     * Returns null if order passes all checks, otherwise returns violation details
     */
    public RiskViolation checkOrder(String clientId, String symbol, double price, 
                                   int quantity, boolean isBuy, long timestamp) {
        
        // Basic validation
        if (quantity <= 0 || price <= 0) {
            return new RiskViolation(RiskType.INVALID_ORDER, 
                "Invalid quantity or price: qty=" + quantity + " price=" + price);
        }
        
        // Get or create client risk state
        ClientRiskState clientState = clientRiskMap.computeIfAbsent(clientId, 
            k -> new ClientRiskState());
        
        // 1. Order rate limiting check
        RiskViolation rateViolation = checkOrderRate(clientState, timestamp);
        if (rateViolation != null) return rateViolation;
        
        // 2. Duplicate order check (very fast with hash lookup)
        RiskViolation duplicateViolation = checkDuplicateOrder(clientId, symbol, price, quantity, isBuy, timestamp);
        if (duplicateViolation != null) return duplicateViolation;
        
        // 3. Position limit check
        RiskViolation positionViolation = checkPositionLimit(symbol, quantity, isBuy);
        if (positionViolation != null) return positionViolation;
        
        // 4. Notional exposure check
        RiskViolation notionalViolation = checkNotionalLimit(clientState, price, quantity);
        if (notionalViolation != null) return notionalViolation;
        
        // 5. Price deviation check (if reference price available)
        RiskViolation priceViolation = checkPriceDeviation(symbol, price);
        if (priceViolation != null) return priceViolation;
        
        // All checks passed - update risk state
        updateRiskState(clientState, clientId, symbol, price, quantity, isBuy, timestamp);
        
        return null; // Order accepted
    }
    
    private RiskViolation checkOrderRate(ClientRiskState clientState, long timestamp) {
        long currentTime = timestamp;
        long lastReset = clientState.lastResetTime.get();
        
        // Reset counter if more than 1 second has passed
        if (currentTime - lastReset > 1_000_000_000L) { // 1 second in nanos
            if (clientState.lastResetTime.compareAndSet(lastReset, currentTime)) {
                clientState.orderCount.set(0);
            }
        }
        
        int currentCount = clientState.orderCount.incrementAndGet();
        if (currentCount > maxOrdersPerSecond) {
            return new RiskViolation(RiskType.ORDER_RATE_LIMIT, 
                "Exceeded order rate: " + currentCount + " > " + maxOrdersPerSecond);
        }
        
        return null;
    }
    
    private RiskViolation checkDuplicateOrder(String clientId, String symbol, double price, 
                                            int quantity, boolean isBuy, long timestamp) {
        OrderKey key = new OrderKey(clientId, symbol, price, quantity, isBuy);
        Long lastTime = recentOrders.get(key);
        
        if (lastTime != null && (timestamp - lastTime) < duplicateOrderWindowNanos) {
            return new RiskViolation(RiskType.DUPLICATE_ORDER, 
                "Duplicate order within " + (duplicateOrderWindowNanos / 1_000_000) + "ms");
        }
        
        return null;
    }
    
    private RiskViolation checkPositionLimit(String symbol, int quantity, boolean isBuy) {
        AtomicLong position = symbolPositions.computeIfAbsent(symbol, k -> new AtomicLong(0));
        
        long currentPosition = position.get();
        long newPosition = currentPosition + (isBuy ? quantity : -quantity);
        
        if (Math.abs(newPosition) > maxPositionSize) {
            return new RiskViolation(RiskType.POSITION_LIMIT, 
                String.format("Position limit exceeded: current=%d, new=%d, limit=%.0f", 
                    currentPosition, newPosition, maxPositionSize));
        }
        
        return null;
    }
    
    private RiskViolation checkNotionalLimit(ClientRiskState clientState, double price, int quantity) {
        long notionalCents = Math.round(price * quantity * 100); // Convert to cents
        long currentNotional = clientState.totalNotional.get();
        long newNotional = currentNotional + notionalCents;
        
        if (newNotional > maxNotionalExposure * 100) { // maxNotionalExposure is in dollars
            return new RiskViolation(RiskType.NOTIONAL_LIMIT, 
                String.format("Notional limit exceeded: current=$%.2f, new=$%.2f, limit=$%.2f", 
                    currentNotional / 100.0, newNotional / 100.0, maxNotionalExposure));
        }
        
        return null;
    }
    
    private RiskViolation checkPriceDeviation(String symbol, double price) {
        Double lastPrice = lastKnownPrices.get(symbol);
        if (lastPrice == null) {
            // No reference price yet, allow order
            return null;
        }
        
        double deviation = Math.abs(price - lastPrice) / lastPrice;
        if (deviation > maxPriceDeviation) {
            return new RiskViolation(RiskType.PRICE_DEVIATION, 
                String.format("Price deviation %.2f%% exceeds limit %.2f%% (last=%.2f, new=%.2f)", 
                    deviation * 100, maxPriceDeviation * 100, lastPrice, price));
        }
        
        return null;
    }
    
    private void updateRiskState(ClientRiskState clientState, String clientId, String symbol, 
                               double price, int quantity, boolean isBuy, long timestamp) {
        // Update last order time
        clientState.lastOrderTime.set(timestamp);
        
        // Update notional exposure
        long notionalCents = Math.round(price * quantity * 100);
        clientState.totalNotional.addAndGet(notionalCents);
        
        // Update position
        AtomicLong position = symbolPositions.computeIfAbsent(symbol, k -> new AtomicLong(0));
        position.addAndGet(isBuy ? quantity : -quantity);
        
        // Update last known price
        lastKnownPrices.put(symbol, price);
        
        // Record for duplicate detection
        OrderKey key = new OrderKey(clientId, symbol, price, quantity, isBuy);
        recentOrders.put(key, timestamp);
    }
    
    /**
     * Called when an order is filled to update positions
     */
    public void onOrderFilled(String symbol, int quantity, boolean isBuy, double price) {
        // Position is already updated in updateRiskState during order acceptance
        // This could be used for additional post-trade risk monitoring
    }
    
    /**
     * Called when an order is cancelled to reverse risk state changes
     */
    public void onOrderCancelled(String clientId, String symbol, int quantity, boolean isBuy, double price) {
        ClientRiskState clientState = clientRiskMap.get(clientId);
        if (clientState != null) {
            // Reverse notional exposure
            long notionalCents = Math.round(price * quantity * 100);
            clientState.totalNotional.addAndGet(-notionalCents);
        }
        
        // Reverse position
        AtomicLong position = symbolPositions.get(symbol);
        if (position != null) {
            position.addAndGet(isBuy ? -quantity : quantity);
        }
    }
    
    /**
     * Background cleanup thread to remove expired entries
     */
    private void startCleanupThread() {
        Thread cleanupThread = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    Thread.sleep(10000); // Cleanup every 10 seconds
                    cleanupExpiredEntries();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }, "RiskManager-Cleanup");
        
        cleanupThread.setDaemon(true);
        cleanupThread.start();
    }
    
    private void cleanupExpiredEntries() {
        long currentTime = System.nanoTime();
        long expireTime = currentTime - duplicateOrderWindowNanos;
        
        // Remove expired duplicate order entries
        recentOrders.entrySet().removeIf(entry -> entry.getValue() < expireTime);
        
        // Reset notional exposure for clients with old activity (daily reset)
        long dayInNanos = 24L * 60 * 60 * 1_000_000_000L;
        clientRiskMap.values().forEach(state -> {
            if (currentTime - state.lastOrderTime.get() > dayInNanos) {
                state.totalNotional.set(0);
            }
        });
    }
    
    /**
     * Get current risk statistics for monitoring
     */
    public String getRiskStats() {
        return String.format("Risk Stats - Clients: %d, Symbols: %d, Recent Orders: %d", 
            clientRiskMap.size(), symbolPositions.size(), recentOrders.size());
    }
}
