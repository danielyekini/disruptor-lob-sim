package com.yourorg.orderbook.examples;

import com.lmax.disruptor.RingBuffer;
import com.yourorg.orderbook.disruptor.OrderEvent;
import java.util.ArrayDeque;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Example momentum trading strategy that follows price trends.
 * 
 * Strategy logic:
 * - Tracks recent price movements to identify trends
 * - Enters positions in the direction of momentum
 * - Uses trailing stops to manage risk
 * - Exits on momentum reversal signals
 * 
 * Designed for high-frequency execution with microsecond decision latency.
 */
public class MomentumStrategy {
    private final RingBuffer<OrderEvent> ringBuffer;
    private final AtomicLong orderIdGenerator;
    
    // Strategy parameters
    private final int lookbackPeriod;
    private final double momentumThreshold;
    private final int maxPosition;
    private final double stopLossPercent;
    private final long minHoldTimeNanos;
    
    // Price history for momentum calculation
    private final ArrayDeque<PricePoint> priceHistory;
    private volatile double currentPrice;
    private volatile long lastPriceUpdate;
    
    // Position state
    private volatile int currentPosition; // Positive = long, negative = short
    private volatile double entryPrice;
    private volatile long entryTime;
    private volatile double stopPrice;
    private volatile boolean running;
    
    private static class PricePoint {
        final double price;
        final long timestamp;
        
        PricePoint(double price, long timestamp) {
            this.price = price;
            this.timestamp = timestamp;
        }
    }
    
    public MomentumStrategy(RingBuffer<OrderEvent> ringBuffer, int lookbackPeriod, 
                          double momentumThreshold, int maxPosition, 
                          double stopLossPercent, long minHoldTimeNanos) {
        this.ringBuffer = ringBuffer;
        this.orderIdGenerator = new AtomicLong(2000000); // Start from high number
        
        this.lookbackPeriod = lookbackPeriod;
        this.momentumThreshold = momentumThreshold;
        this.maxPosition = maxPosition;
        this.stopLossPercent = stopLossPercent;
        this.minHoldTimeNanos = minHoldTimeNanos;
        
        this.priceHistory = new ArrayDeque<>(lookbackPeriod);
        this.currentPrice = 0.0;
        this.lastPriceUpdate = 0;
        this.currentPosition = 0;
        this.entryPrice = 0.0;
        this.entryTime = 0;
        this.stopPrice = 0.0;
        this.running = false;
    }
    
    /**
     * Start the momentum strategy
     */
    public void start() {
        running = true;
        System.out.println("Momentum Strategy started");
    }
    
    /**
     * Stop the strategy
     */
    public void stop() {
        running = false;
        
        // Close any open positions
        if (currentPosition != 0) {
            closePosition(System.nanoTime(), "Strategy stop");
        }
        
        System.out.println("Momentum Strategy stopped");
    }
    
    /**
     * Called when a new price update is received
     */
    public void onPriceUpdate(double price, long timestamp) {
        if (!running) return;
        
        synchronized (priceHistory) {
            // Add new price point
            priceHistory.addLast(new PricePoint(price, timestamp));
            
            // Remove old price points beyond lookback period
            while (priceHistory.size() > lookbackPeriod) {
                priceHistory.removeFirst();
            }
            
            currentPrice = price;
            lastPriceUpdate = timestamp;
        }
        
        // Analyze momentum and make trading decisions
        analyzeAndTrade(timestamp);
    }
    
    /**
     * Analyze momentum and execute trading logic
     */
    private void analyzeAndTrade(long timestamp) {
        if (priceHistory.size() < lookbackPeriod) {
            return; // Not enough data yet
        }
        
        double momentum = calculateMomentum();
        double volatility = calculateVolatility();
        
        // Check for exit conditions first
        if (currentPosition != 0) {
            if (shouldExit(momentum, timestamp)) {
                closePosition(timestamp, "Exit signal");
                return;
            }
            
            // Update trailing stop
            updateTrailingStop();
        }
        
        // Check for entry conditions
        if (currentPosition == 0 && Math.abs(momentum) > momentumThreshold) {
            // Strong momentum detected
            boolean goLong = momentum > 0;
            int positionSize = calculatePositionSize(volatility);
            
            if (positionSize > 0) {
                enterPosition(goLong, positionSize, timestamp);
            }
        }
    }
    
    /**
     * Calculate price momentum over the lookback period
     */
    private double calculateMomentum() {
        synchronized (priceHistory) {
            if (priceHistory.size() < 2) return 0.0;
            
            PricePoint first = priceHistory.peekFirst();
            PricePoint last = priceHistory.peekLast();
            
            // Simple momentum: percentage change over period
            return (last.price - first.price) / first.price;
        }
    }
    
    /**
     * Calculate price volatility for position sizing
     */
    private double calculateVolatility() {
        synchronized (priceHistory) {
            if (priceHistory.size() < 3) return 0.01; // Default low volatility
            
            double sum = 0.0;
            double sumSquares = 0.0;
            int count = priceHistory.size();
            
            for (PricePoint point : priceHistory) {
                sum += point.price;
                sumSquares += point.price * point.price;
            }
            
            double mean = sum / count;
            double variance = (sumSquares / count) - (mean * mean);
            
            return Math.sqrt(variance) / mean; // Coefficient of variation
        }
    }
    
    /**
     * Determine if current position should be exited
     */
    private boolean shouldExit(double momentum, long timestamp) {
        // Exit on momentum reversal
        boolean momentumReversed = (currentPosition > 0 && momentum < -momentumThreshold/2) ||
                                  (currentPosition < 0 && momentum > momentumThreshold/2);
        
        // Exit on stop loss
        boolean stopHit = (currentPosition > 0 && currentPrice <= stopPrice) ||
                         (currentPosition < 0 && currentPrice >= stopPrice);
        
        // Exit on minimum hold time + weak momentum
        boolean timeBasedExit = (timestamp - entryTime) > minHoldTimeNanos && 
                               Math.abs(momentum) < momentumThreshold / 3;
        
        return momentumReversed || stopHit || timeBasedExit;
    }
    
    /**
     * Calculate position size based on volatility
     */
    private int calculatePositionSize(double volatility) {
        // Inverse volatility sizing: smaller positions in volatile markets
        double baseSize = maxPosition;
        double volAdjustment = Math.min(0.02 / volatility, 2.0); // Max 2x leverage
        
        return (int) Math.round(baseSize * volAdjustment);
    }
    
    /**
     * Enter a new position
     */
    private void enterPosition(boolean goLong, int size, long timestamp) {
        currentPosition = goLong ? size : -size;
        entryPrice = currentPrice;
        entryTime = timestamp;
        
        // Set initial stop loss
        stopPrice = goLong ? 
            entryPrice * (1.0 - stopLossPercent) : 
            entryPrice * (1.0 + stopLossPercent);
        
        // Submit market order for immediate execution
        submitMarketOrder(generateOrderId(), goLong, size, timestamp);
        
        System.out.printf("Entered position: %s %d @ %.2f, stop: %.2f\n",
            goLong ? "LONG" : "SHORT", size, entryPrice, stopPrice);
    }
    
    /**
     * Close current position
     */
    private void closePosition(long timestamp, String reason) {
        if (currentPosition == 0) return;
        
        boolean sellToClose = currentPosition > 0;
        int closeSize = Math.abs(currentPosition);
        
        // Submit market order to close
        submitMarketOrder(generateOrderId(), !sellToClose, closeSize, timestamp);
        
        double pnl = sellToClose ? 
            (currentPrice - entryPrice) * closeSize :
            (entryPrice - currentPrice) * closeSize;
        
        System.out.printf("Closed position: %s %d @ %.2f, PnL: %.2f (%s)\n",
            sellToClose ? "SELL" : "BUY", closeSize, currentPrice, pnl, reason);
        
        // Reset position state
        currentPosition = 0;
        entryPrice = 0.0;
        entryTime = 0;
        stopPrice = 0.0;
    }
    
    /**
     * Update trailing stop based on current price
     */
    private void updateTrailingStop() {
        if (currentPosition > 0) {
            // Long position: trail stop up only
            double newStop = currentPrice * (1.0 - stopLossPercent);
            if (newStop > stopPrice) {
                stopPrice = newStop;
            }
        } else if (currentPosition < 0) {
            // Short position: trail stop down only
            double newStop = currentPrice * (1.0 + stopLossPercent);
            if (newStop < stopPrice) {
                stopPrice = newStop;
            }
        }
    }
    
    /**
     * Submit a market order
     */
    private void submitMarketOrder(long orderId, boolean isBuy, int quantity, long timestamp) {
        long seq = ringBuffer.next();
        try {
            OrderEvent event = ringBuffer.get(seq);
            event.clear();
            event.type = OrderEvent.Type.MARKET;
            event.orderId = orderId;
            event.isBuy = isBuy;
            event.price = isBuy ? Double.MAX_VALUE : 0.0; // Aggressive pricing
            event.quantity = quantity;
            event.timestamp = timestamp;
        } finally {
            ringBuffer.publish(seq);
        }
    }
    
    /**
     * Generate unique order ID
     */
    private long generateOrderId() {
        return orderIdGenerator.incrementAndGet();
    }
    
    /**
     * Get current strategy statistics
     */
    public String getStats() {
        double unrealizedPnL = 0.0;
        if (currentPosition != 0) {
            unrealizedPnL = currentPosition > 0 ? 
                (currentPrice - entryPrice) * currentPosition :
                (entryPrice - currentPrice) * Math.abs(currentPosition);
        }
        
        return String.format("Momentum Stats - Position: %d, Entry: %.2f, Current: %.2f, " +
                           "Stop: %.2f, Unrealized PnL: %.2f, Running: %s",
            currentPosition, entryPrice, currentPrice, stopPrice, unrealizedPnL, running);
    }
}
