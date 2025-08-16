package com.yourorg.orderbook.examples;

import com.lmax.disruptor.RingBuffer;
import com.yourorg.orderbook.disruptor.OrderEvent;
import com.yourorg.orderbook.engine.OrderBook;
import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Example market making strategy that maintains bid/offer spreads.
 * 
 * Strategy behavior:
 * - Continuously quotes both bid and offer prices
 * - Adjusts quotes based on market conditions
 * - Manages inventory to avoid excessive position buildup
 * - Implements basic risk controls
 * 
 * Performance optimized for high-frequency operation.
 */
public class MarketMakingStrategy {
    private final RingBuffer<OrderEvent> ringBuffer;
    private final Random random;
    private final AtomicLong orderIdGenerator;
    
    // Strategy parameters
    private final double basePrice;
    private final double spreadWidth;
    private final int quoteSize;
    private final double inventoryLimit;
    private final long quoteIntervalNanos;
    
    // Strategy state
    private volatile double currentBid;
    private volatile double currentOffer;
    private volatile long lastQuoteTime;
    private volatile long currentInventory; // Positive = long, negative = short
    private volatile boolean running;
    
    public MarketMakingStrategy(RingBuffer<OrderEvent> ringBuffer, 
                               double basePrice, double spreadWidth, int quoteSize,
                               double inventoryLimit, long quoteIntervalNanos) {
        this.ringBuffer = ringBuffer;
        this.random = new Random();
        this.orderIdGenerator = new AtomicLong(1000000); // Start from high number
        
        this.basePrice = basePrice;
        this.spreadWidth = spreadWidth;
        this.quoteSize = quoteSize;
        this.inventoryLimit = inventoryLimit;
        this.quoteIntervalNanos = quoteIntervalNanos;
        
        this.currentBid = basePrice - spreadWidth / 2;
        this.currentOffer = basePrice + spreadWidth / 2;
        this.lastQuoteTime = 0;
        this.currentInventory = 0;
        this.running = false;
    }
    
    /**
     * Start the market making strategy
     */
    public void start() {
        running = true;
        Thread strategyThread = new Thread(this::runStrategy, "MarketMaker");
        strategyThread.setDaemon(true);
        strategyThread.start();
        System.out.println("Market Making Strategy started");
    }
    
    /**
     * Stop the strategy
     */
    public void stop() {
        running = false;
        System.out.println("Market Making Strategy stopped");
    }
    
    /**
     * Main strategy loop
     */
    private void runStrategy() {
        while (running) {
            try {
                long currentTime = System.nanoTime();
                
                // Check if it's time to update quotes
                if (currentTime - lastQuoteTime >= quoteIntervalNanos) {
                    updateQuotes(currentTime);
                    lastQuoteTime = currentTime;
                }
                
                // Manage inventory if needed
                manageInventory(currentTime);
                
                // Brief pause to prevent excessive CPU usage
                Thread.sleep(0, 100000); // 0.1ms
                
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                System.err.println("Strategy error: " + e.getMessage());
            }
        }
    }
    
    /**
     * Update bid/offer quotes based on current market conditions
     */
    private void updateQuotes(long timestamp) {
        // Add some randomness to simulate market dynamics
        double priceAdjustment = (random.nextGaussian() * 0.01); // 1 cent std dev
        double midPrice = basePrice + priceAdjustment;
        
        // Adjust spread based on inventory (wider spread when heavily positioned)
        double inventoryPenalty = Math.abs(currentInventory) / inventoryLimit * 0.02; // Max 2 cent penalty
        double adjustedSpread = spreadWidth + inventoryPenalty;
        
        // Skew quotes based on inventory (lean away from inventory)
        double inventorySkew = (currentInventory / inventoryLimit) * 0.01; // Max 1 cent skew
        
        double newBid = midPrice - adjustedSpread / 2 - inventorySkew;
        double newOffer = midPrice + adjustedSpread / 2 - inventorySkew;
        
        // Round to tick size (e.g., pennies)
        newBid = Math.round(newBid * 100.0) / 100.0;
        newOffer = Math.round(newOffer * 100.0) / 100.0;
        
        // Cancel old quotes if they exist (simplified - real system would track order IDs)
        if (currentBid > 0) {
            cancelOrder(generateOrderId(), true, currentBid, timestamp);
        }
        if (currentOffer > 0) {
            cancelOrder(generateOrderId(), false, currentOffer, timestamp);
        }
        
        // Submit new quotes
        submitLimitOrder(generateOrderId(), true, newBid, quoteSize, timestamp);
        submitLimitOrder(generateOrderId(), false, newOffer, quoteSize, timestamp);
        
        currentBid = newBid;
        currentOffer = newOffer;
        
        System.out.printf("Updated quotes: %.2f @ %d x %d @ %.2f (inventory: %d)\n", 
            newBid, quoteSize, quoteSize, newOffer, currentInventory);
    }
    
    /**
     * Manage inventory to prevent excessive buildup
     */
    private void manageInventory(long timestamp) {
        double inventoryRatio = Math.abs(currentInventory) / inventoryLimit;
        
        // If inventory is getting high, place aggressive orders to reduce it
        if (inventoryRatio > 0.8) {
            int reduceQuantity = (int) Math.abs(currentInventory) / 4; // Reduce by 25%
            boolean sellToReduce = currentInventory > 0; // Sell if long, buy if short
            
            // Aggressive pricing to ensure execution
            double aggressivePrice = sellToReduce ? 
                currentBid - 0.05 :  // Sell below bid
                currentOffer + 0.05; // Buy above offer
            
            submitLimitOrder(generateOrderId(), !sellToReduce, aggressivePrice, 
                           reduceQuantity, timestamp);
            
            System.out.printf("Inventory management: %s %d @ %.2f (inventory: %d)\n",
                sellToReduce ? "SELL" : "BUY", reduceQuantity, aggressivePrice, currentInventory);
        }
    }
    
    /**
     * Submit a limit order to the order book
     */
    private void submitLimitOrder(long orderId, boolean isBuy, double price, int quantity, long timestamp) {
        long seq = ringBuffer.next();
        try {
            OrderEvent event = ringBuffer.get(seq);
            event.clear();
            event.type = OrderEvent.Type.LIMIT;
            event.orderId = orderId;
            event.isBuy = isBuy;
            event.price = price;
            event.quantity = quantity;
            event.timestamp = timestamp;
        } finally {
            ringBuffer.publish(seq);
        }
    }
    
    /**
     * Cancel an existing order
     */
    private void cancelOrder(long orderId, boolean isBuy, double price, long timestamp) {
        long seq = ringBuffer.next();
        try {
            OrderEvent event = ringBuffer.get(seq);
            event.clear();
            event.type = OrderEvent.Type.CANCEL;
            event.orderId = orderId;
            event.isBuy = isBuy;
            event.price = price;
            event.quantity = 0;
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
     * Called when an order is filled (would be integrated with order book events)
     */
    public void onOrderFilled(long orderId, boolean wasBuy, int filledQuantity, double price) {
        // Update inventory based on fill
        currentInventory += wasBuy ? filledQuantity : -filledQuantity;
        
        System.out.printf("Order filled: %s %d @ %.2f, new inventory: %d\n",
            wasBuy ? "BUY" : "SELL", filledQuantity, price, currentInventory);
    }
    
    /**
     * Get current strategy statistics
     */
    public String getStats() {
        return String.format("MarketMaker Stats - Bid: %.2f, Offer: %.2f, Inventory: %d, Running: %s",
            currentBid, currentOffer, currentInventory, running);
    }
}
