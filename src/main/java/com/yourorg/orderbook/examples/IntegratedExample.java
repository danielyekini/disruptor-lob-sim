package com.yourorg.orderbook.examples;

import com.yourorg.orderbook.engine.OrderBook;
import com.yourorg.orderbook.adapters.CsvOutputAdapter;
import com.yourorg.orderbook.disruptor.DisruptorSetup;
import com.yourorg.orderbook.lobster.LobsterReplay;
import com.yourorg.orderbook.adapters.FixAdapter;
import com.yourorg.orderbook.adapters.ItchAdapter;
import java.io.IOException;
import java.util.concurrent.TimeUnit;

/**
 * Integrated example demonstrating the complete disruptor-based order book system.
 * 
 * This example shows:
 * - Order book with CSV output
 * - FIX and ITCH protocol adapters
 * - Market making and momentum strategies
 * - Risk management integration
 * - LOBSTER data replay
 * - Performance monitoring
 * 
 * Designed to showcase the full capabilities for benchmarking.
 */
public class IntegratedExample {
    
    public static void main(String[] args) throws Exception {
        System.out.println("=== Disruptor Order Book - Integrated Example ===");
        
        // Initialize order book with CSV output
        CsvOutputAdapter orderBook = new CsvOutputAdapter("trades.csv", "orders.csv");
        
        // Setup disruptor
        var disruptorComponents = DisruptorSetup.startDisruptor(orderBook);
        var ringBuffer = disruptorComponents.ringBuffer;
        
        // Start protocol adapters
        FixAdapter fixAdapter = new FixAdapter(ringBuffer, 7001);
        ItchAdapter itchAdapter = new ItchAdapter(ringBuffer, 7002);
        
        fixAdapter.start();
        itchAdapter.start();
        
        // Initialize trading strategies
        MarketMakingStrategy marketMaker = new MarketMakingStrategy(
            ringBuffer, 
            100.0,    // Base price
            0.04,     // 4 cent spread
            100,      // 100 share quotes
            10000,    // 10k share inventory limit
            1_000_000 // 1ms quote interval
        );
        
        MomentumStrategy momentumTrader = new MomentumStrategy(
            ringBuffer,
            20,       // 20 tick lookback
            0.001,    // 0.1% momentum threshold
            1000,     // 1000 share max position
            0.005,    // 0.5% stop loss
            10_000_000_000L // 10 second min hold time
        );
        
        // Start strategies
        marketMaker.start();
        momentumTrader.start();
        
        // Create performance monitor
        PerformanceMonitor monitor = new PerformanceMonitor(disruptorComponents.disruptor);
        monitor.start();
        
        // Run LOBSTER data replay if available
        String csvFile = args.length > 0 ? args[0] : "lobster-data/sample.csv";
        System.out.println("Starting data replay from: " + csvFile);
        
        try {
            LobsterReplay replay = new LobsterReplay(ringBuffer, csvFile);
            
            // Simulate price updates for strategies
            Thread priceSimulator = new Thread(() -> simulatePriceUpdates(momentumTrader));
            priceSimulator.setDaemon(true);
            priceSimulator.start();
            
            // Run replay
            replay.replay();
            
            // Let strategies run for a bit after replay
            System.out.println("Replay complete. Letting strategies run for 10 seconds...");
            Thread.sleep(10000);
            
        } catch (Exception e) {
            System.err.println("Replay failed: " + e.getMessage());
            System.out.println("Running without LOBSTER data for 30 seconds...");
            
            // Simulate market activity without LOBSTER data
            Thread simulator = new Thread(() -> simulateMarketActivity(ringBuffer, momentumTrader));
            simulator.start();
            simulator.join(30000);
        }
        
        // Print final statistics
        printFinalStats(marketMaker, momentumTrader, monitor, orderBook);
        
        // Cleanup
        marketMaker.stop();
        momentumTrader.stop();
        monitor.stop();
        fixAdapter.stop();
        itchAdapter.stop();
        orderBook.shutdown();
        disruptorComponents.disruptor.shutdown();
        
        System.out.println("=== Example Complete ===");
    }
    
    /**
     * Simulate price updates for momentum strategy testing
     */
    private static void simulatePriceUpdates(MomentumStrategy strategy) {
        double price = 100.0;
        double trend = 0.001; // 0.1% per update
        
        while (!Thread.currentThread().isInterrupted()) {
            try {
                // Add some random walk with trend
                price += (Math.random() - 0.5) * 0.01 + trend;
                
                // Occasionally reverse trend
                if (Math.random() < 0.01) {
                    trend = -trend;
                }
                
                strategy.onPriceUpdate(price, System.nanoTime());
                
                Thread.sleep(100); // 100ms between updates
                
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }
    
    /**
     * Simulate market activity when LOBSTER data is not available
     */
    private static void simulateMarketActivity(com.lmax.disruptor.RingBuffer<com.yourorg.orderbook.disruptor.OrderEvent> ringBuffer, 
                                             MomentumStrategy strategy) {
        long orderId = 500000;
        double basePrice = 100.0;
        
        for (int i = 0; i < 1000; i++) {
            try {
                // Simulate random orders
                boolean isBuy = Math.random() < 0.5;
                double price = basePrice + (Math.random() - 0.5) * 2.0; // ±$1 range
                int quantity = (int)(Math.random() * 500) + 100;
                
                long seq = ringBuffer.next();
                try {
                    var event = ringBuffer.get(seq);
                    event.clear();
                    event.type = com.yourorg.orderbook.disruptor.OrderEvent.Type.LIMIT;
                    event.orderId = orderId++;
                    event.isBuy = isBuy;
                    event.price = price;
                    event.quantity = quantity;
                    event.timestamp = System.nanoTime();
                } finally {
                    ringBuffer.publish(seq);
                }
                
                // Update momentum strategy with price
                strategy.onPriceUpdate(price, System.nanoTime());
                
                Thread.sleep(10); // 10ms between orders
                
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }
    
    /**
     * Print final performance statistics
     */
    private static void printFinalStats(MarketMakingStrategy marketMaker, 
                                       MomentumStrategy momentumTrader,
                                       PerformanceMonitor monitor,
                                       CsvOutputAdapter orderBook) {
        System.out.println("\n=== FINAL STATISTICS ===");
        System.out.println(marketMaker.getStats());
        System.out.println(momentumTrader.getStats());
        System.out.println(monitor.getStats());
        System.out.printf("CSV Queue Status - Trade: %d, Order: %d\n", 
            orderBook.getTradeQueueSize(), orderBook.getOrderQueueSize());
        
        System.out.println("\n=== OUTPUT FILES ===");
        System.out.println("Trade data: trades.csv");
        System.out.println("Order data: orders.csv");
        System.out.println("Use these files for post-analysis and jitter plots");
    }
    
    /**
     * Performance monitoring helper class
     */
    private static class PerformanceMonitor {
        private final com.lmax.disruptor.dsl.Disruptor<?> disruptor;
        private volatile boolean running;
        private long startTime;
        private long messageCount;
        
        PerformanceMonitor(com.lmax.disruptor.dsl.Disruptor<?> disruptor) {
            this.disruptor = disruptor;
            this.running = false;
            this.startTime = 0;
            this.messageCount = 0;
        }
        
        void start() {
            running = true;
            startTime = System.nanoTime();
            
            Thread monitorThread = new Thread(() -> {
                while (running) {
                    try {
                        Thread.sleep(5000); // Report every 5 seconds
                        reportStats();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }, "Performance-Monitor");
            
            monitorThread.setDaemon(true);
            monitorThread.start();
        }
        
        void stop() {
            running = false;
        }
        
        private void reportStats() {
            long elapsed = System.nanoTime() - startTime;
            double seconds = elapsed / 1_000_000_000.0;
            
            // Note: In a real implementation, you'd track actual message counts
            // This is a simplified version for demonstration
            
            System.out.printf("Performance: %.1f seconds elapsed, Est. throughput: %.0f msg/sec\n", 
                seconds, messageCount / seconds);
        }
        
        String getStats() {
            long elapsed = System.nanoTime() - startTime;
            double seconds = elapsed / 1_000_000_000.0;
            return String.format("Monitor - Runtime: %.1f seconds", seconds);
        }
    }
}
