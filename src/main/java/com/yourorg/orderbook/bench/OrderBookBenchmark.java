package com.yourorg.orderbook.bench;

import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.results.Result;
import org.openjdk.jmh.results.RunResult;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import com.yourorg.orderbook.engine.OrderBook;
import com.yourorg.orderbook.disruptor.DisruptorSetup;
import com.yourorg.orderbook.disruptor.OrderEvent;
import com.lmax.disruptor.RingBuffer;

import java.util.concurrent.TimeUnit;
import java.util.Random;
import java.util.Collection;

@BenchmarkMode({Mode.AverageTime, Mode.SampleTime})
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Benchmark)
@Warmup(iterations = 5, time = 2, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 10, time = 3, timeUnit = TimeUnit.SECONDS)
@Fork(value = 2, jvmArgs = {"-Xms2g", "-Xmx2g", "-XX:+UseG1GC"})
public class OrderBookBenchmark {
    private OrderBook orderBook;
    private DisruptorSetup.DisruptorComponents disruptorComponents;
    private RingBuffer<OrderEvent> ringBuffer;
    private Random random;
    private long orderIdCounter;
    
    private static final double BASE_PRICE = 100.0;
    private static final int PRICE_RANGE = 20; // $80-$120 range
    
    @Setup(Level.Trial)
    public void setupTrial() {
        orderBook = new OrderBook();
        disruptorComponents = DisruptorSetup.startDisruptor(orderBook);
        ringBuffer = disruptorComponents.ringBuffer;
        random = new Random(42); // Fixed seed for reproducibility
        orderIdCounter = 1;
        
        // Pre-populate with realistic order book depth
        populateOrderBook();
    }
    
    @TearDown(Level.Trial)
    public void teardownTrial() {
        if (disruptorComponents != null) {
            disruptorComponents.disruptor.shutdown();
        }
    }
    
    @Setup(Level.Iteration)
    public void setupIteration() {
        // Reset some state for each iteration if needed
        orderIdCounter = Math.max(orderIdCounter, 100000);
    }
    
    private void populateOrderBook() {
        // Add realistic market depth - 50 levels each side
        for (int i = 0; i < 50; i++) {
            double bidPrice = BASE_PRICE - (i * 0.01); // Descending bid prices
            double askPrice = BASE_PRICE + 0.05 + (i * 0.01); // Ascending ask prices
            
            for (int j = 0; j < 5; j++) { // 5 orders per level
                orderBook.addOrder(new OrderBook.Order(
                    orderIdCounter++, true, bidPrice, 
                    random.nextInt(500) + 100, System.nanoTime()));
                orderBook.addOrder(new OrderBook.Order(
                    orderIdCounter++, false, askPrice, 
                    random.nextInt(500) + 100, System.nanoTime()));
            }
        }
    }
    
    @Benchmark
    public void addLimitOrder(Blackhole bh) {
        boolean isBuy = random.nextBoolean();
        double price = isBuy ? 
            BASE_PRICE - random.nextDouble() * PRICE_RANGE/2 : 
            BASE_PRICE + random.nextDouble() * PRICE_RANGE/2;
        int quantity = random.nextInt(1000) + 100;
        
        OrderBook.Order order = new OrderBook.Order(
            orderIdCounter++, isBuy, price, quantity, System.nanoTime());
        
        long startTime = System.nanoTime();
        orderBook.addOrder(order);
        long endTime = System.nanoTime();
        
        bh.consume(endTime - startTime);
    }
    
    @Benchmark
    public void marketOrderWithMatching(Blackhole bh) {
        boolean isBuy = random.nextBoolean();
        // Aggressive pricing to ensure crossing
        double price = isBuy ? BASE_PRICE + 10.0 : BASE_PRICE - 10.0;
        int quantity = random.nextInt(200) + 50;
        
        OrderBook.Order order = new OrderBook.Order(
            orderIdCounter++, isBuy, price, quantity, System.nanoTime());
        
        long startTime = System.nanoTime();
        orderBook.addOrder(order);
        orderBook.match();
        long endTime = System.nanoTime();
        
        bh.consume(endTime - startTime);
    }
    
    @Benchmark
    public void cancelOrder(Blackhole bh) {
        long orderId = 1 + random.nextInt(Math.max(1, (int)orderIdCounter - 1));
        boolean isBuy = random.nextBoolean();
        double price = BASE_PRICE + random.nextGaussian() * 2.0;
        
        long startTime = System.nanoTime();
        orderBook.cancelOrder(orderId, isBuy, price);
        long endTime = System.nanoTime();
        
        bh.consume(endTime - startTime);
    }
    
    @Benchmark
    public void disruptorOrderProcessing(Blackhole bh) {
        boolean isBuy = random.nextBoolean();
        double price = isBuy ? 
            BASE_PRICE - random.nextDouble() * PRICE_RANGE/4 : 
            BASE_PRICE + random.nextDouble() * PRICE_RANGE/4;
        int quantity = random.nextInt(500) + 100;
        
        long startTime = System.nanoTime();
        long seq = ringBuffer.next();
        try {
            OrderEvent event = ringBuffer.get(seq);
            event.type = OrderEvent.Type.LIMIT;
            event.orderId = orderIdCounter++;
            event.isBuy = isBuy;
            event.price = price;
            event.quantity = quantity;
            event.timestamp = startTime;
        } finally {
            ringBuffer.publish(seq);
        }
        long endTime = System.nanoTime();
        
        bh.consume(endTime - startTime);
    }
    
    @Benchmark
    public void fullOrderLifecycle(Blackhole bh) {
        // Complete order lifecycle: add -> partial fill -> cancel remainder
        boolean isBuy = random.nextBoolean();
        double price = BASE_PRICE + (isBuy ? -0.02 : 0.02); // Near market price
        int quantity = random.nextInt(300) + 200;
        long orderId = orderIdCounter++;
        
        long startTime = System.nanoTime();
        
        // Add order
        OrderBook.Order order = new OrderBook.Order(
            orderId, isBuy, price, quantity, startTime);
        orderBook.addOrder(order);
        
        // Try to match
        orderBook.match();
        
        // Cancel any remaining
        orderBook.cancelOrder(orderId, isBuy, price);
        
        long endTime = System.nanoTime();
        bh.consume(endTime - startTime);
    }
    
    /**
     * Main method to run benchmarks and generate detailed latency reports
     */
    public static void main(String[] args) throws RunnerException {
        Options opt = new OptionsBuilder()
            .include(OrderBookBenchmark.class.getSimpleName())
            .build();
        
        Collection<RunResult> results = new Runner(opt).run();
        
        // Print detailed latency statistics
        System.out.println("\n=== LATENCY ANALYSIS ===");
        for (RunResult result : results) {
            Result<?> primaryResult = result.getPrimaryResult();
            System.out.printf("\nBenchmark: %s\n", result.getParams().getBenchmark());
            System.out.printf("Mean: %.2f ns\n", primaryResult.getScore());
            System.out.printf("Error: ±%.2f ns\n", primaryResult.getScoreError());
            
            if (primaryResult.getStatistics() != null) {
                System.out.printf("Min: %.2f ns\n", primaryResult.getStatistics().getMin());
                System.out.printf("P50 (Median): %.2f ns\n", primaryResult.getStatistics().getPercentile(50));
                System.out.printf("P95: %.2f ns\n", primaryResult.getStatistics().getPercentile(95));
                System.out.printf("P99: %.2f ns\n", primaryResult.getStatistics().getPercentile(99));
                System.out.printf("P99.9: %.2f ns\n", primaryResult.getStatistics().getPercentile(99.9));
                System.out.printf("Max: %.2f ns\n", primaryResult.getStatistics().getMax());
                System.out.printf("StdDev: %.2f ns\n", primaryResult.getStatistics().getStandardDeviation());
            }
            
            // Performance targets check
            double meanLatency = primaryResult.getScore();
            double p99Latency = primaryResult.getStatistics() != null ? 
                primaryResult.getStatistics().getPercentile(99) : meanLatency;
            
            System.out.printf("Performance Check: ");
            if (meanLatency < 10000 && p99Latency < 50000) { // <10μs mean, <50μs p99
                System.out.println("PASS ✓");
            } else {
                System.out.printf("FAIL ✗ (Mean: %.1f μs, P99: %.1f μs)\n", 
                    meanLatency/1000, p99Latency/1000);
            }
        }
        
        System.out.println("\n=== JITTER ANALYSIS ===");
        System.out.println("For jitter plots, process the raw benchmark data with external tools.");
        System.out.println("Target: <10μs mean latency, <50μs P99 latency for high-frequency trading.");
    }
} 