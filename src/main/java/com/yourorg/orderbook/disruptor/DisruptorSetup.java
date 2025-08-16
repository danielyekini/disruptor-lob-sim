package com.yourorg.orderbook.disruptor;

import com.lmax.disruptor.dsl.Disruptor;
import com.lmax.disruptor.RingBuffer;
import com.yourorg.orderbook.engine.OrderBook;
import java.util.concurrent.Executors;

public class DisruptorSetup {
    public static class DisruptorComponents {
        public final Disruptor<OrderEvent> disruptor;
        public final RingBuffer<OrderEvent> ringBuffer;
        public DisruptorComponents(Disruptor<OrderEvent> disruptor, RingBuffer<OrderEvent> ringBuffer) {
            this.disruptor = disruptor;
            this.ringBuffer = ringBuffer;
        }
    }
    public static DisruptorComponents startDisruptor(OrderBook orderBook) {
        // Increased ring buffer size for better throughput
        // Must be power of 2 for optimal performance
        int bufferSize = 8192; 
        Disruptor<OrderEvent> disruptor = new Disruptor<>(OrderEvent::new, bufferSize, Executors.defaultThreadFactory());
        disruptor.handleEventsWith(new OrderEventHandler(orderBook));
        disruptor.start();
        return new DisruptorComponents(disruptor, disruptor.getRingBuffer());
    }
} 