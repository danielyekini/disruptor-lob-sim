package com.yourorg.orderbook.persistence;

import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import com.yourorg.orderbook.disruptor.OrderEvent;

public class QueuePersistence {
    private final ChronicleQueue queue;
    private final ExcerptAppender appender;
    private final ExcerptTailer tailer;

    public QueuePersistence(String path) {
        this.queue = ChronicleQueue.single(path);
        this.appender = queue.acquireAppender();
        this.tailer = queue.createTailer();
    }

    public void writeEvent(OrderEvent event) {
        appender.writeDocument(w -> {
            w.write("type").text(event.type.name());
            w.write("orderId").int64(event.orderId);
            w.write("isBuy").bool(event.isBuy);
            w.write("price").float64(event.price);
            w.write("quantity").int32(event.quantity);
            w.write("timestamp").int64(event.timestamp);
        });
    }

    public OrderEvent readEvent() {
        OrderEvent event = new OrderEvent();
        boolean found = tailer.readDocument(r -> {
            event.type = OrderEvent.Type.valueOf(r.read("type").text());
            event.orderId = r.read("orderId").int64();
            event.isBuy = r.read("isBuy").bool();
            event.price = r.read("price").float64();
            event.quantity = r.read("quantity").int32();
            event.timestamp = r.read("timestamp").int64();
        });
        return found ? event : null;
    }
} 