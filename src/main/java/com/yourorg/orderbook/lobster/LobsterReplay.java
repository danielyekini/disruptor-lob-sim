package com.yourorg.orderbook.lobster;

import com.lmax.disruptor.RingBuffer;
import com.yourorg.orderbook.disruptor.OrderEvent;
import com.opencsv.CSVReader;
import java.io.FileReader;
import java.util.concurrent.TimeUnit;

public class LobsterReplay {
    private final RingBuffer<OrderEvent> ringBuffer;
    private final String csvFile;

    public LobsterReplay(RingBuffer<OrderEvent> ringBuffer, String csvFile) {
        this.ringBuffer = ringBuffer;
        this.csvFile = csvFile;
    }

    private OrderEvent.Type mapType(int typeCode) {
        // 1=Add (LIMIT), 3=Cancel, 4/5=Execute (MARKET), others ignored
        switch (typeCode) {
            case 1: return OrderEvent.Type.LIMIT;
            case 3: return OrderEvent.Type.CANCEL;
            case 4: case 5: return OrderEvent.Type.MARKET;
            default: return null; // Ignore other types
        }
    }

    public void replay() throws Exception {
        try (CSVReader reader = new CSVReader(new FileReader(csvFile))) {
            String[] line;
            long lastTimestamp = 0;
            int count = 0;
            while ((line = reader.readNext()) != null) {
                // [time, type, orderId, size, price, direction]
                long timestamp = (long)(Double.parseDouble(line[0]) * 1_000_000); // microseconds
                int typeCode = Integer.parseInt(line[1]);
                OrderEvent.Type type = mapType(typeCode);
                if (type == null) continue; // skip unsupported types
                long orderId = Long.parseLong(line[2]);
                int size = Integer.parseInt(line[3]);
                double price = Double.parseDouble(line[4]) / 10000.0; // LOBSTER price is in 1/10000 dollars
                int direction = Integer.parseInt(line[5]);
                boolean isBuy = direction == 1;
                
                // Precise 10μs replay timing
                if (lastTimestamp != 0) {
                    long currentTime = System.nanoTime();
                    long targetInterval = 10_000; // 10 microseconds in nanoseconds
                    long elapsed = currentTime - lastTimestamp;
                    long waitTime = targetInterval - elapsed;
                    
                    if (waitTime > 0) {
                        long waitStart = System.nanoTime();
                        // Busy wait for sub-millisecond precision
                        while (System.nanoTime() - waitStart < waitTime) {
                            Thread.onSpinWait(); // JVM hint for spin loops
                        }
                    }
                }
                lastTimestamp = System.nanoTime();
                long seq = ringBuffer.next();
                try {
                    OrderEvent event = ringBuffer.get(seq);
                    event.type = type;
                    event.orderId = orderId;
                    event.isBuy = isBuy;
                    event.price = price;
                    event.quantity = size;
                    event.timestamp = timestamp;
                } finally {
                    ringBuffer.publish(seq);
                }
                // if (++count > 9999) break;
                count++;
            }
            System.out.println("Processed " + count + " events");
        }
    }
} 