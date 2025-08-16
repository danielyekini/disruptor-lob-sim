package com.yourorg.orderbook.adapters;

import com.yourorg.orderbook.engine.OrderBook;
import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * CSV output adapter for exporting trade and order data.
 * High-performance writer with asynchronous I/O to prevent blocking the trading engine.
 * 
 * Output formats:
 * - Trade data: timestamp,buy_order_id,sell_order_id,quantity,price,trade_id
 * - Order data: timestamp,order_id,type,side,price,quantity,status
 */
public class CsvOutputAdapter extends OrderBook {
    private final BufferedWriter tradeWriter;
    private final BufferedWriter orderWriter;
    private final BlockingQueue<String> tradeQueue;
    private final BlockingQueue<String> orderQueue;
    private final AtomicBoolean running;
    private final Thread writerThread;
    
    private static final DateTimeFormatter TIMESTAMP_FORMAT = 
        DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS");
    
    public CsvOutputAdapter(String tradeFile, String orderFile) throws IOException {
        super();
        this.tradeWriter = new BufferedWriter(new FileWriter(tradeFile));
        this.orderWriter = new BufferedWriter(new FileWriter(orderFile));
        this.tradeQueue = new LinkedBlockingQueue<>();
        this.orderQueue = new LinkedBlockingQueue<>();
        this.running = new AtomicBoolean(true);
        
        // Write CSV headers
        writeTradeHeader();
        writeOrderHeader();
        
        // Start background writer thread
        this.writerThread = new Thread(this::writerLoop, "CSV-Writer");
        this.writerThread.setDaemon(true);
        this.writerThread.start();
    }
    
    private void writeTradeHeader() throws IOException {
        tradeWriter.write("timestamp,buy_order_id,sell_order_id,quantity,price,trade_id");
        tradeWriter.newLine();
        tradeWriter.flush();
    }
    
    private void writeOrderHeader() throws IOException {
        orderWriter.write("timestamp,order_id,type,side,price,quantity,status");
        orderWriter.newLine();
        orderWriter.flush();
    }
    
    @Override
    public void addOrder(Order order) {
        super.addOrder(order);
        
        // Log order addition
        String orderLine = String.format("%s,%d,%s,%s,%.4f,%d,ADDED",
            getCurrentTimestamp(),
            order.orderId,
            "LIMIT", // Assuming limit orders for simplicity
            order.isBuy ? "BUY" : "SELL",
            order.price,
            order.quantity);
        
        orderQueue.offer(orderLine);
    }
    
    @Override
    public void cancelOrder(long orderId, boolean isBuy, double price) {
        super.cancelOrder(orderId, isBuy, price);
        
        // Log order cancellation
        String orderLine = String.format("%s,%d,%s,%s,%.4f,%d,CANCELLED",
            getCurrentTimestamp(),
            orderId,
            "CANCEL",
            isBuy ? "BUY" : "SELL",
            price,
            0);
        
        orderQueue.offer(orderLine);
    }
    
    @Override
    protected void onTrade(long buyOrderId, long sellOrderId, int quantity, double price) {
        super.onTrade(buyOrderId, sellOrderId, quantity, price);
        
        // Generate unique trade ID based on timestamp and order IDs
        long tradeId = System.nanoTime() ^ (buyOrderId + sellOrderId);
        
        // Log trade execution
        String tradeLine = String.format("%s,%d,%d,%d,%.4f,%d",
            getCurrentTimestamp(),
            buyOrderId,
            sellOrderId,
            quantity,
            price,
            tradeId);
        
        tradeQueue.offer(tradeLine);
        
        // Log order fills
        String buyFillLine = String.format("%s,%d,%s,%s,%.4f,%d,FILLED",
            getCurrentTimestamp(),
            buyOrderId,
            "MARKET",
            "BUY",
            price,
            quantity);
        
        String sellFillLine = String.format("%s,%d,%s,%s,%.4f,%d,FILLED",
            getCurrentTimestamp(),
            sellOrderId,
            "MARKET",
            "SELL",
            price,
            quantity);
        
        orderQueue.offer(buyFillLine);
        orderQueue.offer(sellFillLine);
    }
    
    private String getCurrentTimestamp() {
        return LocalDateTime.now().format(TIMESTAMP_FORMAT);
    }
    
    /**
     * Background writer loop to prevent I/O blocking
     */
    private void writerLoop() {
        while (running.get() || !tradeQueue.isEmpty() || !orderQueue.isEmpty()) {
            try {
                // Write trade data
                String tradeLine = tradeQueue.poll();
                if (tradeLine != null) {
                    tradeWriter.write(tradeLine);
                    tradeWriter.newLine();
                }
                
                // Write order data
                String orderLine = orderQueue.poll();
                if (orderLine != null) {
                    orderWriter.write(orderLine);
                    orderWriter.newLine();
                }
                
                // Flush periodically for real-time monitoring
                if (tradeQueue.isEmpty() && orderQueue.isEmpty()) {
                    tradeWriter.flush();
                    orderWriter.flush();
                    Thread.sleep(10); // Brief pause when no data
                }
                
            } catch (IOException e) {
                System.err.println("Error writing CSV data: " + e.getMessage());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }
    
    /**
     * Gracefully shutdown the CSV writer
     */
    public void shutdown() throws IOException, InterruptedException {
        running.set(false);
        writerThread.join(5000); // Wait up to 5 seconds
        
        // Flush remaining data
        while (!tradeQueue.isEmpty()) {
            String line = tradeQueue.poll();
            if (line != null) {
                tradeWriter.write(line);
                tradeWriter.newLine();
            }
        }
        
        while (!orderQueue.isEmpty()) {
            String line = orderQueue.poll();
            if (line != null) {
                orderWriter.write(line);
                orderWriter.newLine();
            }
        }
        
        tradeWriter.flush();
        orderWriter.flush();
        tradeWriter.close();
        orderWriter.close();
    }
    
    /**
     * Get current queue sizes for monitoring
     */
    public int getTradeQueueSize() {
        return tradeQueue.size();
    }
    
    public int getOrderQueueSize() {
        return orderQueue.size();
    }
}
