package com.yourorg.orderbook.adapters;

import com.lmax.disruptor.RingBuffer;
import com.yourorg.orderbook.disruptor.OrderEvent;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * ITCH protocol adapter for receiving market data and order events.
 * Supports NASDAQ ITCH 5.0 message format for high-frequency market data.
 * 
 * Supported message types:
 * - Add Order (A)
 * - Add Order with MPID (F)
 * - Order Executed (E)
 * - Order Cancel (X)
 * - Order Delete (D)
 * 
 * High-performance binary protocol processing with zero-copy parsing.
 */
public class ItchAdapter {
    private final RingBuffer<OrderEvent> ringBuffer;
    private final ServerSocket serverSocket;
    private final ExecutorService executorService;
    private volatile boolean running = false;
    
    // ITCH message type constants
    private static final byte MSG_ADD_ORDER = 'A';
    private static final byte MSG_ADD_ORDER_MPID = 'F';
    private static final byte MSG_ORDER_EXECUTED = 'E';
    private static final byte MSG_ORDER_CANCEL = 'X';
    private static final byte MSG_ORDER_DELETE = 'D';
    
    public ItchAdapter(RingBuffer<OrderEvent> ringBuffer, int port) throws IOException {
        this.ringBuffer = ringBuffer;
        this.serverSocket = new ServerSocket(port);
        this.executorService = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "ITCH-Handler");
            t.setDaemon(true);
            return t;
        });
    }
    
    public void start() {
        running = true;
        executorService.submit(this::acceptConnections);
        System.out.println("ITCH Adapter started on port " + serverSocket.getLocalPort());
    }
    
    public void stop() throws IOException {
        running = false;
        serverSocket.close();
        executorService.shutdown();
    }
    
    private void acceptConnections() {
        while (running) {
            try {
                Socket clientSocket = serverSocket.accept();
                executorService.submit(() -> handleClient(clientSocket));
            } catch (IOException e) {
                if (running) {
                    System.err.println("Error accepting ITCH connection: " + e.getMessage());
                }
            }
        }
    }
    
    private void handleClient(Socket socket) {
        try (DataInputStream inputStream = new DataInputStream(socket.getInputStream())) {
            byte[] buffer = new byte[1024]; // Max ITCH message size
            
            while (running) {
                // Read message length (2 bytes big-endian)
                int messageLength = inputStream.readUnsignedShort();
                if (messageLength > buffer.length) {
                    System.err.println("ITCH message too large: " + messageLength);
                    continue;
                }
                
                // Read the message
                inputStream.readFully(buffer, 0, messageLength);
                processItchMessage(buffer, messageLength);
            }
        } catch (IOException e) {
            if (running) {
                System.err.println("Error handling ITCH client: " + e.getMessage());
            }
        } finally {
            try {
                socket.close();
            } catch (IOException e) {
                // Ignore close errors
            }
        }
    }
    
    /**
     * Process binary ITCH message with zero-copy parsing for optimal performance
     */
    private void processItchMessage(byte[] buffer, int length) {
        if (length < 1) return;
        
        ByteBuffer bb = ByteBuffer.wrap(buffer, 0, length);
        bb.order(ByteOrder.BIG_ENDIAN);
        
        byte messageType = bb.get(0);
        
        try {
            switch (messageType) {
                case MSG_ADD_ORDER:
                    handleAddOrder(bb);
                    break;
                case MSG_ADD_ORDER_MPID:
                    handleAddOrderMpid(bb);
                    break;
                case MSG_ORDER_EXECUTED:
                    handleOrderExecuted(bb);
                    break;
                case MSG_ORDER_CANCEL:
                    handleOrderCancel(bb);
                    break;
                case MSG_ORDER_DELETE:
                    handleOrderDelete(bb);
                    break;
                default:
                    // Ignore unknown message types
                    break;
            }
        } catch (Exception e) {
            System.err.println("Error processing ITCH message type " + (char)messageType + ": " + e.getMessage());
        }
    }
    
    /**
     * Add Order Message (Type A):
     * Stock Locate(2) + Tracking Number(2) + Timestamp(6) + Order Reference Number(8) + 
     * Buy/Sell Indicator(1) + Shares(4) + Stock(8) + Price(4)
     */
    private void handleAddOrder(ByteBuffer bb) {
        if (bb.remaining() < 36) return; // Minimum message size
        
        bb.get(); // Skip message type
        short stockLocate = bb.getShort();
        short trackingNumber = bb.getShort();
        long timestamp = readTimestamp(bb);
        long orderRefNumber = bb.getLong();
        byte buySellIndicator = bb.get();
        int shares = bb.getInt();
        byte[] stockBytes = new byte[8];
        bb.get(stockBytes);
        int priceInt = bb.getInt();
        
        boolean isBuy = buySellIndicator == 'B';
        double price = priceInt / 10000.0; // ITCH prices in 1/10000 dollars
        
        publishOrderEvent(OrderEvent.Type.LIMIT, orderRefNumber, isBuy, price, shares, timestamp);
    }
    
    /**
     * Add Order MPID Message (Type F): Similar to Add Order but with MPID
     */
    private void handleAddOrderMpid(ByteBuffer bb) {
        if (bb.remaining() < 40) return; // Minimum message size with MPID
        
        bb.get(); // Skip message type
        short stockLocate = bb.getShort();
        short trackingNumber = bb.getShort();
        long timestamp = readTimestamp(bb);
        long orderRefNumber = bb.getLong();
        byte buySellIndicator = bb.get();
        int shares = bb.getInt();
        byte[] stockBytes = new byte[8];
        bb.get(stockBytes);
        int priceInt = bb.getInt();
        byte[] mpidBytes = new byte[4];
        bb.get(mpidBytes);
        
        boolean isBuy = buySellIndicator == 'B';
        double price = priceInt / 10000.0;
        
        publishOrderEvent(OrderEvent.Type.LIMIT, orderRefNumber, isBuy, price, shares, timestamp);
    }
    
    /**
     * Order Executed Message (Type E): Treat as market order
     */
    private void handleOrderExecuted(ByteBuffer bb) {
        if (bb.remaining() < 31) return;
        
        bb.get(); // Skip message type
        short stockLocate = bb.getShort();
        short trackingNumber = bb.getShort();
        long timestamp = readTimestamp(bb);
        long orderRefNumber = bb.getLong();
        int executedShares = bb.getInt();
        long matchNumber = bb.getLong();
        
        // Treat execution as market order fulfillment
        publishOrderEvent(OrderEvent.Type.MARKET, orderRefNumber, true, 0.0, executedShares, timestamp);
    }
    
    /**
     * Order Cancel Message (Type X)
     */
    private void handleOrderCancel(ByteBuffer bb) {
        if (bb.remaining() < 23) return;
        
        bb.get(); // Skip message type
        short stockLocate = bb.getShort();
        short trackingNumber = bb.getShort();
        long timestamp = readTimestamp(bb);
        long orderRefNumber = bb.getLong();
        int cancelledShares = bb.getInt();
        
        publishOrderEvent(OrderEvent.Type.CANCEL, orderRefNumber, false, 0.0, 0, timestamp);
    }
    
    /**
     * Order Delete Message (Type D)
     */
    private void handleOrderDelete(ByteBuffer bb) {
        if (bb.remaining() < 19) return;
        
        bb.get(); // Skip message type
        short stockLocate = bb.getShort();
        short trackingNumber = bb.getShort();
        long timestamp = readTimestamp(bb);
        long orderRefNumber = bb.getLong();
        
        publishOrderEvent(OrderEvent.Type.CANCEL, orderRefNumber, false, 0.0, 0, timestamp);
    }
    
    /**
     * Read 6-byte timestamp from ITCH message
     */
    private long readTimestamp(ByteBuffer bb) {
        long timestamp = 0;
        for (int i = 0; i < 6; i++) {
            timestamp = (timestamp << 8) | (bb.get() & 0xFF);
        }
        return timestamp;
    }
    
    /**
     * Publish event to disruptor ring buffer
     */
    private void publishOrderEvent(OrderEvent.Type type, long orderId, boolean isBuy, 
                                 double price, int quantity, long timestamp) {
        long seq = ringBuffer.next();
        try {
            OrderEvent event = ringBuffer.get(seq);
            event.clear();
            event.type = type;
            event.orderId = orderId;
            event.isBuy = isBuy;
            event.price = price;
            event.quantity = quantity;
            event.timestamp = timestamp;
        } finally {
            ringBuffer.publish(seq);
        }
    }
}
