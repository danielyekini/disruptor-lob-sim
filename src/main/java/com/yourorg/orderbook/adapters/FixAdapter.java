package com.yourorg.orderbook.adapters;

import com.lmax.disruptor.RingBuffer;
import com.yourorg.orderbook.disruptor.OrderEvent;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * FIX protocol adapter for receiving orders from external systems.
 * Supports basic FIX 4.2 message format for order entry.
 * 
 * Supported message types:
 * - NewOrderSingle (D)
 * - OrderCancelRequest (F)
 * 
 * Performance optimized for low-latency trading systems.
 */
public class FixAdapter {
    private final RingBuffer<OrderEvent> ringBuffer;
    private final ServerSocket serverSocket;
    private final ExecutorService executorService;
    private volatile boolean running = false;
    
    private static final String SOH = "\001"; // FIX field delimiter
    
    public FixAdapter(RingBuffer<OrderEvent> ringBuffer, int port) throws IOException {
        this.ringBuffer = ringBuffer;
        this.serverSocket = new ServerSocket(port);
        this.executorService = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "FIX-Handler");
            t.setDaemon(true);
            return t;
        });
    }
    
    public void start() {
        running = true;
        executorService.submit(this::acceptConnections);
        System.out.println("FIX Adapter started on port " + serverSocket.getLocalPort());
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
                    System.err.println("Error accepting FIX connection: " + e.getMessage());
                }
            }
        }
    }
    
    private void handleClient(Socket socket) {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(socket.getInputStream()))) {
            String message;
            while ((message = reader.readLine()) != null && running) {
                processFixMessage(message);
            }
        } catch (IOException e) {
            System.err.println("Error handling FIX client: " + e.getMessage());
        } finally {
            try {
                socket.close();
            } catch (IOException e) {
                // Ignore close errors
            }
        }
    }
    
    /**
     * Parse and process FIX message format:
     * Example: 8=FIX.4.2|9=178|35=D|49=SENDER|56=TARGET|34=1|52=20230815-10:30:00|11=ORDER1|21=1|55=MSFT|54=1|38=100|40=2|44=150.50|59=0|10=123|
     */
    private void processFixMessage(String message) {
        try {
            String[] fields = message.split("\\|");
            String msgType = null;
            String clOrderId = null;
            String symbol = null;
            Character side = null;
            Integer quantity = null;
            Character orderType = null;
            Double price = null;
            
            // Parse FIX fields
            for (String field : fields) {
                if (field.contains("=")) {
                    String[] keyValue = field.split("=", 2);
                    String tag = keyValue[0];
                    String value = keyValue.length > 1 ? keyValue[1] : "";
                    
                    switch (tag) {
                        case "35": msgType = value; break;       // MsgType
                        case "11": clOrderId = value; break;     // ClOrdID
                        case "55": symbol = value; break;        // Symbol
                        case "54": side = value.charAt(0); break; // Side (1=Buy, 2=Sell)
                        case "38": quantity = Integer.parseInt(value); break; // OrderQty
                        case "40": orderType = value.charAt(0); break; // OrdType (1=Market, 2=Limit)
                        case "44": price = Double.parseDouble(value); break; // Price
                    }
                }
            }
            
            // Convert to OrderEvent
            if (msgType != null && clOrderId != null) {
                switch (msgType) {
                    case "D": // NewOrderSingle
                        handleNewOrder(clOrderId, side, quantity, orderType, price);
                        break;
                    case "F": // OrderCancelRequest
                        handleCancelOrder(clOrderId, side, price);
                        break;
                }
            }
            
        } catch (Exception e) {
            System.err.println("Error processing FIX message: " + e.getMessage());
        }
    }
    
    private void handleNewOrder(String clOrderId, Character side, Integer quantity, 
                               Character orderType, Double price) {
        if (side == null || quantity == null || orderType == null) {
            return; // Invalid order
        }
        
        boolean isBuy = side == '1';
        OrderEvent.Type type = (orderType == '1') ? OrderEvent.Type.MARKET : OrderEvent.Type.LIMIT;
        
        // Handle market orders with aggressive pricing
        if (type == OrderEvent.Type.MARKET) {
            price = isBuy ? Double.MAX_VALUE : 0.0;
        } else if (price == null) {
            return; // Limit order without price
        }
        
        long orderId = clOrderId.hashCode(); // Simple ID mapping
        
        long seq = ringBuffer.next();
        try {
            OrderEvent event = ringBuffer.get(seq);
            event.clear();
            event.type = type;
            event.orderId = orderId;
            event.isBuy = isBuy;
            event.price = price;
            event.quantity = quantity;
            event.timestamp = System.nanoTime();
        } finally {
            ringBuffer.publish(seq);
        }
    }
    
    private void handleCancelOrder(String clOrderId, Character side, Double price) {
        if (side == null) {
            return; // Invalid cancel
        }
        
        boolean isBuy = side == '1';
        long orderId = clOrderId.hashCode();
        
        long seq = ringBuffer.next();
        try {
            OrderEvent event = ringBuffer.get(seq);
            event.clear();
            event.type = OrderEvent.Type.CANCEL;
            event.orderId = orderId;
            event.isBuy = isBuy;
            event.price = price != null ? price : 0.0;
            event.quantity = 0;
            event.timestamp = System.nanoTime();
        } finally {
            ringBuffer.publish(seq);
        }
    }
}
