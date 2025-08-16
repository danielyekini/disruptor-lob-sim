package com.yourorg.orderbook.disruptor;

import com.lmax.disruptor.EventHandler;
import com.yourorg.orderbook.engine.OrderBook;
import com.yourorg.orderbook.engine.RiskManager;

public class OrderEventHandler implements EventHandler<OrderEvent> {
    private final OrderBook orderBook;
    private final RiskManager riskManager;
    
    public OrderEventHandler(OrderBook orderBook) {
        this.orderBook = orderBook;
        // Initialize risk manager with reasonable defaults for high-frequency trading
        this.riskManager = new RiskManager(
            1000,      // 1000 orders per second per client
            100000,    // 100k shares max position per symbol
            1000000.0, // $1M max notional exposure per client  
            0.05       // 5% max price deviation
        );
    }
    
    public OrderEventHandler(OrderBook orderBook, RiskManager riskManager) {
        this.orderBook = orderBook;
        this.riskManager = riskManager;
    }
    
    @Override
    public void onEvent(OrderEvent event, long sequence, boolean endOfBatch) {
        // Extract client ID from order ID (simple mapping for demo)
        String clientId = "CLIENT_" + (event.orderId % 100); // Distribute across 100 clients
        String symbol = "DEFAULT_SYMBOL"; // In real system, this would come from the event
        
        switch (event.type) {
            case LIMIT:
                handleLimitOrder(event, clientId, symbol);
                break;
            case MARKET:
                handleMarketOrder(event, clientId, symbol);
                break;
            case CANCEL:
                handleCancelOrder(event, clientId, symbol);
                break;
        }
    }
    
    private void handleLimitOrder(OrderEvent event, String clientId, String symbol) {
        // Risk check first
        RiskManager.RiskViolation violation = riskManager.checkOrder(
            clientId, symbol, event.price, event.quantity, event.isBuy, event.timestamp);
        
        if (violation != null) {
            // Order rejected due to risk violation
            System.err.printf("Order rejected: %s (Client: %s, Order: %d)\n", 
                violation.getMessage(), clientId, event.orderId);
            return;
        }
        
        // Risk check passed, add order to book
        OrderBook.Order order = new OrderBook.Order(
            event.orderId, event.isBuy, event.price, event.quantity, event.timestamp);
        orderBook.addOrder(order);
        orderBook.match();
    }
    
    private void handleMarketOrder(OrderEvent event, String clientId, String symbol) {
        // For market orders, use aggressive pricing
        double aggressivePrice = event.isBuy ? Double.MAX_VALUE : 0.0;
        
        // Risk check with aggressive price
        RiskManager.RiskViolation violation = riskManager.checkOrder(
            clientId, symbol, aggressivePrice, event.quantity, event.isBuy, event.timestamp);
        
        if (violation != null) {
            System.err.printf("Market order rejected: %s (Client: %s, Order: %d)\n", 
                violation.getMessage(), clientId, event.orderId);
            return;
        }
        
        // Add market order with aggressive pricing
        OrderBook.Order order = new OrderBook.Order(
            event.orderId, event.isBuy, aggressivePrice, event.quantity, event.timestamp);
        orderBook.addOrder(order);
        orderBook.match();
    }
    
    private void handleCancelOrder(OrderEvent event, String clientId, String symbol) {
        // Cancel order and update risk state
        orderBook.cancelOrder(event.orderId, event.isBuy, event.price);
        riskManager.onOrderCancelled(clientId, symbol, event.quantity, event.isBuy, event.price);
    }
    
    public RiskManager getRiskManager() {
        return riskManager;
    }
} 