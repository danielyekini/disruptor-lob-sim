package com.yourorg.orderbook.disruptor;

public class OrderEvent {
    public enum Type { LIMIT, MARKET, CANCEL }
    public Type type;
    public long orderId;
    public boolean isBuy;
    public double price;
    public int quantity;
    public long timestamp;
    // TODO: Add order ID and other relevant fields

    public void clear() {
        type = null;
        orderId = 0;
        isBuy = false;
        price = 0;
        quantity = 0;
        timestamp = 0;
    }
} 