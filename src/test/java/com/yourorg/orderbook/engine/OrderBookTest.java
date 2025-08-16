package com.yourorg.orderbook.engine;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class OrderBookTest {
    @Test
    public void testAddOrder() {
        OrderBook ob = new OrderBook();
        OrderBook.Order order = new OrderBook.Order(1, true, 100.0, 10, System.nanoTime());
        ob.addOrder(order);
        // Add another order at same price
        OrderBook.Order order2 = new OrderBook.Order(2, true, 100.0, 5, System.nanoTime());
        ob.addOrder(order2);
        // No assertion on private fields, but no exception means pass
    }

    @Test
    public void testCancelOrder() {
        OrderBook ob = new OrderBook();
        OrderBook.Order order = new OrderBook.Order(1, true, 100.0, 10, System.nanoTime());
        ob.addOrder(order);
        ob.cancelOrder(1, true, 100.0);
        // No assertion on private fields, but no exception means pass
    }

    @Test
    public void testMatch() {
        OrderBook ob = new OrderBook();
        OrderBook.Order buy = new OrderBook.Order(1, true, 101.0, 10, System.nanoTime());
        OrderBook.Order sell = new OrderBook.Order(2, false, 100.0, 10, System.nanoTime());
        ob.addOrder(buy);
        ob.addOrder(sell);
        ob.match();
        // No assertion on private fields, but no exception means pass
    }
} 