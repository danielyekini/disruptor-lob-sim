package com.yourorg.orderbook;

import com.yourorg.orderbook.engine.OrderBook;
import com.yourorg.orderbook.disruptor.DisruptorSetup;
import com.yourorg.orderbook.lobster.LobsterReplay;
import com.yourorg.orderbook.disruptor.OrderEvent;

public class App {
    public static void main(String[] args) throws Exception {
        String csvFile = args.length > 0 ? args[0] : "lobster-data/sample.csv";
        OrderBook orderBook = new OrderBook();
        var disruptorComponents = DisruptorSetup.startDisruptor(orderBook);
        LobsterReplay replay = new LobsterReplay(disruptorComponents.ringBuffer, csvFile);
        System.out.println("Starting LOBSTER data replay from: " + csvFile);
        replay.replay();
        disruptorComponents.disruptor.shutdown();
        System.out.println("Replay complete. Disruptor shut down. Exiting.");
    }
} 