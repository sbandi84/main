package main

import (
	"context"
	"log"
	"time"
)

func runExecutionWorker(ctx context.Context, broker Broker, orderChan <-chan OrderRequest) {
	const orderTimeout = 15 * time.Second

	for {
		select {
		case <-ctx.Done():
			log.Println("[Execution] Shutting down...")
			return
		case order := <-orderChan:
			if err := broker.PlaceOrder(ctx, order); err != nil {
				log.Printf("[Execution] Failed (%s): %v\n", order.ClientOrderID, err)
				continue
			}

			// Spawn a lightweight timeout watcher to cancel unfilled resting LMT orders
			go func(ord OrderRequest) {
				select {
				case <-ctx.Done():
					return
				case <-time.After(orderTimeout):
					if err := broker.CancelOrder(ctx, ord.ClientOrderID); err != nil {
						log.Printf("[Execution] Timeout cancel error (%s): %v\n", ord.ClientOrderID, err)
					}
				}
			}(order)
		}
	}
}
