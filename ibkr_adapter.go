package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/scmhub/ibapi"
)

var _ Broker = (*IBKRBroker)(nil)

type IBKRBroker struct {
	Host              string
	Port              int
	ClientID          int64
	PrimaryExchanges  map[string]string
	client            *ibapi.EClient
	wrapper           *ibkrWrapper
	nextOrderID       atomic.Int64
	reqToSymbol       map[int64]string
	reqToLastSize     map[int64]int
	orderIDToReq      map[int64]OrderRequest
	clientIDToOrderID map[string]int64
	terminalOrders    map[int64]bool
	posMap            map[string]PositionInfo
	posDone           chan struct{}
	mu                sync.RWMutex
}

type ibkrWrapper struct {
	ibapi.Wrapper
	broker     *IBKRBroker
	tradeChan  chan<- TradeEvent
	updateChan chan<- OrderUpdate
}

func (w *ibkrWrapper) NextValidID(orderID int64) {
	w.broker.nextOrderID.Store(orderID)
	log.Printf("[IBKR] Connected. Next valid OrderID: %d\n", orderID)
}

func (w *ibkrWrapper) ConnectionClosed() {
	log.Println("[IBKR] TWS closed the socket connection.")
}

func (w *ibkrWrapper) Position(account string, contract *ibapi.Contract, position ibapi.Decimal, avgCost float64) {
	if contract.SecType != "STK" {
		return
	}
	qty := int(position.Float())
	w.broker.mu.Lock()
	w.broker.posMap[contract.Symbol] = PositionInfo{
		Qty:     qty,
		AvgCost: avgCost,
	}
	w.broker.mu.Unlock()
}

func (w *ibkrWrapper) PositionEnd() {
	select {
	case w.broker.posDone <- struct{}{}:
	default:
	}
}

func (w *ibkrWrapper) TickSize(reqID int64, tickType ibapi.TickType, size ibapi.Decimal) {
	// TickType 5 = Live Last Size; TickType 71 = Delayed Last Size
	if tickType != 5 && tickType != 71 {
		return
	}
	sz := int(size.Float())
	if sz > 0 {
		w.broker.mu.Lock()
		w.broker.reqToLastSize[reqID] = sz
		w.broker.mu.Unlock()
	}
}

func (w *ibkrWrapper) TickPrice(reqID int64, tickType ibapi.TickType, price float64, attrib ibapi.TickAttrib) {
	// TickType 4 = Live Last Price; TickType 68 = Delayed Last Price
	if (tickType != 4 && tickType != 68) || price <= 0 {
		return
	}

	w.broker.mu.RLock()
	symbol, ok := w.broker.reqToSymbol[reqID]
	lastSize := w.broker.reqToLastSize[reqID]
	w.broker.mu.RUnlock()
	if !ok || w.tradeChan == nil {
		return
	}
	if lastSize <= 0 {
		lastSize = 1 // Fallback if price arrives before first size tick
	}

	ev := TradeEvent{
		Type:      "t",
		Symbol:    symbol,
		Price:     price,
		Size:      lastSize,
		Timestamp: time.Now().UTC(),
	}

	select {
	case w.tradeChan <- ev:
	default:
		log.Println("[IBKR] WARNING: tradeChan full, dropping stale tick")
	}
}

func (w *ibkrWrapper) emitTerminalUpdate(orderID int64, status string, filled float64, avgPrice float64, reason string) {
	w.broker.mu.Lock()
	if w.broker.terminalOrders[orderID] {
		w.broker.mu.Unlock()
		return
	}
	req, exists := w.broker.orderIDToReq[orderID]
	if !exists {
		w.broker.mu.Unlock()
		return
	}
	w.broker.terminalOrders[orderID] = true
	w.broker.mu.Unlock()

	if w.updateChan == nil {
		return
	}

	upd := OrderUpdate{
		ClientOrderID: req.ClientOrderID,
		Symbol:        req.Symbol,
		Side:          req.Side,
		Status:        status,
		FilledQty:     filled,
		AvgFillPrice:  avgPrice,
		Reason:        reason,
	}

	select {
	case w.updateChan <- upd:
	default:
		log.Printf("[IBKR] WARNING: updateChan full, dropped %s for Order #%d\n", status, orderID)
	}
}

func (w *ibkrWrapper) OrderStatus(orderID int64, status string, filled ibapi.Decimal, remaining ibapi.Decimal, avgFillPrice float64, permID int64, parentID int64, lastFillPrice float64, clientID int64, whyHeld string, mktCapPrice float64) {
	filledFloat := filled.Float()
	log.Printf("[IBKR] Order #%d | Status: %s | Filled: %.0f | AvgPrice: $%.2f\n",
		orderID, status, filledFloat, avgFillPrice)

	switch status {
	case "Filled":
		w.emitTerminalUpdate(orderID, "Filled", filledFloat, avgFillPrice, "")
	case "Cancelled", "ApiCancelled", "Inactive":
		w.emitTerminalUpdate(orderID, "Cancelled", filledFloat, avgFillPrice, whyHeld)
	}
}

func (w *ibkrWrapper) Error(reqID int64, errorTime int64, errorCode int64, errorString string, advancedOrderRejectJson string) {
	if errorCode == 2104 || errorCode == 2106 || errorCode == 2158 {
		log.Printf("[IBKR Info] %s\n", errorString)
		return
	}
	log.Printf("[IBKR Error] ReqID: %d | Code: %d | Msg: %s\n", reqID, errorCode, errorString)

	if reqID > 0 {
		w.emitTerminalUpdate(reqID, "Rejected", 0, 0, fmt.Sprintf("Code %d: %s", errorCode, errorString))
	}
}

func NewIBKRBroker(host string, port int, clientID int64, marketDataType int) (*IBKRBroker, error) {
	b := &IBKRBroker{
		Host:              host,
		Port:              port,
		ClientID:          clientID,
		PrimaryExchanges:  make(map[string]string),
		reqToSymbol:       make(map[int64]string),
		reqToLastSize:     make(map[int64]int),
		orderIDToReq:      make(map[int64]OrderRequest),
		clientIDToOrderID: make(map[string]int64),
		terminalOrders:    make(map[int64]bool),
		posMap:            make(map[string]PositionInfo),
		posDone:           make(chan struct{}, 1),
	}

	w := &ibkrWrapper{broker: b}
	b.wrapper = w
	b.client = ibapi.NewEClient(w)

	if err := b.client.Connect(host, port, clientID); err != nil {
		return nil, fmt.Errorf("TWS connect failed (%s:%d): %w", host, port, err)
	}

	time.Sleep(1 * time.Second)
	b.client.ReqMarketDataType(int64(marketDataType))
	log.Printf("[IBKR] MarketDataType set to %d\n", marketDataType)

	return b, nil
}

func (b *IBKRBroker) StreamUpdates(ctx context.Context, updateChan chan<- OrderUpdate) {
	b.wrapper.updateChan = updateChan
	<-ctx.Done()
}

func (b *IBKRBroker) StreamTicks(ctx context.Context, symbols []string, tradeChan chan<- TradeEvent) {
	b.wrapper.tradeChan = tradeChan

	for i, sym := range symbols {
		reqID := int64(1000 + i)
		b.mu.Lock()
		b.reqToSymbol[reqID] = sym
		b.mu.Unlock()

		primExch := b.PrimaryExchanges[sym]
		if primExch == "" {
			primExch = "NASDAQ"
		}

		contract := &ibapi.Contract{
			Symbol:          sym,
			SecType:         "STK",
			Exchange:        "SMART",
			PrimaryExchange: primExch,
			Currency:        "USD",
		}
		b.client.ReqMktData(reqID, contract, "", false, false, nil)
		log.Printf("[IBKR] Subscribed to %s (Primary: %s, ReqID: %d)\n", sym, primExch, reqID)
	}

	<-ctx.Done()
	log.Println("[IBKR] Disconnecting from TWS...")
	if err := b.client.Disconnect(); err != nil {
		log.Printf("[IBKR] Disconnect error: %v\n", err)
	}
}

func (b *IBKRBroker) PlaceOrder(ctx context.Context, order OrderRequest) error {
	if order.LimitPrice <= 0 {
		return fmt.Errorf("rejected %s: LMT order requires LimitPrice > 0", order.Symbol)
	}

	orderID := b.nextOrderID.Add(1) - 1
	if orderID <= 0 {
		return fmt.Errorf("TWS NextValidID not initialized yet")
	}

	b.mu.Lock()
	b.orderIDToReq[orderID] = order
	b.clientIDToOrderID[order.ClientOrderID] = orderID
	b.mu.Unlock()

	contract := &ibapi.Contract{
		Symbol:   order.Symbol,
		SecType:  "STK",
		Exchange: "SMART",
		Currency: "USD",
	}

	action := strings.ToUpper(order.Side)
	qty := ibapi.StringToDecimal(fmt.Sprintf("%d", order.Qty))

	ibOrder := ibapi.LimitOrder(action, qty, order.LimitPrice)
	ibOrder.TIF = "DAY"
	ibOrder.OutsideRTH = false

	b.client.PlaceOrder(orderID, contract, ibOrder)
	log.Printf("[IBKR] Submitted LMT Order #%d: %s %d %s @ $%.2f\n",
		orderID, action, order.Qty, order.Symbol, order.LimitPrice)

	return nil
}

func (b *IBKRBroker) CancelOrder(ctx context.Context, clientOrderID string) error {
	b.mu.RLock()
	orderID, ok := b.clientIDToOrderID[clientOrderID]
	alreadyDone := b.terminalOrders[orderID]
	b.mu.RUnlock()

	if !ok || alreadyDone {
		return nil
	}

	b.client.CancelOrder(orderID, ibapi.NewOrderCancel())
	log.Printf("[IBKR] Sent CancelOrder for #%d (%s) due to fill timeout\n", orderID, clientOrderID)
	return nil
}

func (b *IBKRBroker) SyncPositions(ctx context.Context) (map[string]PositionInfo, error) {
	b.mu.Lock()
	b.posMap = make(map[string]PositionInfo)
	b.mu.Unlock()

	b.client.ReqPositions()

	select {
	case <-b.posDone:
		b.mu.RLock()
		snapshot := make(map[string]PositionInfo, len(b.posMap))
		for k, v := range b.posMap {
			snapshot[k] = v
		}
		b.mu.RUnlock()
		log.Printf("[IBKR] Synced %d open stock positions from TWS\n", len(snapshot))
		return snapshot, nil
	case <-time.After(5 * time.Second):
		return nil, fmt.Errorf("timed out waiting for TWS PositionEnd")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
