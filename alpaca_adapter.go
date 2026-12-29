package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// Compile-time check ensuring AlpacaBroker implements the Broker interface
var _ Broker = (*AlpacaBroker)(nil)

type AlpacaBroker struct {
	APIKey     string
	APISecret  string
	WSURL      string
	BaseURL    string
	HTTPClient *http.Client
}

func NewAlpacaBroker(apiKey, apiSecret, wsURL, baseURL string) *AlpacaBroker {
	return &AlpacaBroker{
		APIKey:    apiKey,
		APISecret: apiSecret,
		WSURL:     wsURL,
		BaseURL:   baseURL,
		HTTPClient: &http.Client{
			Timeout: 5 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        50,
				MaxIdleConnsPerHost: 10,
				IdleConnTimeout:     90 * time.Second,
			},
		},
	}
}

func (a *AlpacaBroker) StreamTicks(ctx context.Context, symbols []string, tradeChan chan<- TradeEvent) {
	backoff := time.Second

	for {
		if ctx.Err() != nil {
			return
		}

		log.Printf("[Alpaca] Connecting to %s...\n", a.WSURL)
		conn, _, err := websocket.Dial(ctx, a.WSURL, nil)
		if err != nil {
			log.Printf("[Alpaca] Dial failed: %v | Retrying in %s...\n", err, backoff)
			select {
			case <-time.After(backoff):
				if backoff < 30*time.Second {
					backoff *= 2
				}
				continue
			case <-ctx.Done():
				return
			}
		}

		backoff = time.Second

		authMsg := map[string]string{
			"action": "auth",
			"key":    a.APIKey,
			"secret": a.APISecret,
		}
		if err := wsjson.Write(ctx, conn, authMsg); err != nil {
			log.Printf("[Alpaca] Auth write error: %v\n", err)
			conn.CloseNow()
			continue
		}

		subMsg := map[string]any{
			"action": "subscribe",
			"trades": symbols,
		}
		if err := wsjson.Write(ctx, conn, subMsg); err != nil {
			log.Printf("[Alpaca] Subscribe write error: %v\n", err)
			conn.CloseNow()
			continue
		}

		log.Printf("[Alpaca] Subscribed to live trades: %v\n", symbols)

		for {
			_, rawMsg, err := conn.Read(ctx)
			if err != nil {
				if ctx.Err() == nil {
					log.Printf("[Alpaca] Connection dropped: %v | Reconnecting...\n", err)
				}
				conn.CloseNow()
				break
			}

			var events []TradeEvent
			if err := json.Unmarshal(rawMsg, &events); err != nil {
				continue
			}

			for _, ev := range events {
				if ev.Type == "t" {
					select {
					case tradeChan <- ev:
					default:
						log.Println("[Alpaca] WARNING: tradeChan full, dropping stale tick")
					}
				}
			}
		}
	}
}

func (a *AlpacaBroker) PlaceOrder(ctx context.Context, order OrderRequest) error {
	payload, err := json.Marshal(order)
	if err != nil {
		return fmt.Errorf("json marshal error: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.BaseURL+"/v2/orders", bytes.NewBuffer(payload))
	if err != nil {
		return fmt.Errorf("request build error: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("APCA-API-KEY-ID", a.APIKey)
	req.Header.Set("APCA-API-SECRET-KEY", a.APISecret)

	resp, err := a.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("http error: %w", err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		log.Printf("[Alpaca] ORDER ACCEPTED (%s): %s %d %s\n", resp.Status, order.Side, order.Qty, order.Symbol)
		return nil
	}

	return fmt.Errorf("order rejected (%s): %s", resp.Status, string(body))
}

func (a *AlpacaBroker) StreamUpdates(ctx context.Context, updateChan chan<- OrderUpdate) {
	<-ctx.Done()
}

func (a *AlpacaBroker) CancelOrder(ctx context.Context, clientOrderID string) error { return nil }
func (a *AlpacaBroker) SyncPositions(ctx context.Context) (map[string]PositionInfo, error) {
	return make(map[string]PositionInfo), nil
}
