package main

import (
	"context"
	"fmt"
	"log"
	"math"
	"time"
)

type Bar5m struct {
	BarStart time.Time
	Open     float64
	High     float64
	Low      float64
	Close    float64
	Volume   int
}

type symbolSessionState struct {
	SessionDate  string
	CumPV        float64 // Cumulative (Price * Volume) for session VWAP
	CumVol       int     // Cumulative Volume for session VWAP
	CurrentBar   *Bar5m
	PrevBarClose float64
	PrevBarVWAP  float64
	LastOrder    time.Time
}

func runStrategy(ctx context.Context, tradeChan <-chan TradeEvent, signalChan chan<- OrderRequest) {
	const (
		barDuration    = 5 * time.Minute
		orderCooldown  = 5 * time.Minute // Max 1 order per 5-minute bar per symbol
		limitBufferPct = 0.0005          // 0.05% slippage buffer for LMT orders
	)

	nyLoc, err := time.LoadLocation("America/New_York")
	if err != nil {
		log.Printf("[Strategy] Warning: could not load America/New_York tz, falling back to Local: %v\n", err)
		nyLoc = time.Local
	}

	states := make(map[string]*symbolSessionState)

	for {
		select {
		case <-ctx.Done():
			log.Println("[Strategy] Shutting down...")
			return

		case trade := <-tradeChan:
			etTime := trade.Timestamp.In(nyLoc)

			// 1. Filter strictly to Regular Trading Hours (9:30 AM - 3:55 PM ET)
			minutesFromMidnight := etTime.Hour()*60 + etTime.Minute()
			const marketOpenMins = 9*60 + 30 // 09:30 ET
			const lastEntryMins = 15*60 + 55 // 15:55 ET (stop new entries 5m before close)

			if minutesFromMidnight < marketOpenMins || minutesFromMidnight >= lastEntryMins {
				continue
			}

			vol := trade.Size
			if vol <= 0 {
				vol = 1
			}

			state, exists := states[trade.Symbol]
			sessionDate := etTime.Format("2006-01-02")

			// 2. Initialize or reset VWAP state at the start of each new trading day
			if !exists || state.SessionDate != sessionDate {
				state = &symbolSessionState{
					SessionDate: sessionDate,
				}
				states[trade.Symbol] = state
			}

			// Update cumulative session VWAP
			state.CumPV += trade.Price * float64(vol)
			state.CumVol += vol
			currentVWAP := state.CumPV / float64(state.CumVol)

			// Align bar start cleanly to 5-minute clock boundaries (09:30, 09:35, 09:40...)
			barBucket := etTime.Truncate(barDuration)

			// 3. First tick of the session for this symbol
			if state.CurrentBar == nil {
				state.CurrentBar = &Bar5m{
					BarStart: barBucket,
					Open:     trade.Price,
					High:     trade.Price,
					Low:      trade.Price,
					Close:    trade.Price,
					Volume:   vol,
				}
				continue
			}

			// 4. Same 5-minute bar: update OHLCV and wait for bar close
			if barBucket.Equal(state.CurrentBar.BarStart) {
				if trade.Price > state.CurrentBar.High {
					state.CurrentBar.High = trade.Price
				}
				if trade.Price < state.CurrentBar.Low {
					state.CurrentBar.Low = trade.Price
				}
				state.CurrentBar.Close = trade.Price
				state.CurrentBar.Volume += vol
				continue
			}

			// 5. A new 5-minute window started -> evaluate the completed 5-minute bar!
			closedBar := state.CurrentBar
			log.Printf("[Bar 5m] %-5s | %s ET | O:$%.2f H:$%.2f L:$%.2f C:$%.2f | Vol:%d | VWAP:$%.2f\n",
				trade.Symbol,
				closedBar.BarStart.Format("15:04"),
				closedBar.Open, closedBar.High, closedBar.Low, closedBar.Close,
				closedBar.Volume,
				currentVWAP,
			)

			// Start the new 5-minute bar with the current tick
			state.CurrentBar = &Bar5m{
				BarStart: barBucket,
				Open:     trade.Price,
				High:     trade.Price,
				Low:      trade.Price,
				Close:    trade.Price,
				Volume:   vol,
			}

			// Need at least 1 prior completed 5-minute bar to detect a VWAP crossover
			if state.PrevBarClose > 0 && time.Since(state.LastOrder) >= orderCooldown {
				var side string
				var rawLimit float64

				// Bullish VWAP Crossover: previous 5m bar closed at/below VWAP, current 5m bar closed above VWAP
				if state.PrevBarClose <= state.PrevBarVWAP && closedBar.Close > currentVWAP {
					side = "buy"
					rawLimit = trade.Price * (1.0 + limitBufferPct)
				} else if state.PrevBarClose >= state.PrevBarVWAP && closedBar.Close < currentVWAP {
					// Bearish VWAP Crossunder: exit position when 5m bar closes below VWAP
					side = "sell"
					rawLimit = trade.Price * (1.0 - limitBufferPct)
				}

				if side != "" {
					limitPrice := math.Round(rawLimit*100) / 100
					order := OrderRequest{
						ClientOrderID: fmt.Sprintf("vwap5m-%s-%d", trade.Symbol, time.Now().UnixNano()),
						Symbol:        trade.Symbol,
						Qty:           1,
						Side:          side,
						Type:          "limit",
						TimeInForce:   "day",
						LimitPrice:    limitPrice,
					}

					state.LastOrder = time.Now()
					log.Printf("[Strategy] 5M VWAP CROSSOVER -> LMT %s %d %s @ $%.2f (BarClose: $%.2f, VWAP: $%.2f)\n",
						order.Side, order.Qty, order.Symbol, order.LimitPrice, closedBar.Close, currentVWAP)

					select {
					case signalChan <- order:
					default:
						log.Println("[Strategy] WARNING: signalChan full, dropping signal")
					}
				}
			}

			// Save closed 5m bar metrics for next bar's comparison
			state.PrevBarClose = closedBar.Close
			state.PrevBarVWAP = currentVWAP
		}
	}
}
