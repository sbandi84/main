package main

import (
	"context"
	"log"
	"strings"
)

type RiskLimits struct {
	MaxOrderQty     int
	MaxPositionQty  int
	MaxNotionalUSD  float64
	MaxDailyLossUSD float64
}

type pendingOrderRecord struct {
	Order    OrderRequest
	AvgEntry float64
	EstPnL   float64
}

func runRiskManager(
	ctx context.Context,
	limits RiskLimits,
	initialPositions map[string]PositionInfo,
	signalChan <-chan OrderRequest,
	updateChan <-chan OrderUpdate,
	approvedChan chan<- OrderRequest,
) {
	positions := make(map[string]int)
	costBasis := make(map[string]float64)
	pendingOrders := make(map[string]pendingOrderRecord)
	dailyPnL := 0.0
	killSwitch := false

	// Seed existing positions synced from broker on startup
	for sym, info := range initialPositions {
		if info.Qty != 0 {
			positions[sym] = info.Qty
			costBasis[sym] = float64(info.Qty) * info.AvgCost
			log.Printf("[Risk] Seeded existing position: %d %s @ avg $%.2f\n", info.Qty, sym, info.AvgCost)
		}
	}

	for {
		select {
		case <-ctx.Done():
			log.Println("[Risk] Shutting down...")
			return

		// 1. Reconcile real-time fill, cancel, and rejection callbacks
		case upd := <-updateChan:
			pending, exists := pendingOrders[upd.ClientOrderID]
			if !exists {
				continue
			}
			delete(pendingOrders, upd.ClientOrderID)

			side := strings.ToLower(pending.Order.Side)
			sym := pending.Order.Symbol
			qty := pending.Order.Qty

			switch upd.Status {
			case "Cancelled", "Rejected":
				if side == "buy" {
					positions[sym] -= qty
					costBasis[sym] -= float64(qty) * pending.Order.LimitPrice
					if costBasis[sym] < 0 {
						costBasis[sym] = 0
					}
				} else if side == "sell" {
					positions[sym] += qty
					costBasis[sym] += pending.AvgEntry * float64(qty)
					dailyPnL -= pending.EstPnL
				}
				log.Printf("[Risk] RELEASED SLOT (%s - %s): %s %d %s | Restored NetPos: %d\n",
					upd.Status, upd.Reason, strings.ToUpper(side), qty, sym, positions[sym])

			case "Filled":
				if side == "buy" && upd.AvgFillPrice > 0 {
					// Adjust estimated limit cost to actual execution fill price
					costBasis[sym] += float64(qty) * (upd.AvgFillPrice - pending.Order.LimitPrice)
				} else if side == "sell" && upd.AvgFillPrice > 0 {
					// Adjust estimated PnL to actual execution fill price
					dailyPnL += float64(qty) * (upd.AvgFillPrice - pending.Order.LimitPrice)
					if dailyPnL <= -limits.MaxDailyLossUSD {
						killSwitch = true
						log.Printf("[Risk] DAILY LOSS LIMIT HIT ($%.2f) — KILL SWITCH TRIPPED!\n", dailyPnL)
					}
				}
				log.Printf("[Risk] CONFIRMED FILL: %s %d %s @ $%.2f | NetPos: %d | RealizedPnL: $%.2f\n",
					strings.ToUpper(side), qty, sym, upd.AvgFillPrice, positions[sym], dailyPnL)
			}

		// 2. Evaluate new incoming strategy signals
		case order := <-signalChan:
			if killSwitch {
				log.Printf("[Risk] KILL SWITCH ACTIVE — blocked %s %d %s\n", order.Side, order.Qty, order.Symbol)
				continue
			}

			if dailyPnL <= -limits.MaxDailyLossUSD {
				killSwitch = true
				log.Printf("[Risk] DAILY LOSS LIMIT HIT ($%.2f) — KILL SWITCH TRIPPED!\n", dailyPnL)
				continue
			}

			if order.Qty <= 0 || order.Qty > limits.MaxOrderQty {
				log.Printf("[Risk] REJECTED %s: qty %d exceeds MaxOrderQty (%d)\n",
					order.Symbol, order.Qty, limits.MaxOrderQty)
				continue
			}

			if order.LimitPrice <= 0 {
				log.Printf("[Risk] REJECTED %s: missing valid LimitPrice\n", order.Symbol)
				continue
			}

			side := strings.ToLower(order.Side)
			currentPos := positions[order.Symbol]
			orderValue := float64(order.Qty) * order.LimitPrice

			if side == "buy" {
				newPos := currentPos + order.Qty
				if newPos > limits.MaxPositionQty {
					log.Printf("[Risk] REJECTED BUY %s: would exceed MaxPositionQty (%d > %d)\n",
						order.Symbol, newPos, limits.MaxPositionQty)
					continue
				}
				if costBasis[order.Symbol]+orderValue > limits.MaxNotionalUSD {
					log.Printf("[Risk] REJECTED BUY %s: would exceed MaxNotionalUSD ($%.2f)\n",
						order.Symbol, limits.MaxNotionalUSD)
					continue
				}

				positions[order.Symbol] = newPos
				costBasis[order.Symbol] += orderValue
				pendingOrders[order.ClientOrderID] = pendingOrderRecord{Order: order}

			} else if side == "sell" {
				if currentPos < order.Qty {
					log.Printf("[Risk] REJECTED SELL %s: insufficient shares held (%d < %d) — shorting blocked\n",
						order.Symbol, currentPos, order.Qty)
					continue
				}

				avgEntry := costBasis[order.Symbol] / float64(currentPos)
				tradePnL := (order.LimitPrice - avgEntry) * float64(order.Qty)
				dailyPnL += tradePnL

				positions[order.Symbol] = currentPos - order.Qty
				costBasis[order.Symbol] -= avgEntry * float64(order.Qty)
				pendingOrders[order.ClientOrderID] = pendingOrderRecord{
					Order:    order,
					AvgEntry: avgEntry,
					EstPnL:   tradePnL,
				}
			} else {
				log.Printf("[Risk] REJECTED %s: unknown order side %q\n", order.Symbol, order.Side)
				continue
			}

			log.Printf("[Risk] APPROVED %s %d %s @ $%.2f | Reserved NetPos: %d | EstDailyPnL: $%.2f\n",
				strings.ToUpper(side), order.Qty, order.Symbol, order.LimitPrice, positions[order.Symbol], dailyPnL)

			select {
			case approvedChan <- order:
			default:
				log.Println("[Risk] WARNING: approvedChan full, dropping approved order")
			}
		}
	}
}
