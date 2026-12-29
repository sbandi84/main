package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/joho/godotenv"
)

// 1. Place parseSymbolExchanges OUTSIDE func main() (right above it)
func parseSymbolExchanges(raw string) ([]string, map[string]string) {
	if strings.TrimSpace(raw) == "" {
		raw = "AAPL:NASDAQ,SPY:ARCA"
	}

	var symbols []string
	exchanges := make(map[string]string)

	for _, entry := range strings.Split(raw, ",") {
		parts := strings.SplitN(strings.TrimSpace(entry), ":", 2)
		sym := strings.ToUpper(strings.TrimSpace(parts[0]))
		if sym == "" {
			continue
		}
		symbols = append(symbols, sym)
		if len(parts) == 2 && strings.TrimSpace(parts[1]) != "" {
			exchanges[sym] = strings.ToUpper(strings.TrimSpace(parts[1]))
		}
	}
	return symbols, exchanges
}

func main() {
	if err := godotenv.Load(); err != nil {
		log.Println("No .env file found, falling back to system environment variables")
	}

	brokerName := os.Getenv("BROKER")
	if brokerName == "" {
		brokerName = "ibkr"
	}

	var broker Broker
	var symbols []string

	switch brokerName {
	case "alpaca":
		apiKey := os.Getenv("APCA_API_KEY_ID")
		apiSecret := os.Getenv("APCA_API_SECRET_KEY")
		if apiKey == "" || apiSecret == "" {
			log.Fatal("Missing APCA_API_KEY_ID or APCA_API_SECRET_KEY")
		}
		broker = NewAlpacaBroker(
			apiKey,
			apiSecret,
			"wss://stream.data.alpaca.markets/v2/test",
			"https://paper-api.alpaca.markets",
		)
		symbols = []string{"FAKEPACA"}

	case "ibkr":
		host := os.Getenv("IBKR_HOST")
		if host == "" {
			host = "127.0.0.1"
		}

		port := 7497
		if portStr := os.Getenv("IBKR_PORT"); portStr != "" {
			p, err := strconv.Atoi(portStr)
			if err != nil {
				log.Fatalf("Invalid IBKR_PORT %q: %v", portStr, err)
			}
			port = p
		}

		marketDataType := 4
		if mdtStr := os.Getenv("IBKR_MARKET_DATA_TYPE"); mdtStr != "" {
			mdt, err := strconv.Atoi(mdtStr)
			if err != nil || mdt < 1 || mdt > 4 {
				log.Fatalf("Invalid IBKR_MARKET_DATA_TYPE %q (must be 1, 2, 3, or 4)", mdtStr)
			}
			marketDataType = mdt
		}

		parsedSymbols, exchangeMap := parseSymbolExchanges(os.Getenv("IBKR_SYMBOLS"))

		ibBroker, err := NewIBKRBroker(host, port, 10, marketDataType)
		if err != nil {
			log.Fatalf("Failed to connect to IBKR TWS: %v", err)
		}
		ibBroker.PrimaryExchanges = exchangeMap
		broker = ibBroker
		symbols = parsedSymbols

	default:
		log.Fatalf("Unsupported BROKER: %s", brokerName)
	}

	riskLimits := RiskLimits{
		MaxOrderQty:     1,
		MaxPositionQty:  2,
		MaxNotionalUSD:  1000.00,
		MaxDailyLossUSD: 50.00,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	initialPositions, err := broker.SyncPositions(ctx)
	if err != nil {
		log.Fatalf("Failed to sync initial positions: %v", err)
	}

	tradeChan := make(chan TradeEvent, 10000)
	signalChan := make(chan OrderRequest, 1000)
	updateChan := make(chan OrderUpdate, 1000)
	approvedChan := make(chan OrderRequest, 1000)

	var wg sync.WaitGroup
	wg.Add(5)

	go func() {
		defer wg.Done()
		broker.StreamTicks(ctx, symbols, tradeChan)
	}()

	go func() {
		defer wg.Done()
		broker.StreamUpdates(ctx, updateChan)
	}()

	go func() {
		defer wg.Done()
		runStrategy(ctx, tradeChan, signalChan)
	}()

	go func() {
		defer wg.Done()
		runRiskManager(ctx, riskLimits, initialPositions, signalChan, updateChan, approvedChan)
	}()

	go func() {
		defer wg.Done()
		runExecutionWorker(ctx, broker, approvedChan)
	}()

	log.Printf("Trading engine started using [%s] adapter with Risk Guardrails active. Press Ctrl+C to stop.\n", brokerName)
	<-ctx.Done()
	wg.Wait()
	log.Println("All workers stopped cleanly.")
}
