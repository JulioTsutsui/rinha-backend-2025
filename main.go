package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/JulioTsutsui/payment-processor/paymentservice"
	"github.com/JulioTsutsui/payment-processor/worker"
	"github.com/jackc/pgx/v5/pgxpool"
	"net/http"
	_ "net/http/pprof"
)

var dbpool *pgxpool.Pool

func init() {
	retries := 10

	for range retries {
		var err error

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		connStr := "postgresql://rinha:rinha@postgres:5432/rinha"

		dbpool, err = pgxpool.New(ctx, connStr)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Failed to connect to DB: %q\n", err)
			cancel()
			time.Sleep(5 * time.Second)
			continue
		}

		cancel()
		return
	}

	log.Panicln("Failed to connect to database")
	os.Exit(1)
}

func main() {
	defer dbpool.Close()

	ctx, cancel := context.WithCancel(context.Background())
	sigChan := make(chan os.Signal, 1)
	go func() {
		sig := <-sigChan
		log.Printf("Received signal to shutdown: %s", sig)
		cancel()
	}()

	for i := range 3 {
		worker := worker.NewWorker(i)
		go worker.Run(dbpool, ctx)
	}

	http.HandleFunc("/payments", handlePayments)
	http.HandleFunc("/payments-summary", handlePaymentSummary)
	http.HandleFunc("/purge", handleDBPurge)

	fmt.Println("There is no stop to the glaze")
	http.ListenAndServe(":8080", nil)
}

func handlePayments(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "This endpoint dont exists", http.StatusNotFound)
		return
	}

	var payment paymentservice.Payment
	err := json.NewDecoder(r.Body).Decode(&payment)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to decode payment body: %q", err)
		http.Error(w, "Failed to parse body", http.StatusInternalServerError)
		return
	}

	err = paymentservice.Enqueue(dbpool, context.Background(), payment)

	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to enqueue data: %v\n%q", payment, err)
		http.Error(w, "Failed to enqueue data", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	fmt.Fprintf(w, "Payment glazed")
}

func handlePaymentSummary(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "This endpoint dont exists", http.StatusNotFound)
		return
	}

	sum_arr := make(map[string]paymentservice.PaymentSummary)

	urlquery := r.URL.Query()
	from, err := time.Parse(time.RFC3339Nano, urlquery.Get("from"))
	if err != nil {
		fmt.Println("Failed to parse from", urlquery.Get("from"))
	}
	to, err := time.Parse(time.RFC3339Nano, urlquery.Get("to"))
	if err != nil {
		fmt.Println("Failed to parse to", urlquery.Get("to"))
	}

	defaultSummary, err := paymentservice.GetPaymentSummary(dbpool, context.Background(), paymentservice.DEFAULT, from, to)
	if err != nil {
		log.Printf("Failed to retrieve data for default summary: %q", err)
		http.Error(w, "Failed to retrieve data from DB", http.StatusInternalServerError)
		return
	}

	fallbackSummary, err := paymentservice.GetPaymentSummary(dbpool, context.Background(), paymentservice.FALLBACK, from, to)
	if err != nil {
		log.Printf("Failed to retrieve data for fallback summary: %q", err)
		http.Error(w, "Failed to retrieve data from DB", http.StatusInternalServerError)
		return
	}

	sum_arr["default"] = defaultSummary
	sum_arr["fallback"] = fallbackSummary

	w.Header().Set("content-type", "application/json")
	w.WriteHeader(http.StatusOK)

	json.NewEncoder(w).Encode(sum_arr)
}

func handleDBPurge(w http.ResponseWriter, _ *http.Request) {
	err := paymentservice.PurgeDB(dbpool, context.Background())
	if err != nil {
		log.Printf("Failed to retrieve data for default summary: %q", err)
		http.Error(w, "Failed to retrieve data from DB", http.StatusInternalServerError)
		return
	}

	w.Header().Set("content-type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode("database purged successfully")
}
