package paymentservice

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	DEFAULT  string = "default"
	FALLBACK string = "fallback"
)

type Payment struct {
	CorrelationId string  `json:"correlationId"`
	Amount        float64 `json:"amount"`
}

type PaymentSummary struct {
	TotalRequests int     `json:"totalRequests"`
	TotalAmount   float64 `json:"totalAmount"`
}

func Dequeue(dbpool *pgxpool.Pool, ctx context.Context) (Payment, error) {
	var payment Payment

	tx, err := dbpool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return payment, fmt.Errorf("Failed to start a transaction: %q", err)
	}

	defer tx.Rollback(ctx)

	queryStr := `
		SELECT correlation_id, amount 
		FROM payments
		WHERE status = $1
		ORDER BY requested_at
		FOR UPDATE SKIP LOCKED
		LIMIT 1
	`

	err = tx.QueryRow(ctx, queryStr, "QUEUED").Scan(&payment.CorrelationId, &payment.Amount)

	if err == pgx.ErrNoRows {
		return payment, nil
	}

	if err != nil {
		return payment, fmt.Errorf("Failed to get data from payments: %q", err)
	}

	updateQueryStr := `
		UPDATE payments
		SET status = $1
		WHERE correlation_id = $2
	`
	_, err = tx.Exec(ctx, updateQueryStr, "IN_PROGRESS", payment.CorrelationId)
	if err != nil {
		return payment, fmt.Errorf("Failed to update payment: %v\nerr: %q", payment, err)
	}

	err = tx.Commit(ctx)
	if err != nil {
		return payment, fmt.Errorf("Failed to commit transaction: %q", err)
	}

	return payment, nil
}

func UpdatePaymentStatus(dbpool *pgxpool.Pool, ctx context.Context, payment Payment, status string) (bool, error) {
	tx, err := dbpool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, fmt.Errorf("Failed to start a transaction: %q", err)
	}

	defer tx.Rollback(ctx)

	updateQueryStr := `
		UPDATE payments
		SET status = $1
		WHERE correlation_id = $2
	`
	_, err = tx.Exec(ctx, updateQueryStr, status, payment.CorrelationId)
	if err != nil {
		return false, fmt.Errorf("Failed to update payment: %v\nerr: %q", payment, err)
	}

	err = tx.Commit(ctx)
	if err != nil {
		return false, fmt.Errorf("Failed to commit transaction: %q", err)
	}

	return true, nil
}

func FinishPayment(dbpool *pgxpool.Pool, ctx context.Context, payment Payment, processor string, processedDate time.Time) (bool, error) {
	tx, err := dbpool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return false, fmt.Errorf("Failed to start a transaction: %q", err)
	}

	defer tx.Rollback(ctx)

	updateQueryStr := `
		UPDATE payments
		SET status = $1, processed_at = $2, processor = $3
		WHERE correlation_id = $4
	`
	_, err = tx.Exec(ctx, updateQueryStr, "DONE", processedDate, processor, payment.CorrelationId)
	if err != nil {
		return false, fmt.Errorf("Failed to update payment: %v\nerr: %q", payment, err)
	}

	err = tx.Commit(ctx)
	if err != nil {
		return false, fmt.Errorf("Failed to commit transaction: %q", err)
	}

	return true, nil
}

func Enqueue(dbpool *pgxpool.Pool, ctx context.Context, payment Payment) error {
	_, err := dbpool.Exec(context.Background(), "INSERT INTO payments (correlation_id, amount) values ($1, $2)", payment.CorrelationId, payment.Amount)

	if err != nil {
		return err
	}

	return nil
}

func GetPaymentSummary(dbpool *pgxpool.Pool, ctx context.Context, processor string, from time.Time, to time.Time) (PaymentSummary, error) {
	var summary PaymentSummary
	query := "SELECT COALESCE(count(id), 0), COALESCE(sum(amount), 0.0) FROM payments WHERE status = 'DONE' and processed_at >= $1 and processed_at <= $2 and processor = $3"

	err := dbpool.QueryRow(ctx, query, from, to, processor).Scan(&summary.TotalRequests, &summary.TotalAmount)

	if err != nil {
		log.Printf("Failed to get summary: %q", err)
		return PaymentSummary{}, nil
	}

	return summary, nil
}

func PurgeDB(dbpool *pgxpool.Pool, ctx context.Context) error {
	query := "TRUNCATE payments"
	_, err := dbpool.Query(ctx, query)

	if err != nil {
		log.Printf("Failed to truncate database: %q", err)
		return err
	}

	return nil

}
