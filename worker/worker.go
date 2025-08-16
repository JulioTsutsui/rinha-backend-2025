package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/JulioTsutsui/payment-processor/paymentservice"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sony/gobreaker/v2"
)

type Worker struct {
	cb *gobreaker.CircuitBreaker[bool]
	id int
}

func NewWorker(id int) Worker {
	st := gobreaker.Settings{
		Name:        "DefaultCB",
		MaxRequests: 5,
		Interval:    500 * time.Millisecond,
		Timeout:     500 * time.Millisecond,
	}

	return Worker{
		cb: gobreaker.NewCircuitBreaker[bool](st),
		id: id,
	}
}

func (wk *Worker) Run(db *pgxpool.Pool, ctx context.Context) {
	for {
		processor := paymentservice.DEFAULT
		payment, err := paymentservice.Dequeue(db, ctx)
		if err != nil {
			log.Printf("Failed to dequeue payment: %q", err)
		}

		if (payment == paymentservice.Payment{}) {
			time.Sleep(5 * time.Second)
			continue
		}

		timeNow := time.Now().UTC()
		_, err = wk.cb.Execute(func() (bool, error) {
			httpClient := &http.Client{
				Timeout: 2 * time.Second,
			}
			return true, sendPaymentToProcessor(paymentservice.DEFAULT, payment, httpClient, timeNow)
		})

		if err != nil {
			log.Printf("Circuit is closed to DEFAULT, attempting fallback: %q", err)

			httpClient := &http.Client{
				Timeout: 5 * time.Second,
			}
			_, err = wk.cb.Execute(func() (bool, error) {
				return true, sendPaymentToProcessor(paymentservice.FALLBACK, payment, httpClient, timeNow)
			})

			if err != nil {
				log.Printf("Failed to send data to fallback processor: %q", err)

				_, err = paymentservice.UpdatePaymentStatus(db, ctx, payment, "QUEUED")
				if err != nil {
					log.Printf("Failed to update payment: %q", err)
				}
				continue
			}

			processor = paymentservice.FALLBACK
		}

		_, err = paymentservice.FinishPayment(db, ctx, payment, processor, timeNow)
		if err != nil {
			log.Printf("Failed to update payment: %q", err)
		}

	}
}

func sendPaymentToProcessor(ptype string, payment paymentservice.Payment, httpClient *http.Client, now time.Time) error {
	type PaymentRequest struct {
		CorrelationId string  `json:"correlationId"`
		Amount        float64 `json:"amount"`
		RequestedAt   string  `json:"requestedAt"`
	}

	paymentReq := PaymentRequest{
		CorrelationId: payment.CorrelationId,
		Amount:        payment.Amount,
		RequestedAt:   now.Format(time.RFC3339Nano),
	}

	json_body, err := json.Marshal(paymentReq)
	if err != nil {
		log.Printf("Failed to marshal payment to json: %v", err)
		return err
	}

	byte_arr := bytes.NewBuffer(json_body)
	res, err := httpClient.Post("http://payment-processor-"+ptype+":8080/payments", "application/json", byte_arr)
	if err != nil {
		return err
	}

	if res.StatusCode < 200 || res.StatusCode > 300 {
		return fmt.Errorf("Response is not OK: %v", res.StatusCode)
	}

	return nil
}
