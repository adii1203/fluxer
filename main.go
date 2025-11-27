package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	aws_client "github.com/adii1203/fluxer/internal/aws"
	"github.com/adii1203/fluxer/internal/webhook"
	"github.com/adii1203/fluxer/internal/worker"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/joho/godotenv"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
)

func handleShutdown(cancel context.CancelFunc) {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGINT, syscall.SIGTERM)
	<-ch
	cancel()
}

func main() {
	if err := godotenv.Load(); err != nil {
		log.Fatal("Failed to load env")
	}

	logger, _ := zap.NewProduction()
	defer logger.Sync()

	go func() {
		http.Handle("/metrics", promhttp.Handler())
		http.ListenAndServe("0.0.0.0:8080", nil)
	}()

	awsClient := aws_client.NewAwsClient()

	svixClient, err := webhook.NewSvixClient(os.Getenv("SVIX_TOKEN"))
	if err != nil {
		fmt.Println("client err")
		log.Fatal(err.Error())
	}

	logger.Info("Worker started...")

	ctx, cancle := context.WithCancel(context.Background())
	go handleShutdown(cancle)

	jobs := make(chan types.Message, 20)

	worker := worker.NewWorkerFunc(ctx, logger, awsClient, svixClient)

	go worker.Fetcher(jobs)

	workerCount := 5
	for i := 0; i < workerCount; i++ {
		go worker.Workers(jobs)
	}

	<-ctx.Done()
	fmt.Println("Shutting down")

}
