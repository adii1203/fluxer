package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	aws_client "github.com/adii1203/fluxer/internal/aws"
	"github.com/adii1203/fluxer/internal/pdf"
	"github.com/adii1203/fluxer/internal/webhook"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap"
)

type Worker struct {
	ctx        context.Context
	logger     *zap.Logger
	awsClient  *aws_client.AwsClient
	svixClient *webhook.SvixClient
}

type Job struct {
	ObjectKey string `json:"objectKey"`
	PitchId   string `json:"pitchId"`
}

var jobProcessed = prometheus.NewCounter(
	prometheus.CounterOpts{
		Name: "worker_jobs_processed_total",
		Help: "Total number of SQS jobs processed",
	},
)

var jobFailed = prometheus.NewCounter(
	prometheus.CounterOpts{
		Name: "worker_jobs_failed_total",
		Help: "Total number of failed jobs",
	},
)

var jobDuration = prometheus.NewHistogram(
	prometheus.HistogramOpts{
		Name:    "worker_job_processing_second",
		Help:    "Time taken to process each job",
		Buckets: prometheus.DefBuckets,
	},
)

func init() {
	prometheus.MustRegister(jobProcessed, jobDuration, jobFailed)
}

func NewWorkerFunc(ctx context.Context, logger *zap.Logger, aws *aws_client.AwsClient, svix *webhook.SvixClient) *Worker {
	return &Worker{
		ctx:        ctx,
		logger:     logger,
		awsClient:  aws,
		svixClient: svix,
	}
}

func (w *Worker) Fetcher(jobs chan<- types.Message) {

	for {
		select {
		case <-w.ctx.Done():
			close(jobs)
			return

		default:
			msgBatch, err := w.awsClient.SqsClient.ReceiveMessage(context.Background(), &sqs.ReceiveMessageInput{
				QueueUrl:            aws.String(os.Getenv("SQS_URL")),
				MaxNumberOfMessages: 5,
				WaitTimeSeconds:     20,
			})

			if err != nil {
				w.logger.Error("SQS Recived failed", zap.Error(err))
				time.Sleep(2 * time.Second)
				continue
			}

			if len(msgBatch.Messages) == 0 {
				continue
			}

			for _, m := range msgBatch.Messages {
				// send jobs to channel
				jobs <- m
			}
		}

	}
}

func (w *Worker) Workers(job <-chan types.Message) {
	for {
		select {
		case <-w.ctx.Done():
			return

		case msg, ok := <-job:
			if !ok {
				return
			}

			w.processSingleJob(msg)
		}
	}
}

func (w *Worker) processSingleJob(msg types.Message) {

	start := time.Now()

	var job Job
	if err := json.Unmarshal([]byte(*msg.Body), &job); err != nil {
		w.logger.Error("Invalid SQS Payload", zap.Error(err))
		jobFailed.Inc()
		return
	}

	fmt.Println("Processing job: ", job.ObjectKey)

	defer func() {
		if r := recover(); r != nil {
			w.logger.Error("Panic in worker", zap.Any("error", r))
		}
	}()

	if err := w.awsClient.DownloadFile(w.ctx, os.Getenv("S3_BUCKET_NAME"), job.ObjectKey); err != nil {
		w.logger.Error("Download failed", zap.Error(err))
		jobFailed.Inc()
		return
	}

	if err := pdf.AddButton(job.ObjectKey); err != nil {
		w.logger.Error("Button add failed", zap.Error(err))
		jobFailed.Inc()
		return
	}

	if err := w.awsClient.UploadFile(w.ctx, os.Getenv("S3_BUCKET_NAME"), job.ObjectKey); err != nil {
		w.logger.Error("Upload failed", zap.Error(err))
		jobFailed.Inc()
		return
	}

	payload := map[string]any{
		"objectKey": job.ObjectKey,
		"pitchId":   job.PitchId,
	}

	if _, err := w.svixClient.SendWebhook(payload); err != nil {
		w.logger.Error("Webhook failed", zap.Error(err))
		jobFailed.Inc()
		return
	}

	_, err := w.awsClient.SqsClient.DeleteMessage(w.ctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(os.Getenv("SQS_URL")),
		ReceiptHandle: msg.ReceiptHandle,
	})

	if err != nil {
		w.logger.Error("Delete failed", zap.Error(err))
	}

	if err := os.Remove(job.ObjectKey); err != nil {
		w.logger.Info("Falied to remove file from server")
	}

	jobDuration.Observe(float64(time.Since(start)))
	jobProcessed.Inc()
	fmt.Println("Job processing: ", job.ObjectKey)

}
