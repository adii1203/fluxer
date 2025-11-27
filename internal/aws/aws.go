package aws

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/smithy-go"
)

type AwsClient struct {
	S3Client  *s3.Client
	SqsClient *sqs.Client
}

func NewAwsClient() *AwsClient {
	cfg, err := config.LoadDefaultConfig(context.Background())
	if err != nil {
		fmt.Println("Couldn't load default configuration. Have you set up your AWS account?")
		log.Fatal(err)
	}

	return &AwsClient{
		S3Client:  s3.NewFromConfig(cfg),
		SqsClient: sqs.NewFromConfig(cfg),
	}
}

func (client *AwsClient) DownloadFile(ctx context.Context, bucketName, objectKey string) error {
	result, err := client.S3Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucketName),
		Key:    aws.String(objectKey),
	})

	if err != nil {
		var noKey *types.NoSuchKey
		if errors.As(err, &noKey) {
			log.Printf("Can't get object %s from bucket %s. No such key exists.\n", objectKey, bucketName)
			err = noKey
		} else {
			log.Printf("Couldn't get object %v:%v. Here's why: %v\n", bucketName, objectKey, err)
		}
		return err
	}
	defer result.Body.Close()

	file, err := os.Create(objectKey)
	if err != nil {
		log.Printf("Couldn't create file %v. Here's why: %v\n", objectKey, err)
		return err
	}
	defer file.Close()
	body, err := io.ReadAll(result.Body)
	if err != nil {
		log.Printf("Couldn't read object body from %v. Here's why: %v\n", objectKey, err)
	}
	_, err = file.Write(body)
	return err
}

func (client *AwsClient) UploadFile(ctx context.Context, bucketName string, objectKey string) error {
	file, err := os.Open(objectKey)
	if err != nil {
		log.Printf("Couldn't open file %v to upload. Here's why: %v\n", objectKey, err)
	} else {
		defer file.Close()
		_, err = client.S3Client.PutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(bucketName),
			Key:    aws.String(fmt.Sprintf("final/%s", objectKey)),
			Body:   file,
		})
		if err != nil {
			var apiErr smithy.APIError
			if errors.As(err, &apiErr) && apiErr.ErrorCode() == "EntityTooLarge" {
				log.Printf("Error while uploading object to %s. The object is too large.\n"+
					"To upload objects larger than 5GB, use the S3 console (160GB max)\n"+
					"or the multipart upload API (5TB max).", bucketName)
			} else {
				log.Printf("Couldn't upload file %v to %v:%v. Here's why: %v\n",
					objectKey, bucketName, fmt.Sprintf("final/%s", objectKey), err)
			}
		} else {
			err = s3.NewObjectExistsWaiter(client.S3Client).Wait(
				ctx, &s3.HeadObjectInput{Bucket: aws.String(bucketName), Key: aws.String(objectKey)}, time.Minute)
			if err != nil {
				log.Printf("Failed attempt to wait for object %s to exist.\n", objectKey)
			}
		}
	}
	return err
}
