package webhook

import (
	"context"
	"os"

	svix "github.com/svix/svix-webhooks/go"
	"github.com/svix/svix-webhooks/go/models"
)

type SvixClient struct {
	sc *svix.Svix
}

func NewSvixClient(svixtoken string) (*SvixClient, error) {
	sc, err := svix.New(svixtoken, &svix.SvixOptions{})
	if err != nil {
		return nil, err
	}
	return &SvixClient{
		sc: sc,
	}, nil
}

func (wh *SvixClient) SendWebhook(payload map[string]any) (*models.MessageOut, error) {
	msg, err := wh.sc.Message.Create(
		context.Background(),
		os.Getenv("SVIX_APP_ID"),
		models.MessageIn{
			EventType: "resume.success",
			Payload:   payload,
		},
		&svix.MessageCreateOptions{},
	)

	return msg, err

}

// testsk_wDiUaJhlmQSm1ohbW42owsffmvs4H7QR.eu
