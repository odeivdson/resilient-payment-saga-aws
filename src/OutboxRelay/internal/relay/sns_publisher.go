package relay

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sns/types"
)

type SNSPublisher struct {
	client   *sns.Client
	topicARN string
}

func NewSNSPublisher(client *sns.Client, topicARN string) *SNSPublisher {
	return &SNSPublisher{
		client:   client,
		topicARN: topicARN,
	}
}

func (p *SNSPublisher) Publish(ctx context.Context, record OutboxRecord, correlationID string) error {
	attrs := map[string]types.MessageAttributeValue{
		"eventType": {
			DataType:    aws.String("String"),
			StringValue: aws.String(record.EventType),
		},
		"aggregateId": {
			DataType:    aws.String("String"),
			StringValue: aws.String(record.AggregateID),
		},
	}

	if correlationID != "" {
		attrs["correlationId"] = types.MessageAttributeValue{
			DataType:    aws.String("String"),
			StringValue: aws.String(correlationID),
		}
	}

	_, err := p.client.Publish(ctx, &sns.PublishInput{
		TopicArn:          aws.String(p.topicARN),
		Message:           aws.String(string(record.Payload)),
		MessageAttributes: attrs,
	})
	return err
}
