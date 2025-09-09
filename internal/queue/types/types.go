package types

import "time"

type Channel string

const (
	Email Channel = "email"
	SMS   Channel = "sms"
	Push  Channel = "push"
)

type NotificationJob struct {
	ID         string
	Channel    Channel
	To         string
	Subject    string
	Body       string
	Status     string
	RetryCount int
	CreatedAt  time.Time
	UpdatedAt  time.Time
}
