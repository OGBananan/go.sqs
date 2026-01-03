package models

import "time"

// Queue represents a named container that enforces delivery semantics.
// This is the logical data model as specified in the spec.
type Queue struct {
	// Name is the unique identifier for this queue
	Name string

	// VisibilityTimeout is the duration a message remains invisible after receive
	VisibilityTimeout time.Duration

	// MaxReceiveCount is the maximum number of receive attempts before DLQ routing
	MaxReceiveCount int

	// Messages is the set of messages in the queue
	// Storage mechanism is implementation-defined
	Messages map[string]*Message

	// DeadLetterQueue is the set of messages that exceeded MaxReceiveCount
	DeadLetterQueue map[string]*Message

	// Tags are key-value pairs associated with the queue
	Tags map[string]string
}

// NewQueue creates a new queue with the specified attributes.
func NewQueue(name string, visibilityTimeout time.Duration, maxReceiveCount int) *Queue {
	return &Queue{
		Name:              name,
		VisibilityTimeout: visibilityTimeout,
		MaxReceiveCount:   maxReceiveCount,
		Messages:          make(map[string]*Message),
		DeadLetterQueue:   make(map[string]*Message),
		Tags:              make(map[string]string),
	}
}

// ApproximateNumberOfMessages returns the count of all messages in the queue
func (q *Queue) ApproximateNumberOfMessages() int {
	return len(q.Messages)
}

// ApproximateNumberOfMessagesNotVisible returns the count of invisible messages
func (q *Queue) ApproximateNumberOfMessagesNotVisible(now time.Time) int {
	count := 0
	for _, msg := range q.Messages {
		if msg.IsInvisible(now) {
			count++
		}
	}
	return count
}

