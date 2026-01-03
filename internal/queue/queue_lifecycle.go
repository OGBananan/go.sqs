package queue

import (
	"fmt"
	"time"

	"go.sqs/internal/errors"
	"go.sqs/internal/models"
)

// CreateQueue creates a new queue with the specified attributes.
// Returns an error if a queue with the same name already exists.
func (m *Manager) CreateQueue(queueName string, visibilityTimeout time.Duration, maxReceiveCount int) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.queues[queueName]; exists {
		return errors.ErrQueueAlreadyExists
	}

	queue := models.NewQueue(queueName, visibilityTimeout, maxReceiveCount)
	m.queues[queueName] = queue

	return nil
}

// DeleteQueue removes a queue and all its messages.
// The operation is irreversible.
func (m *Manager) DeleteQueue(queueName string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.queues[queueName]; !exists {
		return errors.ErrQueueNotFound
	}

	delete(m.queues, queueName)
	return nil
}

// ListQueues returns all existing queue names.
// Order is unspecified.
func (m *Manager) ListQueues() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()

	names := make([]string, 0, len(m.queues))
	for name := range m.queues {
		names = append(names, name)
	}

	return names
}

// GetQueue retrieves a queue by name.
// Returns an error if the queue does not exist.
func (m *Manager) GetQueue(queueName string) (*models.Queue, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	queue, exists := m.queues[queueName]
	if !exists {
		return nil, errors.ErrQueueNotFound
	}

	return queue, nil
}

// GetQueueAttributes returns the attributes of a queue.
func (m *Manager) GetQueueAttributes(queueName string) (*QueueAttributes, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	queue, exists := m.queues[queueName]
	if !exists {
		return nil, errors.ErrQueueNotFound
	}

	now := time.Now()
	return &QueueAttributes{
		VisibilityTimeout:                queue.VisibilityTimeout,
		MaxReceiveCount:                   queue.MaxReceiveCount,
		ApproximateNumberOfMessages:      queue.ApproximateNumberOfMessages(),
		ApproximateNumberOfMessagesNotVisible: queue.ApproximateNumberOfMessagesNotVisible(now),
		DeadLetterQueueName:              fmt.Sprintf("%s-dlq", queueName),
	}, nil
}

// SetQueueAttributes updates mutable queue attributes.
// Changes apply only to future receives; in-flight messages are unaffected.
func (m *Manager) SetQueueAttributes(queueName string, visibilityTimeout *time.Duration, maxReceiveCount *int) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	queue, exists := m.queues[queueName]
	if !exists {
		return errors.ErrQueueNotFound
	}

	if visibilityTimeout != nil {
		queue.VisibilityTimeout = *visibilityTimeout
	}

	if maxReceiveCount != nil {
		queue.MaxReceiveCount = *maxReceiveCount
	}

	return nil
}

// PurgeQueue removes all visible and invisible messages from the queue.
// Does NOT affect queue attributes or DLQ contents.
func (m *Manager) PurgeQueue(queueName string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	queue, exists := m.queues[queueName]
	if !exists {
		return errors.ErrQueueNotFound
	}

	// Clear all messages but keep the queue structure
	queue.Messages = make(map[string]*models.Message)

	return nil
}

// QueueAttributes represents the attributes returned by GetQueueAttributes
type QueueAttributes struct {
	VisibilityTimeout                    time.Duration
	MaxReceiveCount                      int
	ApproximateNumberOfMessages          int
	ApproximateNumberOfMessagesNotVisible int
	DeadLetterQueueName                  string
}

