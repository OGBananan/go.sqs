package queue

import (
	"fmt"

	"go.sqs/internal/errors"
)

// GetQueueURL returns the queue URL for a given queue name.
// In local SQS, this is simply the queue name or a formatted URL.
func (m *Manager) GetQueueURL(queueName string) (string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if _, exists := m.queues[queueName]; !exists {
		return "", errors.ErrQueueNotFound
	}

	// Return a simple URL format: local://queue-name
	// This matches the pattern of AWS SQS URLs
	return fmt.Sprintf("local://%s", queueName), nil
}

// ListDeadLetterSourceQueues returns a list of queue names that have messages in their DLQ.
func (m *Manager) ListDeadLetterSourceQueues(queueName string) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	queue, exists := m.queues[queueName]
	if !exists {
		return nil, errors.ErrQueueNotFound
	}

	// If the specified queue has messages in its DLQ, return the queue name
	// In a more complex implementation, this could track which queues source messages to DLQs
	if len(queue.DeadLetterQueue) > 0 {
		return []string{queueName}, nil
	}

	return []string{}, nil
}

// SetQueueTags sets tags on a queue.
func (m *Manager) SetQueueTags(queueName string, tags map[string]string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	queue, exists := m.queues[queueName]
	if !exists {
		return errors.ErrQueueNotFound
	}

	// Merge tags (overwrite existing)
	for k, v := range tags {
		queue.Tags[k] = v
	}

	return nil
}

// GetQueueTags returns all tags for a queue.
func (m *Manager) GetQueueTags(queueName string) (map[string]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	queue, exists := m.queues[queueName]
	if !exists {
		return nil, errors.ErrQueueNotFound
	}

	// Return a copy of the tags
	tags := make(map[string]string)
	for k, v := range queue.Tags {
		tags[k] = v
	}

	return tags, nil
}

// ListQueueTags returns all tags for a queue (alias for GetQueueTags for SQS compatibility).
func (m *Manager) ListQueueTags(queueName string) (map[string]string, error) {
	return m.GetQueueTags(queueName)
}

// MessageMoveTask represents a message move task (stub for now, out of scope per spec)
type MessageMoveTask struct {
	TaskID     string
	SourceARN  string
	DestARN    string
	Status     string
	StartedTimestamp int64
}

// ListMessageMoveTasks returns message move tasks (stub implementation).
// Per spec, message move tasks are out of scope, so this returns empty.
func (m *Manager) ListMessageMoveTasks(queueName string) ([]MessageMoveTask, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	if _, exists := m.queues[queueName]; !exists {
		return nil, errors.ErrQueueNotFound
	}

	// Stub: return empty list as message move tasks are out of scope
	return []MessageMoveTask{}, nil
}

