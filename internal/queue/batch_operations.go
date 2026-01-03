package queue

import (
	"time"

	"go.sqs/internal/errors"
	"go.sqs/internal/models"
)

// BatchResultEntry represents a successful batch operation entry
type BatchResultEntry struct {
	ID            string
	MessageID     string
	ReceiptHandle string
}

// BatchResultError represents a failed batch operation entry
type BatchResultError struct {
	ID      string
	Code    string
	Message string
}

// SendMessageBatchRequest represents a single message in a batch send request
type SendMessageBatchRequest struct {
	ID  string
	Body []byte
}

// SendMessageBatchResult represents the result of a batch send operation
type SendMessageBatchResult struct {
	Successful []BatchResultEntry
	Failed     []BatchResultError
}

// SendMessageBatch sends multiple messages to a queue in a single operation.
// Returns successful and failed entries.
func (m *Manager) SendMessageBatch(queueName string, entries []SendMessageBatchRequest) (*SendMessageBatchResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	queue, exists := m.queues[queueName]
	if !exists {
		return nil, errors.ErrQueueNotFound
	}

	result := &SendMessageBatchResult{
		Successful: make([]BatchResultEntry, 0),
		Failed:     make([]BatchResultError, 0),
	}

	// Track IDs to detect duplicates
	seenIDs := make(map[string]bool)

	for _, entry := range entries {
		// Validate entry ID uniqueness
		if seenIDs[entry.ID] {
			result.Failed = append(result.Failed, BatchResultError{
				ID:      entry.ID,
				Code:    "DuplicateEntryId",
				Message: "Duplicate entry ID in batch request",
			})
			continue
		}
		seenIDs[entry.ID] = true

		// Create and add message
		message := &models.Message{
			ID:            generateID(),
			Body:          entry.Body,
			ReceiveCount:  0,
			VisibleAt:     time.Now(),
			ReceiptHandle: "",
		}

		queue.Messages[message.ID] = message

		result.Successful = append(result.Successful, BatchResultEntry{
			ID:        entry.ID,
			MessageID: message.ID,
		})
	}

	return result, nil
}

// DeleteMessageBatchRequest represents a single delete request in a batch
type DeleteMessageBatchRequest struct {
	ID            string
	ReceiptHandle string
}

// DeleteMessageBatchResult represents the result of a batch delete operation
type DeleteMessageBatchResult struct {
	Successful []BatchResultEntry
	Failed     []BatchResultError
}

// DeleteMessageBatch deletes multiple messages from a queue in a single operation.
func (m *Manager) DeleteMessageBatch(queueName string, entries []DeleteMessageBatchRequest) (*DeleteMessageBatchResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	queue, exists := m.queues[queueName]
	if !exists {
		return nil, errors.ErrQueueNotFound
	}

	result := &DeleteMessageBatchResult{
		Successful: make([]BatchResultEntry, 0),
		Failed:     make([]BatchResultError, 0),
	}

	// Track IDs to detect duplicates
	seenIDs := make(map[string]bool)

	// Build receipt handle to message map for efficient lookup
	receiptHandleMap := make(map[string]*models.Message)
	for _, msg := range queue.Messages {
		if msg.ReceiptHandle != "" {
			receiptHandleMap[msg.ReceiptHandle] = msg
		}
	}

	for _, entry := range entries {
		// Validate entry ID uniqueness
		if seenIDs[entry.ID] {
			result.Failed = append(result.Failed, BatchResultError{
				ID:      entry.ID,
				Code:    "DuplicateEntryId",
				Message: "Duplicate entry ID in batch request",
			})
			continue
		}
		seenIDs[entry.ID] = true

		// Find message by receipt handle
		message, exists := receiptHandleMap[entry.ReceiptHandle]
		if !exists {
			result.Failed = append(result.Failed, BatchResultError{
				ID:      entry.ID,
				Code:    "ReceiptHandleIsInvalid",
				Message: "The receipt handle is invalid or expired",
			})
			continue
		}

		// Delete the message
		delete(queue.Messages, message.ID)

		result.Successful = append(result.Successful, BatchResultEntry{
			ID: entry.ID,
		})
	}

	return result, nil
}

// ChangeMessageVisibilityBatchRequest represents a single visibility change request in a batch
type ChangeMessageVisibilityBatchRequest struct {
	ID                string
	ReceiptHandle     string
	VisibilityTimeout time.Duration
}

// ChangeMessageVisibilityBatchResult represents the result of a batch visibility change operation
type ChangeMessageVisibilityBatchResult struct {
	Successful []BatchResultEntry
	Failed     []BatchResultError
}

// ChangeMessageVisibilityBatch changes visibility timeout for multiple messages in a single operation.
func (m *Manager) ChangeMessageVisibilityBatch(queueName string, entries []ChangeMessageVisibilityBatchRequest) (*ChangeMessageVisibilityBatchResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	queue, exists := m.queues[queueName]
	if !exists {
		return nil, errors.ErrQueueNotFound
	}

	result := &ChangeMessageVisibilityBatchResult{
		Successful: make([]BatchResultEntry, 0),
		Failed:     make([]BatchResultError, 0),
	}

	// Track IDs to detect duplicates
	seenIDs := make(map[string]bool)

	// Build receipt handle to message map for efficient lookup
	receiptHandleMap := make(map[string]*models.Message)
	for _, msg := range queue.Messages {
		if msg.ReceiptHandle != "" {
			receiptHandleMap[msg.ReceiptHandle] = msg
		}
	}

	for _, entry := range entries {
		// Validate entry ID uniqueness
		if seenIDs[entry.ID] {
			result.Failed = append(result.Failed, BatchResultError{
				ID:      entry.ID,
				Code:    "DuplicateEntryId",
				Message: "Duplicate entry ID in batch request",
			})
			continue
		}
		seenIDs[entry.ID] = true

		// Find message by receipt handle
		message, exists := receiptHandleMap[entry.ReceiptHandle]
		if !exists {
			result.Failed = append(result.Failed, BatchResultError{
				ID:      entry.ID,
				Code:    "ReceiptHandleIsInvalid",
				Message: "The receipt handle is invalid or expired",
			})
			continue
		}

		// Update visibility timeout
		message.VisibleAt = time.Now().Add(entry.VisibilityTimeout)

		result.Successful = append(result.Successful, BatchResultEntry{
			ID: entry.ID,
		})
	}

	return result, nil
}

