package queue

import (
	"time"

	"go.sqs/internal/errors"
	"go.sqs/internal/models"
)

// SendMessage adds a message to the queue.
// The message becomes immediately visible.
func (m *Manager) SendMessage(queueName string, body []byte) (*models.Message, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	queue, exists := m.queues[queueName]
	if !exists {
		return nil, errors.ErrQueueNotFound
	}

	message := &models.Message{
		ID:            generateID(),
		Body:          body,
		ReceiveCount:  0,
		VisibleAt:     time.Now(), // Immediately visible
		ReceiptHandle: "",          // No receipt handle until received
	}

	queue.Messages[message.ID] = message

	return message, nil
}

// ReceiveMessage retrieves messages from the queue.
// Returns up to maxMessages messages that are currently visible.
func (m *Manager) ReceiveMessage(queueName string, maxMessages int) ([]*models.Message, error) {
	if maxMessages <= 0 {
		maxMessages = 1
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	queue, exists := m.queues[queueName]
	if !exists {
		return nil, errors.ErrQueueNotFound
	}

	now := time.Now()
	var messages []*models.Message

	for _, msg := range queue.Messages {
		if len(messages) >= maxMessages {
			break
		}

		// Only messages with VisibleAt <= now are eligible
		if !msg.IsVisible(now) {
			continue
		}

		// Check if message should go to DLQ
		if msg.ReceiveCount >= queue.MaxReceiveCount {
			// Move to DLQ
			queue.DeadLetterQueue[msg.ID] = msg
			delete(queue.Messages, msg.ID)
			continue
		}

		// Make message invisible
		msg.VisibleAt = now.Add(queue.VisibilityTimeout)
		msg.ReceiveCount++
		msg.ReceiptHandle = generateReceiptHandle()

		messages = append(messages, msg)
	}

	return messages, nil
}

// DeleteMessage permanently deletes a message from the queue.
// The receipt handle must match the most recent receive.
func (m *Manager) DeleteMessage(queueName string, receiptHandle string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	queue, exists := m.queues[queueName]
	if !exists {
		return errors.ErrQueueNotFound
	}

	// Find message by receipt handle
	var messageToDelete *models.Message
	for _, msg := range queue.Messages {
		if msg.ReceiptHandle == receiptHandle {
			messageToDelete = msg
			break
		}
	}

	if messageToDelete == nil {
		return errors.ErrInvalidReceiptHandle
	}

	// Delete the message
	delete(queue.Messages, messageToDelete.ID)

	return nil
}

// ChangeMessageVisibility updates the visibility timeout for a message.
// Does NOT reset ReceiveCount or generate a new receipt handle.
func (m *Manager) ChangeMessageVisibility(queueName string, receiptHandle string, visibilityTimeout time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	queue, exists := m.queues[queueName]
	if !exists {
		return errors.ErrQueueNotFound
	}

	// Find message by receipt handle
	var message *models.Message
	for _, msg := range queue.Messages {
		if msg.ReceiptHandle == receiptHandle {
			message = msg
			break
		}
	}

	if message == nil {
		return errors.ErrInvalidReceiptHandle
	}

	// Update visibility timeout
	message.VisibleAt = time.Now().Add(visibilityTimeout)

	return nil
}

