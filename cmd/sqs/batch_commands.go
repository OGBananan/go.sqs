package main

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"go.sqs/internal/queue"
)

// handleSendMessageBatch sends multiple messages to a queue in a single operation.
func handleSendMessageBatch(m *queue.Manager, args []string) error {
	if len(args) < 2 {
		return fmt.Errorf("usage: send-message-batch <queue-name> <entry-id1:body1> [entry-id2:body2] ...")
	}

	queueName := args[0]
	entries := make([]queue.SendMessageBatchRequest, 0)

	for i := 1; i < len(args); i++ {
		parts := strings.SplitN(args[i], ":", 2)
		if len(parts) != 2 {
			return fmt.Errorf("invalid entry format: %s (expected entry-id:body)", args[i])
		}
		entries = append(entries, queue.SendMessageBatchRequest{
			ID:   parts[0],
			Body: []byte(parts[1]),
		})
	}

	result, err := m.SendMessageBatch(queueName, entries)
	if err != nil {
		return err
	}

	fmt.Printf("Batch send completed. Successful: %d, Failed: %d\n", len(result.Successful), len(result.Failed))
	for _, entry := range result.Successful {
		fmt.Printf("  ✓ %s -> MessageID: %s\n", entry.ID, entry.MessageID)
	}
	for _, entry := range result.Failed {
		fmt.Printf("  ✗ %s -> %s: %s\n", entry.ID, entry.Code, entry.Message)
	}
	return nil
}

// handleDeleteMessageBatch deletes multiple messages from a queue in a single operation.
func handleDeleteMessageBatch(m *queue.Manager, args []string) error {
	if len(args) < 2 {
		return fmt.Errorf("usage: delete-message-batch <queue-name> <entry-id1:receipt-handle1> [entry-id2:receipt-handle2] ...")
	}

	queueName := args[0]
	entries := make([]queue.DeleteMessageBatchRequest, 0)

	for i := 1; i < len(args); i++ {
		parts := strings.SplitN(args[i], ":", 2)
		if len(parts) != 2 {
			return fmt.Errorf("invalid entry format: %s (expected entry-id:receipt-handle)", args[i])
		}
		entries = append(entries, queue.DeleteMessageBatchRequest{
			ID:            parts[0],
			ReceiptHandle: parts[1],
		})
	}

	result, err := m.DeleteMessageBatch(queueName, entries)
	if err != nil {
		return err
	}

	fmt.Printf("Batch delete completed. Successful: %d, Failed: %d\n", len(result.Successful), len(result.Failed))
	for _, entry := range result.Successful {
		fmt.Printf("  ✓ %s\n", entry.ID)
	}
	for _, entry := range result.Failed {
		fmt.Printf("  ✗ %s -> %s: %s\n", entry.ID, entry.Code, entry.Message)
	}
	return nil
}

// handleChangeMessageVisibilityBatch changes visibility timeout for multiple messages in a single operation.
func handleChangeMessageVisibilityBatch(m *queue.Manager, args []string) error {
	if len(args) < 2 {
		return fmt.Errorf("usage: change-message-visibility-batch <queue-name> <entry-id1:receipt-handle1:timeout1> [entry-id2:receipt-handle2:timeout2] ...")
	}

	queueName := args[0]
	entries := make([]queue.ChangeMessageVisibilityBatchRequest, 0)

	for i := 1; i < len(args); i++ {
		parts := strings.Split(args[i], ":")
		if len(parts) != 3 {
			return fmt.Errorf("invalid entry format: %s (expected entry-id:receipt-handle:timeout-seconds)", args[i])
		}
		timeoutSec, err := strconv.Atoi(parts[2])
		if err != nil {
			return fmt.Errorf("invalid timeout for entry %s: %v", parts[0], err)
		}
		entries = append(entries, queue.ChangeMessageVisibilityBatchRequest{
			ID:                parts[0],
			ReceiptHandle:     parts[1],
			VisibilityTimeout: time.Duration(timeoutSec) * time.Second,
		})
	}

	result, err := m.ChangeMessageVisibilityBatch(queueName, entries)
	if err != nil {
		return err
	}

	fmt.Printf("Batch visibility change completed. Successful: %d, Failed: %d\n", len(result.Successful), len(result.Failed))
	for _, entry := range result.Successful {
		fmt.Printf("  ✓ %s\n", entry.ID)
	}
	for _, entry := range result.Failed {
		fmt.Printf("  ✗ %s -> %s: %s\n", entry.ID, entry.Code, entry.Message)
	}
	return nil
}
