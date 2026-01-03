package main

import (
	"fmt"
	"strconv"
	"time"

	"go.sqs/internal/queue"
)

// handleSendMessage sends a single message to a queue.
func handleSendMessage(m *queue.Manager, args []string) error {
	if len(args) < 2 {
		return fmt.Errorf("usage: send-message <queue-name> <body>")
	}

	queueName := args[0]
	body := []byte(args[1])

	msg, err := m.SendMessage(queueName, body)
	if err != nil {
		return err
	}

	fmt.Printf("Message sent. ID: %s\n", msg.ID)
	return nil
}

// handleReceiveMessage receives messages from a queue.
func handleReceiveMessage(m *queue.Manager, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: receive-message <queue-name> [max-messages]")
	}

	queueName := args[0]
	maxMessages := 1

	if len(args) >= 2 {
		var err error
		maxMessages, err = strconv.Atoi(args[1])
		if err != nil {
			return fmt.Errorf("invalid max-messages: %v", err)
		}
	}

	messages, err := m.ReceiveMessage(queueName, maxMessages)
	if err != nil {
		return err
	}

	if len(messages) == 0 {
		fmt.Println("No messages available")
		return nil
	}

	fmt.Printf("Received %d message(s):\n", len(messages))
	for _, msg := range messages {
		fmt.Printf("  MessageID: %s\n", msg.ID)
		fmt.Printf("  Body: %s\n", string(msg.Body))
		fmt.Printf("  ReceiptHandle: %s\n", msg.ReceiptHandle)
		fmt.Printf("  ReceiveCount: %d\n", msg.ReceiveCount)
		fmt.Println()
	}
	return nil
}

// handleDeleteMessage deletes a message from a queue using its receipt handle.
func handleDeleteMessage(m *queue.Manager, args []string) error {
	if len(args) < 2 {
		return fmt.Errorf("usage: delete-message <queue-name> <receipt-handle>")
	}

	queueName := args[0]
	receiptHandle := args[1]

	if err := m.DeleteMessage(queueName, receiptHandle); err != nil {
		return err
	}

	fmt.Println("Message deleted")
	return nil
}

// handleChangeMessageVisibility changes the visibility timeout for a message.
func handleChangeMessageVisibility(m *queue.Manager, args []string) error {
	if len(args) < 3 {
		return fmt.Errorf("usage: change-message-visibility <queue-name> <receipt-handle> <visibility-timeout-seconds>")
	}

	queueName := args[0]
	receiptHandle := args[1]
	timeoutSec, err := strconv.Atoi(args[2])
	if err != nil {
		return fmt.Errorf("invalid visibility-timeout: %v", err)
	}

	visibilityTimeout := time.Duration(timeoutSec) * time.Second

	if err := m.ChangeMessageVisibility(queueName, receiptHandle, visibilityTimeout); err != nil {
		return err
	}

	fmt.Println("Message visibility changed")
	return nil
}
