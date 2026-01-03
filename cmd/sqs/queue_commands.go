package main

import (
	"fmt"
	"strconv"
	"time"

	"go.sqs/internal/queue"
)

// handleCreateQueue creates a new queue with the specified attributes.
func handleCreateQueue(m *queue.Manager, args []string) error {
	if len(args) < 3 {
		return fmt.Errorf("usage: create-queue <name> <visibility-timeout-seconds> <max-receive-count>")
	}

	name := args[0]
	visibilityTimeoutSec, err := strconv.Atoi(args[1])
	if err != nil {
		return fmt.Errorf("invalid visibility-timeout: %v", err)
	}

	maxReceiveCount, err := strconv.Atoi(args[2])
	if err != nil {
		return fmt.Errorf("invalid max-receive-count: %v", err)
	}

	visibilityTimeout := time.Duration(visibilityTimeoutSec) * time.Second

	if err := m.CreateQueue(name, visibilityTimeout, maxReceiveCount); err != nil {
		return err
	}

	fmt.Printf("Queue created: %s\n", name)
	return nil
}

// handleDeleteQueue deletes a queue and all its messages.
func handleDeleteQueue(m *queue.Manager, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: delete-queue <name>")
	}

	name := args[0]
	if err := m.DeleteQueue(name); err != nil {
		return err
	}

	fmt.Printf("Queue deleted: %s\n", name)
	return nil
}

// handleListQueues lists all existing queue names.
func handleListQueues(m *queue.Manager) error {
	queues := m.ListQueues()
	if len(queues) == 0 {
		fmt.Println("No queues found")
		return nil
	}

	fmt.Println("Queues:")
	for _, name := range queues {
		fmt.Printf("  - %s\n", name)
	}
	return nil
}

// handleGetQueueAttributes retrieves and displays queue attributes.
func handleGetQueueAttributes(m *queue.Manager, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: get-queue-attributes <name>")
	}

	name := args[0]
	attrs, err := m.GetQueueAttributes(name)
	if err != nil {
		return err
	}

	fmt.Printf("Queue: %s\n", name)
	fmt.Printf("  VisibilityTimeout: %v\n", attrs.VisibilityTimeout)
	fmt.Printf("  MaxReceiveCount: %d\n", attrs.MaxReceiveCount)
	fmt.Printf("  ApproximateNumberOfMessages: %d\n", attrs.ApproximateNumberOfMessages)
	fmt.Printf("  ApproximateNumberOfMessagesNotVisible: %d\n", attrs.ApproximateNumberOfMessagesNotVisible)
	fmt.Printf("  DeadLetterQueueName: %s\n", attrs.DeadLetterQueueName)
	return nil
}

// handleGetQueueURL retrieves and displays the queue URL.
func handleGetQueueURL(m *queue.Manager, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: get-queue-url <name>")
	}

	name := args[0]
	url, err := m.GetQueueURL(name)
	if err != nil {
		return err
	}

	fmt.Println(url)
	return nil
}

// handleSetQueueAttributes updates mutable queue attributes.
func handleSetQueueAttributes(m *queue.Manager, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: set-queue-attributes <name> [visibility-timeout-seconds] [max-receive-count]")
	}

	name := args[0]
	var visibilityTimeout *time.Duration
	var maxReceiveCount *int

	if len(args) >= 2 && args[1] != "" {
		sec, err := strconv.Atoi(args[1])
		if err != nil {
			return fmt.Errorf("invalid visibility-timeout: %v", err)
		}
		vt := time.Duration(sec) * time.Second
		visibilityTimeout = &vt
	}

	if len(args) >= 3 && args[2] != "" {
		mrc, err := strconv.Atoi(args[2])
		if err != nil {
			return fmt.Errorf("invalid max-receive-count: %v", err)
		}
		maxReceiveCount = &mrc
	}

	if err := m.SetQueueAttributes(name, visibilityTimeout, maxReceiveCount); err != nil {
		return err
	}

	fmt.Printf("Queue attributes updated: %s\n", name)
	return nil
}

// handlePurgeQueue removes all messages from a queue.
func handlePurgeQueue(m *queue.Manager, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: purge-queue <name>")
	}

	name := args[0]
	if err := m.PurgeQueue(name); err != nil {
		return err
	}

	fmt.Printf("Queue purged: %s\n", name)
	return nil
}

// handleListQueueTags lists all tags associated with a queue.
func handleListQueueTags(m *queue.Manager, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: list-queue-tags <name>")
	}

	name := args[0]
	tags, err := m.ListQueueTags(name)
	if err != nil {
		return err
	}

	if len(tags) == 0 {
		fmt.Println("No tags found")
		return nil
	}

	fmt.Println("Tags:")
	for k, v := range tags {
		fmt.Printf("  %s = %s\n", k, v)
	}
	return nil
}

// handleListDeadLetterSourceQueues lists queues that have messages in their DLQ.
func handleListDeadLetterSourceQueues(m *queue.Manager, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: list-dead-letter-source-queues <name>")
	}

	name := args[0]
	queues, err := m.ListDeadLetterSourceQueues(name)
	if err != nil {
		return err
	}

	if len(queues) == 0 {
		fmt.Println("No source queues found")
		return nil
	}

	fmt.Println("Source queues:")
	for _, q := range queues {
		fmt.Printf("  - %s\n", q)
	}
	return nil
}

// handleListMessageMoveTasks lists message move tasks (stub implementation).
func handleListMessageMoveTasks(m *queue.Manager, args []string) error {
	if len(args) < 1 {
		return fmt.Errorf("usage: list-message-move-tasks <name>")
	}

	name := args[0]
	tasks, err := m.ListMessageMoveTasks(name)
	if err != nil {
		return err
	}

	if len(tasks) == 0 {
		fmt.Println("No message move tasks found")
		return nil
	}

	fmt.Println("Message move tasks:")
	for _, task := range tasks {
		fmt.Printf("  TaskID: %s, Status: %s\n", task.TaskID, task.Status)
	}
	return nil
}
