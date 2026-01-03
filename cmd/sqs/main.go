package main

import (
	"fmt"
	"log"
	"os"

	"go.sqs/internal/queue"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	manager := queue.NewManager()
	command := os.Args[1]

	var err error
	switch command {
	// Queue lifecycle commands
	case "create-queue":
		err = handleCreateQueue(manager, os.Args[2:])
	case "delete-queue":
		err = handleDeleteQueue(manager, os.Args[2:])
	case "list-queues":
		err = handleListQueues(manager)
	case "get-queue-attributes":
		err = handleGetQueueAttributes(manager, os.Args[2:])
	case "get-queue-url":
		err = handleGetQueueURL(manager, os.Args[2:])
	case "set-queue-attributes":
		err = handleSetQueueAttributes(manager, os.Args[2:])
	case "purge-queue":
		err = handlePurgeQueue(manager, os.Args[2:])
	case "list-queue-tags":
		err = handleListQueueTags(manager, os.Args[2:])
	case "list-dead-letter-source-queues":
		err = handleListDeadLetterSourceQueues(manager, os.Args[2:])
	case "list-message-move-tasks":
		err = handleListMessageMoveTasks(manager, os.Args[2:])
	// Message lifecycle commands
	case "send-message":
		err = handleSendMessage(manager, os.Args[2:])
	case "receive-message":
		err = handleReceiveMessage(manager, os.Args[2:])
	case "delete-message":
		err = handleDeleteMessage(manager, os.Args[2:])
	case "change-message-visibility":
		err = handleChangeMessageVisibility(manager, os.Args[2:])
	// Batch operations
	case "send-message-batch":
		err = handleSendMessageBatch(manager, os.Args[2:])
	case "delete-message-batch":
		err = handleDeleteMessageBatch(manager, os.Args[2:])
	case "change-message-visibility-batch":
		err = handleChangeMessageVisibilityBatch(manager, os.Args[2:])
	default:
		fmt.Printf("Unknown command: %s\n", command)
		printUsage()
		os.Exit(1)
	}

	if err != nil {
		log.Fatalf("Error: %v", err)
	}
}

func printUsage() {
	fmt.Println("Local SQS-Compatible Queue")
	fmt.Println("Usage: sqs <command> [args...]")
	fmt.Println("\nQueue Lifecycle Commands:")
	fmt.Println("  create-queue <name> <visibility-timeout-seconds> <max-receive-count>")
	fmt.Println("  delete-queue <name>")
	fmt.Println("  list-queues")
	fmt.Println("  get-queue-attributes <name>")
	fmt.Println("  get-queue-url <name>")
	fmt.Println("  set-queue-attributes <name> [visibility-timeout-seconds] [max-receive-count]")
	fmt.Println("  purge-queue <name>")
	fmt.Println("  list-queue-tags <name>")
	fmt.Println("  list-dead-letter-source-queues <name>")
	fmt.Println("  list-message-move-tasks <name>")
	fmt.Println("\nMessage Lifecycle Commands:")
	fmt.Println("  send-message <queue-name> <body>")
	fmt.Println("  receive-message <queue-name> [max-messages]")
	fmt.Println("  delete-message <queue-name> <receipt-handle>")
	fmt.Println("  change-message-visibility <queue-name> <receipt-handle> <visibility-timeout-seconds>")
	fmt.Println("\nBatch Operations:")
	fmt.Println("  send-message-batch <queue-name> <entry-id1:body1> [entry-id2:body2] ...")
	fmt.Println("  delete-message-batch <queue-name> <entry-id1:receipt-handle1> [entry-id2:receipt-handle2] ...")
	fmt.Println("  change-message-visibility-batch <queue-name> <entry-id1:receipt-handle1:timeout1> [entry-id2:receipt-handle2:timeout2] ...")
}
