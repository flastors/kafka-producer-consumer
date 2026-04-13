package main

import (
	"fmt"
	"os"

	"kafka-producer-consumer/cmd/consumer"
	"kafka-producer-consumer/cmd/producer"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Println("usage: go run . [producer|consumer]")
		os.Exit(1)
	}

	mode := os.Args[1]
	switch mode {
	case "producer":
		if err := producer.Run(); err != nil {
			fmt.Fprintf(os.Stderr, "producer failed: %v\n", err)
			os.Exit(1)
		}
	case "consumer":
		if err := consumer.Run(); err != nil {
			fmt.Fprintf(os.Stderr, "consumer failed: %v\n", err)
			os.Exit(1)
		}
	default:
		fmt.Println("unknown mode, use producer or consumer")
		os.Exit(1)
	}
}
