package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/IBM/sarama"
)

func main() {
	brokersUrl := []string{"localhost:9092"}
	topic := "comments"
	consumer, err := connectConsumer(brokersUrl)
	if err != nil {
		log.Println(err)
		panic(err)
	}

	consume, err := consumer.ConsumePartition(topic, 0, sarama.OffsetOldest)
	if err != nil {
		log.Println(err)
		panic(err)
	}

	fmt.Println("consumer started")

	sigchan := make(chan os.Signal, 1)
	signal.Notify(sigchan, syscall.SIGINT, syscall.SIGTERM)

	msgCount := 0
	doneCh := make(chan struct{})

	go func() {
		for {
			select {
			case err := <-consume.Errors():
				fmt.Println(err)
			case msg := <-consume.Messages():
				msgCount++
				fmt.Printf("Recieved message count: %d | Topic (%s) | Message(%s)\n", msgCount, string(msg.Topic), string(msg.Value))
			case <-sigchan:
				fmt.Println("Interupption detected")
				doneCh <- struct{}{}
			}

		}
	}()
	<-doneCh
	fmt.Println("Processed ", msgCount, " messages")
	if err := consume.Close(); err != nil {
		panic(err)
	}
}

func connectConsumer(brokersUrl []string) (sarama.Consumer, error) {
	config := sarama.NewConfig()
	config.Consumer.Return.Errors = true
	conn, err := sarama.NewConsumer(brokersUrl, config)
	if err != nil {
		return nil, err
	}
	return conn, nil
}
