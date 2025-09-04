package main

import (
	"encoding/json"
	"fmt"
	"log"

	"github.com/IBM/sarama"
	"github.com/gin-gonic/gin"
)

type Comment struct {
	Text string `form:"text" json:"text"`
}

func main() {
	app := gin.Default()

	api := app.Group("/api/v1")

	api.POST("/comments", createComment)

	app.Run(":3000")

}

func ConnectProducer(brokersUrl []string) (sarama.SyncProducer, error) {
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 5

	conn, err := sarama.NewSyncProducer(brokersUrl, config)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

func PushCommentToQueue(topic string, message []byte) error {
	brokersUrl := []string{"localhost:9092"}
	producer, err := ConnectProducer(brokersUrl)
	if err != nil {
		return err
	}
	log.Println("-------------------- kafka connected successfully -------------------")
	defer producer.Close()
	msg := &sarama.ProducerMessage{
		Topic: topic,
		Value: sarama.StringEncoder(message),
	}

	partition, offset, err := producer.SendMessage(msg)
	if err != nil {
		return err
	}
	fmt.Printf("Message is stored in topis(%s)/partition(%d)/offset(%d)\n", topic, partition, offset)
	return nil
}

func createComment(c *gin.Context) {
	cmt := new(Comment)
	if err := c.ShouldBindBodyWithJSON(cmt); err != nil {
		log.Println(err)
		c.JSON(400, gin.H{"success": false, "message": err})
		return
	}

	cmtInBytes, err := json.Marshal(cmt)
	if err != nil {
		log.Println(err)
		c.JSON(400, gin.H{"success": false, "message": err})
		return
	}
	PushCommentToQueue("comments", cmtInBytes)

	c.JSON(200, gin.H{
		"success": true,
		"message": "Comment pushed successfully",
		"comment": cmt,
	})
}
