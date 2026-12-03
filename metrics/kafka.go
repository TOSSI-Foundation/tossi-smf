// SPDX-FileCopyrightText: 2022-present Intel Corporation
// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package metrics

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	mi "github.com/TOSSI-Foundation/Tossi-libs/util/metricinfo"
	"github.com/TOSSI-Foundation/tossi-smf/factory"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
	"github.com/segmentio/kafka-go"
)

type Writer struct {
	kafkaWriter *kafka.Writer
}

var StatWriter Writer

func InitialiseKafkaStream(config *factory.Configuration) error {
	if !*config.KafkaInfo.EnableKafka {
		logger.KafkaLog.Warnw("Kafka is disabled")
		return nil
	}

	brokerUrl := "kafka:9092"
	topicName := "tossi-data-source-smf"

	if config.KafkaInfo.BrokerUri != "" && config.KafkaInfo.BrokerPort != 0 {
		brokerUrl = fmt.Sprintf("%s:%d", config.KafkaInfo.BrokerUri, config.KafkaInfo.BrokerPort)
	}

	logger.KafkaLog.Debugw("Initialise kafka broker url", "broker_url", brokerUrl)

	if config.KafkaInfo.Topic != "" {
		topicName = config.KafkaInfo.Topic
	}

	logger.KafkaLog.Debugw("Initialise kafka Topic", "topic_name", topicName)

	producer := kafka.Writer{
		Addr:                   kafka.TCP(brokerUrl),
		Topic:                  topicName,
		AllowAutoTopicCreation: true,
		Balancer:               &kafka.LeastBytes{},
		BatchTimeout:           10 * time.Millisecond,
		// Async keeps metric publishing off the request goroutine. Without it
		// WriteMessages blocks the caller until the batch flushes (up to
		// BatchTimeout), and PublishPduSessEvent is called inline from
		// SMContext state changes — so every PDU-session transaction would pay
		// a synchronous Kafka round trip. Metrics must never pace signalling.
		Async: true,
		// With Async, WriteMessages returns before the send completes, so
		// delivery failures are not reported via its return value (it can
		// still return pre-enqueue errors, e.g. a closed writer); they
		// surface here instead.
		Completion: func(msgs []kafka.Message, err error) {
			if err != nil {
				logger.KafkaLog.Errorw("Kafka async delivery error for message(s)", "msgs_count", len(msgs), "error", err)
			}
		},
	}

	StatWriter = Writer{
		kafkaWriter: &producer,
	}

	logger.KafkaLog.Debugw("Initialising kafka stream with url", "broker_url", brokerUrl, "topic_name", topicName)
	return nil
}

func GetWriter() Writer {
	return StatWriter
}

func (writer Writer) SendMessage(message []byte) error {
	if !*factory.SmfConfig.Configuration.KafkaInfo.EnableKafka {
		return nil
	}
	if writer.kafkaWriter == nil {
		return fmt.Errorf("kafka writer not initialized")
	}
	msg := kafka.Message{Value: message}
	if err := writer.kafkaWriter.WriteMessages(context.Background(), msg); err != nil {
		logger.KafkaLog.Errorw("Kafka send message write failed", "error", err)
		return err
	}
	return nil
}

func (writer Writer) PublishPduSessEvent(ctxt mi.CoreSubscriber, op mi.SubscriberOp) error {
	smKafkaEvt := mi.MetricEvent{
		EventType:      mi.CSubscriberEvt,
		SubscriberData: mi.CoreSubscriberData{Subscriber: ctxt, Operation: op},
	}
	if msg, err := json.Marshal(smKafkaEvt); err != nil {
		logger.KafkaLog.Errorw("Publishing pdu sess event marshal failed", "error", err)
		return err
	} else {
		logger.KafkaLog.Debugw("Publishing pdu sess event", "message", string(msg))
		err := StatWriter.SendMessage(msg)
		if err != nil {
			logger.KafkaLog.Errorw("Publishing pdu sess event failed", "error", err)
		}
	}
	return nil
}

func (writer Writer) PublishNfStatusEvent(msgEvent mi.MetricEvent) error {
	if msg, err := json.Marshal(msgEvent); err != nil {
		logger.KafkaLog.Errorw("Publishing nf status marshal failed", "error", err)
		return err
	} else {
		logger.KafkaLog.Debugw("Publishing nf status event", "message", string(msg))
		if err := StatWriter.SendMessage(msg); err != nil {
			logger.KafkaLog.Errorw("Publishing nf status event failed", "error", err)
		}
	}
	return nil
}
