// SPDX-FileCopyrightText: 2024 Intel Corporation
// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
//
// SPDX-License-Identifier: Apache-2.0

package logger

import (
	tossilog "github.com/TOSSI-Foundation/Tossi-libs/util/logger"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

var (
	log                *zap.Logger
	AppLog             *zap.SugaredLogger
	InitLog            *zap.SugaredLogger
	CfgLog             *zap.SugaredLogger
	DataRepoLog        *zap.SugaredLogger
	GsmLog             *zap.SugaredLogger
	PfcpLog            *zap.SugaredLogger
	PduSessLog         *zap.SugaredLogger
	CtxLog             *zap.SugaredLogger
	ConsumerLog        *zap.SugaredLogger
	GinLog             *zap.SugaredLogger
	ProducerLog        *zap.SugaredLogger
	UPNodeLog          *zap.SugaredLogger
	FsmLog             *zap.SugaredLogger
	TxnFsmLog          *zap.SugaredLogger
	QosLog             *zap.SugaredLogger
	KafkaLog           *zap.SugaredLogger
	EventExposureLog   *zap.SugaredLogger
	PollConfigLog      *zap.SugaredLogger
	NrfRegistrationLog *zap.SugaredLogger
	atomicLevel        zap.AtomicLevel
)

func init() {
	atomicLevel = zap.NewAtomicLevelAt(zap.InfoLevel)
	// P1: no subscriber identifier in any log line or field (redact_core.go).
	log = tossilog.NewTossiLogger(atomicLevel).WithOptions(zap.WrapCore(NewRedactingCore))

	AppLog = log.Sugar().With("component", "SMF", "category", "App")
	InitLog = log.Sugar().With("component", "SMF", "category", "Init")
	CfgLog = log.Sugar().With("component", "SMF", "category", "CFG")
	DataRepoLog = log.Sugar().With("component", "SMF", "category", "DRepo")
	PfcpLog = log.Sugar().With("component", "SMF", "category", "PFCP")
	PduSessLog = log.Sugar().With("component", "SMF", "category", "PduSess")
	GsmLog = log.Sugar().With("component", "SMF", "category", "GSM")
	CtxLog = log.Sugar().With("component", "SMF", "category", "CTX")
	ConsumerLog = log.Sugar().With("component", "SMF", "category", "Consumer")
	GinLog = log.Sugar().With("component", "SMF", "category", "GIN")
	ProducerLog = log.Sugar().With("component", "SMF", "category", "Producer")
	UPNodeLog = log.Sugar().With("component", "SMF", "category", "UPNode")
	FsmLog = log.Sugar().With("component", "SMF", "category", "Fsm")
	TxnFsmLog = log.Sugar().With("component", "SMF", "category", "TxnFsm")
	QosLog = log.Sugar().With("component", "SMF", "category", "QosFsm")
	KafkaLog = log.Sugar().With("component", "SMF", "category", "Kafka")
	PollConfigLog = log.Sugar().With("component", "SMF", "category", "PollConfig")
	NrfRegistrationLog = log.Sugar().With("component", "SMF", "category", "NrfRegistration")
	EventExposureLog = log.Sugar().With("component", "SMF", "category", "EventExposure")
}

// SetLogLevel: set the log level (panic|fatal|error|warn|info|debug)
func SetLogLevel(level zapcore.Level) {
	InitLog.Infow("Log level set", "level", level)
	atomicLevel.SetLevel(level)
}
