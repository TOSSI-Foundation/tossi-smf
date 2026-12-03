// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
// SPDX-FileCopyrightText: 2026 coRAN LABS Private Limited
// SPDX-FileCopyrightText: 2026 TOSSI Foundation
//
// SPDX-License-Identifier: Apache-2.0

package udp

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/TOSSI-Foundation/tossi-smf/context"
	"github.com/TOSSI-Foundation/tossi-smf/logger"
	"github.com/TOSSI-Foundation/tossi-smf/metrics"
	"github.com/wmnsk/go-pfcp/message"
)

const PFCP_MAX_UDP_LEN = 2048

type ConsumerTable struct {
	m sync.Map // map[string]TxTable
}

type PfcpEventData struct {
	ErrHandler func(message.Message, error)
	LSEID      uint64
}

type PfcpServer struct {
	Addr *net.UDPAddr
	Conn *net.UDPConn
	// Consumer Table
	// Map Consumer IP to its tx table
	ConsumerTable ConsumerTable
	// Done is closed once the background read loop started by Run for this server has returned.
	// Closing Conn ends the loop, but that happens on another goroutine; callers that need the loop
	// to have actually exited (mainly tests restarting the server between iterations) should wait on
	// this rather than assuming Conn.Close returning means the loop is gone.
	Done chan struct{}
}

var Server *PfcpServer

var ServerStartTime time.Time

var serverMu sync.RWMutex

func GetServer() *PfcpServer {
	serverMu.RLock()
	defer serverMu.RUnlock()
	return Server
}

func SetServer(server *PfcpServer) {
	serverMu.Lock()
	defer serverMu.Unlock()
	Server = server
}

func GetServerStartTime() time.Time {
	serverMu.RLock()
	defer serverMu.RUnlock()
	return ServerStartTime
}

func SetServerStartTime(startTime time.Time) {
	serverMu.Lock()
	defer serverMu.Unlock()
	ServerStartTime = startTime
}

func (t *ConsumerTable) Load(consumerAddr string) (*TxTable, bool) {
	txTable, ok := t.m.Load(consumerAddr)
	if ok {
		return txTable.(*TxTable), ok
	}
	return nil, false
}

func (t *ConsumerTable) Store(consumerAddr string, txTable *TxTable) {
	t.m.Store(consumerAddr, txTable)
}

func Run(Dispatch func(*Message)) {
	addr := &net.UDPAddr{
		IP:   net.ParseIP(context.SMF_Self().CPNodeID.ResolveNodeIdToIp().String()),
		Port: context.SMF_Self().PFCPPort,
	}
	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		logger.PfcpLog.Errorw("Failed to listen", "addr", addr.String(), "error", err)
		return
	}
	server := &PfcpServer{
		Addr: addr,
		Conn: conn,
		Done: make(chan struct{}),
	}
	SetServer(server)
	logger.PfcpLog.Infow("PFCP server listening", "addr", addr.String())

	go func() {
		// Bound to this call's own server/conn rather than re-fetching the (mutable) global on every
		// iteration: otherwise a later Run() call (e.g. a test restarting the server) rebinds the
		// global and this stale goroutine starts reading the new conn too, racing the new reader for
		// the same packets. A closed conn also ends the loop instead of spinning forever on it.
		defer close(server.Done)
		for {
			remoteAddr, pfcpMessage, eventData, err := readPfcpMessage(server)
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					logger.PfcpLog.Infow("PFCP connection closed: read loop stopped")
					return
				}
				if err.Error() == "Receive resend PFCP request" {
					logger.PfcpLog.Infow("Run", "error", err)
				} else {
					logger.PfcpLog.Warnw("Reading a PFCP message failed", "error", err)
				}
				continue
			}
			msg := NewMessage(remoteAddr, pfcpMessage, eventData)
			go Dispatch(&msg)
		}
	}()

	SetServerStartTime(time.Now())
}

func WaitForServer() error {
	timeout := 10 * time.Second
	t0 := time.Now()
	for {
		if time.Since(t0) > timeout {
			return fmt.Errorf("timeout waiting for PFCP server to start")
		}
		server := GetServer()
		if server != nil && server.Conn != nil {
			return nil
		}
		logger.PfcpLog.Infow("Waiting for the PFCP server to start")
		time.Sleep(1 * time.Second)
	}
}

func SendPfcp(msg message.Message, addr *net.UDPAddr, eventData interface{}) error {
	server := GetServer()
	if server == nil {
		return fmt.Errorf("PFCP server is not initialized")
	}
	if server.Conn == nil {
		return fmt.Errorf("PFCP server is not listening")
	}

	buf := make([]byte, msg.MarshalLen())
	err := msg.MarshalTo(buf)
	if err != nil {
		return err
	}

	tx := NewTransaction(msg, buf, server.Conn, addr, eventData)
	err = PutTransaction(tx)
	if err != nil {
		logger.PfcpLog.Errorw("Failed to send PFCP message", "error", err)
		metrics.IncrementN4MsgStats(context.SMF_Self().NfInstanceID, msg.MessageTypeName(), "Out", "Failure", err.Error())
		return err
	}
	go startTxLifeCycle(tx)
	metrics.IncrementN4MsgStats(context.SMF_Self().NfInstanceID, msg.MessageTypeName(), "Out", "Success", "")
	return nil
}

func readPfcpMessage(server *PfcpServer) (*net.UDPAddr, message.Message, interface{}, error) {
	if server == nil {
		return nil, nil, nil, fmt.Errorf("PFCP server is not initialized")
	}
	if server.Conn == nil {
		return nil, nil, nil, fmt.Errorf("PFCP server is not listening")
	}

	buf := make([]byte, PFCP_MAX_UDP_LEN)
	n, addr, err := server.Conn.ReadFromUDP(buf)
	if err != nil {
		return addr, nil, nil, err
	}

	msg, err := message.Parse(buf[:n])
	if err != nil {
		logger.PfcpLog.Errorw("Error parsing PFCP message", "error", err)
		return addr, nil, nil, err
	}

	var eventData interface{}
	if IsRequest(msg) {
		// Todo: Implement SendingResponse type of reliable delivery
		tx, err := findTransaction(server, msg, addr)
		if err != nil {
			return addr, msg, nil, err
		} else if tx != nil {
			// err == nil && tx != nil => Resend Request
			err = fmt.Errorf("receive resend PFCP request")
			tx.EventChannel <- ReceiveResendRequest
			return addr, msg, nil, err
		} else {
			// err == nil && tx == nil => New Request
			return addr, msg, nil, nil
		}
	} else if IsResponse(msg) {
		tx, err := findTransaction(server, msg, server.Addr)
		if err != nil {
			return addr, msg, nil, err
		}
		eventData = tx.EventData
		tx.EventChannel <- ReceiveValidResponse
	}

	return addr, msg, eventData, nil
}

func findTransaction(server *PfcpServer, msg message.Message, addr *net.UDPAddr) (*Transaction, error) {
	var tx *Transaction
	consumerAddr := addr.String()

	if server == nil {
		return nil, fmt.Errorf("PFCP server is not initialized")
	}

	if IsResponse(msg) {
		if _, exist := server.ConsumerTable.Load(consumerAddr); !exist {
			return nil, fmt.Errorf("txTable not found")
		}

		txTable, _ := server.ConsumerTable.Load(consumerAddr)
		seqNum := msg.Sequence()

		if _, exist := txTable.Load(seqNum); !exist {
			return nil, fmt.Errorf("sequence number [%d] not found", seqNum)
		}

		tx, _ = txTable.Load(seqNum)
	} else if IsRequest(msg) {
		if _, exist := server.ConsumerTable.Load(consumerAddr); !exist {
			return nil, nil
		}
		txTable, _ := server.ConsumerTable.Load(consumerAddr)
		seqNum := msg.Sequence()
		if _, exist := txTable.Load(seqNum); !exist {
			return nil, nil
		}
		tx, _ = txTable.Load(seqNum)
	}
	return tx, nil
}

func PutTransaction(tx *Transaction) error {
	server := GetServer()
	consumerAddr := tx.ConsumerAddr
	if server == nil {
		return fmt.Errorf("PFCP server is not initialized")
	}
	if _, exist := server.ConsumerTable.Load(consumerAddr); !exist {
		server.ConsumerTable.Store(consumerAddr, &TxTable{})
	}
	txTable, _ := server.ConsumerTable.Load(consumerAddr)
	if _, exist := txTable.Load(tx.SequenceNumber); !exist {
		txTable.Store(tx.SequenceNumber, tx)
	} else {
		return fmt.Errorf("insert tx error: duplicate sequence number %d", tx.SequenceNumber)
	}
	return nil
}

func startTxLifeCycle(tx *Transaction) {
	sendErr := tx.Start()

	err := removeTransaction(tx)
	if err != nil {
		logger.PfcpLog.Warnw("Start tx life cycle failed", "error", err)
	}

	if sendErr != nil && tx.EventData != nil {
		if eventData, ok := tx.EventData.(PfcpEventData); ok {
			if errHandler := eventData.ErrHandler; errHandler != nil {
				msg, err := message.Parse(tx.SendMsg)
				if err != nil {
					logger.PfcpLog.Warnw("A PFCP message could not be parsed", "error", err)
					return
				}
				errHandler(msg, sendErr)
			}
		}
	}
}

func removeTransaction(tx *Transaction) error {
	server := GetServer()
	if server == nil {
		return fmt.Errorf("PFCP server is not initialized")
	}
	consumerAddr := tx.ConsumerAddr
	txTable, _ := server.ConsumerTable.Load(consumerAddr)

	if txTmp, exist := txTable.Load(tx.SequenceNumber); exist {
		tx = txTmp
		switch tx.TxType {
		case SendingRequest:
			logger.PfcpLog.Debugw("Remove Request Transaction", "sequence_number", tx.SequenceNumber)
		case SendingResponse:
			logger.PfcpLog.Debugw("Remove Response Transaction", "sequence_number", tx.SequenceNumber)
		default:
			logger.PfcpLog.Debugw("Remove Transaction", "sequence_number", tx.SequenceNumber)
		}

		txTable.Delete(tx.SequenceNumber)
	} else {
		return fmt.Errorf("remove tx error: transaction [%d] doesn't exist", tx.SequenceNumber)
	}
	return nil
}
