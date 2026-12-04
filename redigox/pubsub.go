// Copyright 2012 Gary Burd
//
// Licensed under the Apache License, Version 2.0 (the "License"): you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package redigox

import (
	"context"
	"fmt"
)

// PubSubConn uses a dedicated connection for channel, pattern, and shard subscriptions.
// It supports one reader and one writer. Close it after they have stopped.
type PubSubConn struct {
	c connWithContext
}

// Close closes or returns the underlying connection.
func (p PubSubConn) Close() { closeConn(p.c) }

// PubSubEvent is a published message, subscription confirmation, or ping reply.
// PubSubKind returns the event kind.
type PubSubEvent interface {
	PubSubKind() string
}

// PubSubMsg is a published message. Pattern is empty for a direct subscription.
type PubSubMsg struct {
	Channel string
	Pattern string
	Data    []byte
}

// PubSubKind returns "message".
func (PubSubMsg) PubSubKind() string { return "message" }

// Get converts the message payload to T.
func (m PubSubMsg) Get[T RedisType]() (T, error) {
	return convFunc[T]()(m.Data)
}

// Subscribe reports a subscription change and the remaining subscription count.
// Channel holds the channel or pattern, or is empty for a null channel reply.
type Subscribe struct {
	Action  string
	Channel string
	Count   int
}

// PubSubKind returns the subscription action.
func (s Subscribe) PubSubKind() string { return s.Action }

// PubSubPong is a response to Ping.
type PubSubPong struct{ Data string }

// PubSubKind returns "pong".
func (PubSubPong) PubSubKind() string { return "pong" }

// Subscribe requests subscriptions to channels. Read acknowledgments with Receive.
func (p PubSubConn) Subscribe(channels ...string) error {
	return p.send("SUBSCRIBE", channels)
}

// PSubscribe requests subscriptions to patterns. Read acknowledgments with Receive.
func (p PubSubConn) PSubscribe(patterns ...string) error {
	return p.send("PSUBSCRIBE", patterns)
}

// SSubscribe requests subscriptions to shard channels. Read acknowledgments with Receive.
// In a cluster, each call requires channels in one slot. Subscribe before other
// operations to bind the connection to the node serving that slot.
func (p PubSubConn) SSubscribe(channels ...string) error {
	return p.send("SSUBSCRIBE", channels)
}

// Unsubscribe removes the selected channel subscriptions, or all if none are specified.
func (p PubSubConn) Unsubscribe(channels ...string) error {
	return p.send("UNSUBSCRIBE", channels)
}

// PUnsubscribe removes the selected pattern subscriptions, or all if none are specified.
func (p PubSubConn) PUnsubscribe(patterns ...string) error {
	return p.send("PUNSUBSCRIBE", patterns)
}

// SUnsubscribe removes the selected shard subscriptions, or all if none are specified.
func (p PubSubConn) SUnsubscribe(channels ...string) error {
	return p.send("SUNSUBSCRIBE", channels)
}

// Ping sends a ping while subscribed. Read the PubSubPong with Receive.
func (p PubSubConn) Ping(data string) error {
	return p.send("PING", []string{data})
}

func (p PubSubConn) send(command string, channels []string) error {
	if p.c == nil {
		return errNoConn
	}
	args := make([]any, len(channels))
	for i, channel := range channels {
		args[i] = channel
	}
	if err := p.c.Send(command, args...); err != nil {
		return err
	}
	return p.c.Flush()
}

// Receive reads the next event using the connection's read timeout.
func (p PubSubConn) Receive() (PubSubEvent, error) {
	if p.c == nil {
		return nil, errNoConn
	}
	reply, err := p.c.Receive()
	if err != nil {
		return nil, err
	}
	return decodePubSubEvent(reply)
}

// ReceiveWithContext reads the next event as a PubSubMsg, Subscribe, or PubSubPong.
// Canceling an in-flight receive closes the socket. Call Close to release
// the connection or its pool slot.
func (p PubSubConn) ReceiveWithContext(ctx context.Context) (PubSubEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.c == nil {
		return nil, errNoConn
	}
	reply, err := p.c.ReceiveContext(ctx)
	if err != nil {
		return nil, err
	}
	return decodePubSubEvent(reply)
}

func decodePubSubEvent(reply any) (PubSubEvent, error) {
	fields, err := valuesReply(reply)
	if err != nil {
		return nil, err
	}
	var kind string
	fields, err = scanReply(fields, &kind)
	if err != nil {
		return nil, err
	}
	var event PubSubEvent
	switch kind {
	case "message", "smessage":
		var message PubSubMsg
		_, err = scanReply(fields, &message.Channel, &message.Data)
		event = message
	case "pmessage":
		var message PubSubMsg
		_, err = scanReply(fields, &message.Pattern, &message.Channel, &message.Data)
		event = message
	case "subscribe", "psubscribe", "ssubscribe", "unsubscribe", "punsubscribe", "sunsubscribe":
		subscription := Subscribe{Action: kind}
		_, err = scanReply(fields, &subscription.Channel, &subscription.Count)
		event = subscription
	case "pong":
		var pong PubSubPong
		_, err = scanReply(fields, &pong.Data)
		event = pong
	default:
		return nil, fmt.Errorf("redigox: unknown pubsub event %q", kind)
	}
	if err != nil {
		return nil, err
	}
	return event, nil
}
