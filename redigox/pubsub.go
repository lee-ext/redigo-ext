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

// PubSubConn uses a dedicated connection for channel and pattern subscriptions.
// It supports one reader and one writer. Close it after they have stopped.
type PubSubConn struct {
	q QueryConn
}

// PubSub uses this connection for subscriptions. Close the PubSubConn when
// done and avoid using q for other operations while the PubSubConn is active.
func (q QueryConn) PubSub() PubSubConn {
	return PubSubConn{q: q}
}

// Close closes or returns the underlying connection.
func (p PubSubConn) Close() { p.q.Close() }

// PubSubEvent is a message, subscription update, or ping response.
type PubSubEvent interface {
	pubSubEvent()
}

// Message is a published message. Pattern is empty for a direct subscription.
type Message struct {
	Channel string
	Pattern string
	Data    []byte
}

// Subscription reports a subscription change and the remaining subscription count.
// Channel holds the channel or pattern, or is empty for a null channel reply.
type Subscription struct {
	Kind    string
	Channel string
	Count   int
}

// Pong is a response to Ping.
type Pong struct{ Data string }

func (Message) pubSubEvent()      {}
func (Subscription) pubSubEvent() {}
func (Pong) pubSubEvent()         {}

// Subscribe requests subscriptions to channels. Read the acknowledgments with Receive.
func (p PubSubConn) Subscribe(channels ...string) error {
	return p.send("SUBSCRIBE", channels)
}

// PSubscribe requests subscriptions to patterns. Read the acknowledgments with Receive.
func (p PubSubConn) PSubscribe(patterns ...string) error {
	return p.send("PSUBSCRIBE", patterns)
}

// Unsubscribe removes the selected channel subscriptions, or all if none are specified.
func (p PubSubConn) Unsubscribe(channels ...string) error {
	return p.send("UNSUBSCRIBE", channels)
}

// PUnsubscribe removes the selected pattern subscriptions, or all if none are specified.
func (p PubSubConn) PUnsubscribe(patterns ...string) error {
	return p.send("PUNSUBSCRIBE", patterns)
}

// Ping sends a ping while subscribed. Read the Pong with Receive.
func (p PubSubConn) Ping(data string) error {
	return p.send("PING", []string{data})
}

func (p PubSubConn) send(command string, channels []string) error {
	args := make([]any, len(channels))
	for i, channel := range channels {
		args[i] = channel
	}
	if err := p.q.Send(command, args...); err != nil {
		return err
	}
	return p.q.Flush()
}

// Receive reads the next event. Canceling an in-flight receive closes the
// underlying socket. Call Close to release the connection or its pool slot.
func (p PubSubConn) Receive(ctx context.Context) (PubSubEvent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.q.c == nil {
		return nil, errNoConn
	}
	reply, err := ReceiveContext(p.q.c, ctx)
	if err != nil {
		return nil, err
	}
	fields, err := Values(reply)
	if err != nil {
		return nil, err
	}
	var kind string
	fields, err = Scan(fields, &kind)
	if err != nil {
		return nil, err
	}
	var event PubSubEvent
	switch kind {
	case "message":
		var message Message
		_, err = Scan(fields, &message.Channel, &message.Data)
		event = message
	case "pmessage":
		var message Message
		_, err = Scan(fields, &message.Pattern, &message.Channel, &message.Data)
		event = message
	case "subscribe", "psubscribe", "unsubscribe", "punsubscribe":
		subscription := Subscription{Kind: kind}
		_, err = Scan(fields, &subscription.Channel, &subscription.Count)
		event = subscription
	case "pong":
		var pong Pong
		_, err = Scan(fields, &pong.Data)
		event = pong
	default:
		return nil, fmt.Errorf("redigox: unknown pubsub event %q", kind)
	}
	if err != nil {
		return nil, err
	}
	return event, nil
}
