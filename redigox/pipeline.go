package redigox

import (
	"errors"
	"fmt"
	"slices"
)

// Pipeline sends a batch of commands on one connection. Each command must
// produce one reply. Use it only inside its Pipe callback.
type Pipeline struct {
	c       Conn
	queued  []pipelineCommand
	pending int
	err     error
}

type pipelineCommand struct {
	name string
	args []any
}

// Pipe runs fn on this connection, which must have no outstanding commands.
// On exit it discards unflushed commands and drains replies already on the wire.
func (c QueryConn) Pipe(fn func(*Pipeline) error) (err error) {
	if c.c == nil {
		return errNoQueryConn
	}
	if err := c.c.Err(); err != nil {
		return err
	}
	p := &Pipeline{c: c.c}
	defer func() {
		if finishErr := p.finish(); err == nil {
			err = finishErr
		}
	}()
	return fn(p)
}

// Send queues a command for the next Flush.
func (p *Pipeline) Send(command string, args ...any) error {
	if err := p.activeErr(); err != nil {
		return err
	}
	p.queued = append(p.queued, pipelineCommand{name: command, args: slices.Clone(args)})
	return nil
}

// Flush sends all queued commands.
func (p *Pipeline) Flush() error {
	if err := p.activeErr(); err != nil {
		return err
	}
	if len(p.queued) == 0 {
		return nil
	}
	for _, cmd := range p.queued {
		if err := p.c.Send(cmd.name, cmd.args...); err != nil {
			p.err = err
			return err
		}
	}
	if err := p.c.Flush(); err != nil {
		p.err = err
		return err
	}
	p.pending += len(p.queued)
	p.queued = nil
	return nil
}

// Receive reads the next flushed reply. The result can be decoded after Pipe
// returns because it no longer needs the connection.
func (p *Pipeline) Receive() Result {
	if err := p.activeErr(); err != nil {
		return receivedResult(nil, err)
	}
	if p.pending == 0 {
		return receivedResult(nil, errors.New("redigox: pipeline has no flushed reply to receive"))
	}
	p.pending--
	reply, err := p.c.Receive()
	if err != nil && p.c.Err() != nil {
		p.err = err
	}
	return receivedResult(reply, err)
}

func (p *Pipeline) activeErr() error {
	if p.c == nil {
		return errors.New("redigox: pipeline is closed")
	}
	return p.err
}

func (p *Pipeline) finish() error {
	conn, queued, pending := p.c, len(p.queued), p.pending
	p.c, p.queued, p.pending = nil, nil, 0
	if p.err != nil {
		_ = conn.Close()
		return p.err
	}
	for range pending {
		if _, err := conn.Receive(); err != nil && conn.Err() != nil {
			_ = conn.Close()
			return err
		}
	}
	if queued != 0 || pending != 0 {
		return fmt.Errorf("redigox: pipeline ended with %d unflushed commands and %d unread replies", queued, pending)
	}
	return nil
}
