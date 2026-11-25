package service

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

type Client struct {
	conn    net.Conn
	reader  *bufio.Reader
	mu      sync.Mutex
	writing sync.Mutex
	waiting map[uint64]chan ClientResponse
	seq     uint64
	done    chan struct{}
	err     error
}

func Dial(ctx context.Context, path string) (*Client, error) {
	dialer := net.Dialer{}
	conn, err := dialer.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, err
	}
	client := &Client{
		conn: conn, reader: bufio.NewReaderSize(conn, MaxResponseBytes),
		waiting: make(map[uint64]chan ClientResponse), done: make(chan struct{}),
	}
	go client.read()
	return client, nil
}

func (c *Client) Close() error {
	c.stop(net.ErrClosed)
	return nil
}

func (c *Client) stop(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return
	}
	c.err = err
	_ = c.conn.Close()
	close(c.done)
}

func (c *Client) read() {
	for {
		data, err := readFrame(c.reader)
		if err != nil {
			c.stop(err)
			return
		}
		var reply ClientResponse
		if err := Decode(data, &reply); err != nil {
			c.stop(fmt.Errorf("invalid server response: %w", err))
			return
		}
		c.mu.Lock()
		ch := c.waiting[reply.ID]
		delete(c.waiting, reply.ID)
		c.mu.Unlock()
		if ch != nil {
			ch <- reply
		}
	}
}

func (c *Client) Hello(ctx context.Context, owner string) (Hello, error) {
	var reply Hello
	err := c.Call(ctx, "hello", map[string]string{"owner": owner}, &reply)
	return reply, err
}

func (c *Client) Call(ctx context.Context, op string, args, into any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var raw json.RawMessage
	if args != nil {
		data, err := json.Marshal(args)
		if err != nil {
			return err
		}
		raw = data
	}
	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		return err
	}
	if len(c.waiting) >= MaxPending {
		c.mu.Unlock()
		return errors.New("client outstanding request limit reached")
	}
	c.seq++
	id := c.seq
	ch := make(chan ClientResponse, 1)
	c.waiting[id] = ch
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.waiting, id)
		c.mu.Unlock()
	}()
	frame, err := jsonLine(Request{ID: id, Op: op, Args: raw}, MaxRequestBytes)
	if err != nil {
		return err
	}
	if err := c.send(ctx, frame); err != nil {
		return err
	}
	select {
	case reply := <-ch:
		return reply.Unmarshal(into)
	case <-ctx.Done():
		return ctx.Err()
	case <-c.done:
		select {
		case reply := <-ch:
			return reply.Unmarshal(into)
		default:
		}
		c.mu.Lock()
		err := c.err
		c.mu.Unlock()
		return err
	}
}

func (c *Client) send(ctx context.Context, frame []byte) error {
	c.writing.Lock()
	defer c.writing.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	end := time.Now().Add(WriterTimeout)
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(end) {
		end = deadline
	}
	if err := c.conn.SetWriteDeadline(end); err != nil {
		c.stop(err)
		return err
	}
	n, err := c.conn.Write(frame)
	if err == nil && n != len(frame) {
		err = io.ErrShortWrite
	}
	if err != nil {
		c.stop(err)
	}
	return err
}
