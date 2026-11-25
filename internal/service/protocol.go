package service

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

const (
	MaxRequestBytes  = 16 * 1024
	MaxResponseBytes = 384 * 1024
	MaxPending       = 24
	MaxConnections   = 96
	WriterTimeout    = 800 * time.Millisecond
)

type Request struct {
	ID   uint64          `json:"id"`
	Op   string          `json:"op"`
	Args json.RawMessage `json:"args,omitempty"`
}

type Problem struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (p *Problem) Error() string { return p.Code + ": " + p.Message }

type Response struct {
	ID    uint64   `json:"id"`
	Value any      `json:"value,omitempty"`
	Error *Problem `json:"error,omitempty"`
}

type ClientResponse struct {
	ID    uint64          `json:"id"`
	Value json.RawMessage `json:"value,omitempty"`
	Error *Problem        `json:"error,omitempty"`
}

func (r ClientResponse) Unmarshal(into any) error {
	if r.Error != nil {
		return r.Error
	}
	if into == nil {
		return nil
	}
	return json.Unmarshal(r.Value, into)
}

func Decode(raw []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		return errors.New("frame must contain a single JSON value")
	}
	return nil
}

func (r Request) Decode(target any) error {
	if len(r.Args) == 0 {
		return Decode([]byte("{}"), target)
	}
	arg := bytes.TrimSpace(r.Args)
	if len(arg) == 0 || arg[0] != '{' {
		return errors.New("args must be an object")
	}
	return Decode(arg, target)
}

func parseRequest(raw []byte) (Request, error) {
	var request Request
	if err := Decode(raw, &request); err != nil {
		return Request{}, err
	}
	if request.ID == 0 {
		return request, errors.New("request id must be nonzero")
	}
	if len(request.Op) == 0 || len(request.Op) > 32 {
		return request, errors.New("operation must have 1–32 bytes")
	}
	return request, nil
}

func readFrame(reader *bufio.Reader) ([]byte, error) {
	frame, err := reader.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		return nil, errors.New("incoming frame exceeds byte limit")
	}
	if err != nil {
		if errors.Is(err, io.EOF) && len(frame) != 0 {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	result := bytes.TrimSpace(frame)
	if len(result) == 0 {
		return nil, errors.New("empty frame")
	}
	return result, nil
}

func jsonLine(value any, maxBytes int) ([]byte, error) {
	frame, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	if len(frame)+1 > maxBytes {
		return nil, fmt.Errorf("frame exceeds %d bytes", maxBytes)
	}
	return append(frame, '\n'), nil
}
