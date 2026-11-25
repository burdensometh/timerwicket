package service

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"timerwicket/internal/dispatch"
	"timerwicket/internal/observe"
	"timerwicket/internal/policy"
	"timerwicket/internal/timing"
)

type Settings struct {
	Socket        string
	ControlSocket string
	Workdir       string
	Config        policy.Config
	SamplePeriod  time.Duration
	EventCapacity int
}

type Role string

const (
	Data    Role = "data"
	Control Role = "control"
)

type Server struct {
	clock      *timing.Clock
	supervisor *dispatch.Supervisor
	events     *observe.Ring
	sampler    *observe.Sampler
	ctx        context.Context
	cancel     context.CancelFunc
	data       *net.UnixListener
	control    *net.UnixListener

	mu         sync.Mutex
	sessions   map[uint64]*session
	closed     bool
	firstError error
	seq        uint64
	active     sync.WaitGroup
	stopOnce   sync.Once
	stopErr    error

	accepted      atomic.Uint64
	denied        atomic.Uint64
	malformed     atomic.Uint64
	writeFailures atomic.Uint64
	completed     atomic.Uint64
}

func Start(ctx context.Context, opts Settings) (*Server, error) {
	if opts.SamplePeriod < 50*time.Millisecond || opts.SamplePeriod > 10*time.Second {
		return nil, errors.New("sample interval must be between 50 ms and 10 seconds")
	}
	if opts.EventCapacity < 64 || opts.EventCapacity > 16384 {
		return nil, errors.New("event capacity must be between 64 and 16384")
	}
	if err := opts.Config.Validate(); err != nil {
		return nil, err
	}
	dataPath, err := socketPath(opts.Socket)
	if err != nil {
		return nil, err
	}
	controlPath, err := socketPath(opts.ControlSocket)
	if err != nil {
		return nil, err
	}
	if dataPath == controlPath {
		return nil, errors.New("data and control sockets require different paths")
	}
	data, err := bind(dataPath)
	if err != nil {
		return nil, err
	}
	control, err := bind(controlPath)
	if err != nil {
		data.Close()
		return nil, err
	}
	clock := timing.NewClock(64)
	events := observe.NewRing(opts.EventCapacity)
	supervisor, err := dispatch.New(clock, opts.Config, opts.Workdir, events)
	if err != nil {
		control.Close()
		data.Close()
		return nil, err
	}
	lifetime, cancel := context.WithCancel(ctx)
	s := &Server{
		clock: clock, supervisor: supervisor, events: events,
		sampler: observe.NewSampler(observe.NewCollector(clock), opts.SamplePeriod, 128),
		ctx:     lifetime, cancel: cancel, data: data, control: control, sessions: make(map[uint64]*session),
	}
	s.active.Add(3)
	go s.listen(data, Data)
	go s.listen(control, Control)
	go func() {
		defer s.active.Done()
		s.sampler.Run(lifetime)
	}()
	return s, nil
}

func socketPath(path string) (string, error) {
	if path == "" {
		return "", errors.New("socket path is required")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	if len(absolute) > 100 {
		return "", errors.New("socket path exceeds the supported Unix address limit")
	}
	parent := filepath.Dir(absolute)
	metadata, err := os.Stat(parent)
	if err != nil || !metadata.IsDir() {
		return "", fmt.Errorf("socket parent is not an accessible directory: %s", parent)
	}
	canonical, err := filepath.EvalSymlinks(parent)
	if err != nil {
		return "", err
	}
	return filepath.Join(canonical, filepath.Base(absolute)), nil
}

func bind(path string) (*net.UnixListener, error) {
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0600); err != nil {
		listener.Close()
		return nil, err
	}
	return listener, nil
}

func (s *Server) Done() <-chan struct{} {
	return s.ctx.Done()
}

func (s *Server) Close() error {
	s.stopOnce.Do(func() {
		s.cancel()
		s.mu.Lock()
		s.closed = true
		for _, session := range s.sessions {
			session.stop()
		}
		s.mu.Unlock()
		err := errors.Join(s.data.Close(), s.control.Close())
		s.active.Wait()
		s.stopErr = errors.Join(err, s.firstError, s.supervisor.Close())
	})
	return s.stopErr
}

func (s *Server) listen(listener *net.UnixListener, role Role) {
	defer s.active.Done()
	for {
		connection, err := listener.AcceptUnix()
		if err != nil {
			if !errors.Is(err, net.ErrClosed) && s.ctx.Err() == nil {
				s.mu.Lock()
				if s.firstError == nil {
					s.firstError = err
				}
				s.mu.Unlock()
				s.cancel()
			}
			return
		}
		s.mu.Lock()
		if s.closed || len(s.sessions) >= MaxConnections {
			s.denied.Add(1)
			s.mu.Unlock()
			connection.Close()
			continue
		}
		s.seq++
		session := newSession(s, connection, role, s.seq)
		s.sessions[session.id] = session
		s.accepted.Add(1)
		s.active.Add(1)
		s.mu.Unlock()
		go s.serve(session)
	}
}

func (s *Server) serve(connection *session) {
	defer s.active.Done()
	defer func() {
		s.mu.Lock()
		delete(s.sessions, connection.id)
		s.mu.Unlock()
	}()
	connection.run()
}

type Connection struct {
	ID       uint64      `json:"id"`
	Role     Role        `json:"role"`
	Owner    string      `json:"owner,omitempty"`
	Opened   timing.Tick `json:"opened_tick_ns"`
	Received uint64      `json:"received"`
	Sent     uint64      `json:"sent"`
	Pending  int         `json:"pending"`
	Buffered int         `json:"buffered"`
}

type SocketStats struct {
	Connections   []Connection `json:"connections"`
	Accepted      uint64       `json:"accepted"`
	Denied        uint64       `json:"denied"`
	Malformed     uint64       `json:"malformed"`
	WriteFailures uint64       `json:"write_failures"`
	Completed     uint64       `json:"completed_replies"`
}

func (s *Server) socketStats() SocketStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	stats := SocketStats{
		Connections: make([]Connection, 0, len(s.sessions)),
		Accepted:    s.accepted.Load(), Denied: s.denied.Load(), Malformed: s.malformed.Load(),
		WriteFailures: s.writeFailures.Load(), Completed: s.completed.Load(),
	}
	for _, connection := range s.sessions {
		stats.Connections = append(stats.Connections, connection.stats())
	}
	return stats
}
