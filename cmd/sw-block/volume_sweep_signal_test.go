package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
)

// The external catalog survives both CLI processes. Only its transport and the
// master are fixtures; dispatch, signal handling, exit and sweep code are real.
type SweepSignalRequest struct {
	Op, Dir, Name, Prefix, After, FID string
	Entry                             *filerpb.Entry
	Expected                          map[string][]byte
	Limit                             uint32
	Exclusive                         bool
	Data                              []byte
}

type SweepSignalReply struct {
	Entry   *filerpb.Entry
	Entries []*filerpb.Entry
	Data    []byte
	FID     string
	Error   string
}

type sweepSignalFixture struct {
	store          *memChunkStore
	mu             sync.Mutex
	reserve, lease int
}

func (s *sweepSignalFixture) Call(q SweepSignalRequest, out *SweepSignalReply) error {
	ctx := context.Background()
	var err error
	switch q.Op {
	case "lookup":
		out.Entry, err = s.store.LookupEntry(ctx, q.Dir, q.Name)
	case "create":
		err = s.store.CreateEntry(ctx, q.Dir, q.Entry, q.Exclusive)
	case "update":
		err = s.store.UpdateEntry(ctx, q.Dir, q.Entry, q.Expected)
	case "list":
		out.Entries, err = s.store.ListEntries(ctx, q.Dir, q.Prefix, q.After, q.Limit)
	case "delete":
		err = s.store.DeleteEntry(ctx, q.Dir, q.Name, q.Expected)
	case "get":
		out.Data, err = s.store.Get(ctx, q.FID)
	case "put":
		out.FID, err = s.store.Put(ctx, q.Data)
	case "reserve":
		s.mu.Lock()
		s.reserve++
		s.mu.Unlock()
	case "lease":
		s.mu.Lock()
		s.lease++
		s.mu.Unlock()
	default:
		err = fmt.Errorf("unknown fixture operation %q", q.Op)
	}
	if err != nil {
		out.Error = err.Error()
	}
	return nil
}

type sweepSignalCatalog struct{ addr string }

func (s sweepSignalCatalog) call(ctx context.Context, q SweepSignalRequest) (SweepSignalReply, error) {
	var out SweepSignalReply
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", s.addr)
	if err != nil {
		return out, err
	}
	c := rpc.NewClient(conn)
	defer c.Close()
	call := c.Go("Sweep.Call", q, &out, make(chan *rpc.Call, 1))
	select {
	case <-ctx.Done():
		return out, ctx.Err()
	case result := <-call.Done:
		if result.Error != nil {
			return out, result.Error
		}
	}
	if out.Error != "" {
		for _, known := range []error{chunkstore.ErrNotFound, chunkstore.ErrPrecondition, chunkstore.ErrExists, chunkstore.ErrBlobNotFound} {
			if out.Error == known.Error() {
				return out, known
			}
		}
		return out, errors.New(out.Error)
	}
	return out, nil
}

func (s sweepSignalCatalog) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	r, err := s.call(ctx, SweepSignalRequest{Op: "lookup", Dir: dir, Name: name})
	return r.Entry, err
}
func (s sweepSignalCatalog) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, exclusive bool) error {
	_, err := s.call(ctx, SweepSignalRequest{Op: "create", Dir: dir, Entry: e, Exclusive: exclusive})
	return err
}
func (s sweepSignalCatalog) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	_, err := s.call(ctx, SweepSignalRequest{Op: "update", Dir: dir, Entry: e, Expected: expected})
	return err
}
func (s sweepSignalCatalog) ListEntries(ctx context.Context, dir, prefix, after string, limit uint32) ([]*filerpb.Entry, error) {
	r, err := s.call(ctx, SweepSignalRequest{Op: "list", Dir: dir, Prefix: prefix, After: after, Limit: limit})
	return r.Entries, err
}
func (s sweepSignalCatalog) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	_, err := s.call(ctx, SweepSignalRequest{Op: "delete", Dir: dir, Name: name, Expected: expected})
	return err
}
func (s sweepSignalCatalog) Get(ctx context.Context, fid string) ([]byte, error) {
	r, err := s.call(ctx, SweepSignalRequest{Op: "get", FID: fid})
	return r.Data, err
}
func (s sweepSignalCatalog) Put(ctx context.Context, data []byte) (string, error) {
	r, err := s.call(ctx, SweepSignalRequest{Op: "put", Data: data})
	return r.FID, err
}

type sweepSignalAuthority struct {
	control.LifecycleServiceClient
	catalog sweepSignalCatalog
}

func (s sweepSignalAuthority) ReserveVolumeDeletion(ctx context.Context, _ *control.MarkVolumeDeletingRequest, _ ...grpc.CallOption) (*control.MarkVolumeDeletingResponse, error) {
	_, err := s.catalog.call(ctx, SweepSignalRequest{Op: "reserve"})
	return &control.MarkVolumeDeletingResponse{}, err
}
func (s sweepSignalAuthority) CheckVolumeNoLiveLease(ctx context.Context, _ *control.MarkVolumeDeletingRequest, _ ...grpc.CallOption) (*control.MarkVolumeDeletingResponse, error) {
	_, err := s.catalog.call(ctx, SweepSignalRequest{Op: "lease"})
	return &control.MarkVolumeDeletingResponse{}, err
}

func TestVolumeSweepSignalChild(t *testing.T) {
	config := os.Getenv("SWB_SWEEP_SIGNAL_CHILD")
	if config == "" {
		t.Skip("owned CLI child helper")
	}
	var conf struct{ Addr, Name, ID, Mode string }
	if err := json.Unmarshal([]byte(config), &conf); err != nil {
		t.Fatal(err)
	}
	id, err := layout.ParseVolumeID(conf.ID)
	if err != nil {
		t.Fatal(err)
	}
	f := sweepSignalCatalog{addr: conf.Addr}
	assumeSingleFilerFixture(t)
	dialChunkFiler = func(string) (chunkstore.Filer, func() error, error) { return f, func() error { return nil }, nil }
	resolveVolumeID = func(_ context.Context, _, name string) (layout.VolumeID, error) {
		if name != conf.Name {
			return layout.VolumeID{}, layout.ErrIdentity
		}
		return id, nil
	}
	volumeCatalogDial = func(string) (control.LifecycleServiceClient, control.ClusterEvidenceServiceClient, func() error, error) {
		return sweepSignalAuthority{catalog: f}, sweepEvidenceClient{level: 1}, func() error { return nil }, nil
	}
	args := []string{"volume", "delete", conf.Name, "--master", "fixture:1", "--chunk-filer", "fixture:2", "--json"}
	if conf.Mode == "resume" {
		args = append(args, "--no-wait-sweep", "--holder-cut-timeout", "1h")
	}
	os.Exit(run(args, os.Stdout, os.Stderr))
}

func TestVolumeSweepRealSignalReturns75AndResumePreservesCursor(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("real SIGTERM control runs on Linux")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	store := newMemChunkStore()
	v := cliVolume(t, store, "signal-sweep", "daily")
	if err := store.CreateEntry(ctx, path.Join(defaultChunkPathCLI, v.Dir(), layout.PoolDir), &filerpb.Entry{Name: "0", IsDirectory: true}, false); err != nil {
		t.Fatal(err)
	}
	fixture := &sweepSignalFixture{store: store}
	server := rpc.NewServer()
	if err := server.RegisterName("Sweep", fixture); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go server.ServeConn(conn)
		}
	}()
	cat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	launch := func(mode string) (*exec.Cmd, <-chan error, *bytes.Buffer) {
		conf, _ := json.Marshal(struct{ Addr, Name, ID, Mode string }{listener.Addr().String(), v.Name, v.ID.String(), mode})
		cmd := exec.CommandContext(ctx, self, "-test.run=^TestVolumeSweepSignalChild$", "-test.count=1")
		cmd.Env = append(os.Environ(), "SWB_SWEEP_SIGNAL_CHILD="+string(conf))
		log, err := os.Create(filepath.Join(t.TempDir(), mode+".log"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = log.Close() })
		out := new(bytes.Buffer)
		cmd.Stdout, cmd.Stderr = out, log
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		joined := make(chan struct{})
		go func() { defer close(joined); done <- cmd.Wait() }()
		t.Cleanup(func() {
			_ = cmd.Process.Kill()
			<-joined
			if t.Failed() {
				raw, _ := os.ReadFile(log.Name())
				t.Logf("%s child stderr:\n%s", mode, raw)
			}
		})
		return cmd, done, out
	}
	child, done, _ := launch("foreground")
	var before layout.VolumeDeletePosition
	for {
		h, _, err := cat.ReadHead(ctx, v)
		if err != nil {
			t.Fatal(err)
		}
		if h.VolumeDelete != nil && h.VolumeDelete.Phase == layout.SweepPhaseWaiting {
			before = *h.VolumeDelete
			break
		}
		select {
		case err := <-done:
			t.Fatalf("CLI exited before durable waiting state: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := child.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.ExitCode() != 75 {
			t.Fatalf("real SIGTERM exit=%v, want normal exit 75", err)
		}
	case <-ctx.Done():
		t.Fatal("CLI did not exit after real SIGTERM")
	}
	h, _, err := cat.ReadHead(ctx, v)
	if err != nil || h.VolumeDelete == nil || *h.VolumeDelete != before {
		t.Fatalf("signal changed durable cursor: %+v %v", h, err)
	}
	_, resumed, out := launch("resume")
	select {
	case err := <-resumed:
		if err != nil {
			t.Fatalf("resume: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var answers []volumeSweepAnswer
	if err := json.Unmarshal(out.Bytes(), &answers); err != nil || len(answers) != 1 || !answers[0].SweepPending {
		t.Fatalf("resume answer: %s %v", out, err)
	}
	h, _, err = cat.ReadHead(ctx, v)
	fixture.mu.Lock()
	reserve, lease := fixture.reserve, fixture.lease
	fixture.mu.Unlock()
	if err != nil || h.VolumeDelete == nil || *h.VolumeDelete != before || reserve != 1 || lease != 1 {
		t.Fatalf("resume reset durable state or authority: %+v err=%v reserve=%d lease=%d", h, err, reserve, lease)
	}
}
