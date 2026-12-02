//go:build chunkstore_integration

package chunkstore

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type deleteCrashConfig struct {
	Filer, Base, Name, ID, Ready string
	AfterWrite                   bool
}

type deleteCrashFiler struct {
	Filer
	id    layout.VolumeID
	conf  deleteCrashConfig
	armed bool
}

func (f *deleteCrashFiler) UpdateEntry(ctx context.Context, dir string, entry *filerpb.Entry, expected map[string][]byte) error {
	if f.armed && entry.Name == layout.HeadName {
		h, err := DecodeLayoutHeadEntry(entry, f.id)
		if err != nil {
			return err
		}
		if h.VolumeDelete != nil && h.VolumeDelete.Phase == layout.SegDir {
			f.armed = false
			if f.conf.AfterWrite {
				if err := f.Filer.UpdateEntry(ctx, dir, entry, expected); err != nil {
					return err
				}
			}
			if err := os.WriteFile(f.conf.Ready, []byte("root effect finished; cursor reply held"), 0600); err != nil {
				return err
			}
			<-ctx.Done() // parent kills this owned process, not the filer
			return ctx.Err()
		}
	}
	return f.Filer.UpdateEntry(ctx, dir, entry, expected)
}

func TestIntegration_VolumeDeleteCrashChild(t *testing.T) {
	encoded := os.Getenv("SWB_V8_DELETE_CHILD")
	if encoded == "" {
		t.Skip("child process helper")
	}
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		t.Fatal(err)
	}
	var conf deleteCrashConfig
	if err := json.Unmarshal(raw, &conf); err != nil {
		t.Fatal(err)
	}
	id, err := layout.ParseVolumeID(conf.ID)
	if err != nil {
		t.Fatal(err)
	}
	cl, err := DialSWFS(SWFSConfig{FilerGRPC: conf.Filer, Collection: "swblock", AssignPath: conf.Base + "/"})
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	f := &deleteCrashFiler{Filer: cl, id: id, conf: conf, armed: true}
	cat, err := NewBCatalog(f, cl, conf.Base)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(layout.WithFormatLevel(context.Background(), 1), time.Minute)
	defer cancel()
	policy := layout.DeleteSweepPolicy{RequestBound: time.Minute, Interval: time.Second, Now: time.Now}
	if _, err := cat.SweepVolumePage(ctx, VolumeRef{Name: conf.Name, ID: id}, okDeleteAuthority{}, policy); err != nil {
		t.Fatal(err)
	}
	t.Fatal("child passed the held cursor without being killed")
}

func TestIntegration_VolumeDeletePageCrashResume(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("SIGKILL crash control runs on Linux")
	}
	cluster := startWeed(t)
	logWeedBinary(t)
	for _, after := range []bool{false, true} {
		t.Run(fmt.Sprintf("cursor_persisted_%v", after), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(layout.WithFormatLevel(context.Background(), 1), 2*time.Minute)
			defer cancel()
			base := "/swblock/delete-crash"
			cl := cluster.client(t, base+"/")
			cat, err := NewBCatalog(cl, cl, base)
			if err != nil {
				t.Fatal(err)
			}
			v := newRef(t, "crash")
			if _, err := cat.CreateVolume(ctx, v, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
				t.Fatal(err)
			}
			commitSnapshot(t, cat, v, []byte("durable delete payload"), "daily")
			keeper := newRef(t, v.Name)
			if keeper.ID == v.ID || keeper.Dir() == v.Dir() {
				t.Fatal("keeper must be a different full identity under the same name")
			}
			if _, err := cat.CreateVolume(ctx, keeper, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
				t.Fatal(err)
			}
			commitSnapshot(t, cat, keeper, []byte("keeper payload"), "daily")
			keeperHeadBefore, _, err := cat.ReadHead(ctx, keeper)
			if err != nil {
				t.Fatal(err)
			}
			keeperBytesBefore, err := keeperHeadBefore.Encode()
			if err != nil {
				t.Fatal(err)
			}
			store, err := cat.Store(v)
			if err != nil {
				t.Fatal(err)
			}
			before, _, err := store.ReadHead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			volumeBytes, found, err := store.Fetch(ctx, filepath.ToSlash(filepath.Join(base, v.Dir(), layout.VolumeName)))
			if err != nil || !found {
				t.Fatalf("VOLUME: found=%v err=%v", found, err)
			}
			root := before.Snapshots["daily"].Root
			orphanPage := layout.ListPage{VolumeID: v.ID, Kind: layout.ListDrop, Producer: "abandoned", Generation: before.Gen + 1, Pages: 1, Entries: []string{root.Path()}}
			pageRef, err := orphanPage.Ref()
			if err != nil {
				t.Fatal(err)
			}
			pageBytes, _ := orphanPage.Encode()
			pagePath, _ := pageRef.Path()
			if err := layout.EnsureObject(ctx, store, pagePath, pageBytes, "abandoned"); err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			conf := deleteCrashConfig{Filer: cluster.filerGRPC, Base: base, Name: v.Name, ID: v.ID.String(), Ready: filepath.Join(dir, "ready"), AfterWrite: after}
			raw, _ := json.Marshal(conf)
			binary, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			log, err := os.Create(filepath.Join(dir, "child.log"))
			if err != nil {
				t.Fatal(err)
			}
			defer log.Close()
			child := exec.Command(binary, "-test.run=^TestIntegration_VolumeDeleteCrashChild$", "-test.v")
			child.Env = append(os.Environ(), "SWB_V8_DELETE_CHILD="+base64.StdEncoding.EncodeToString(raw))
			child.Stdout, child.Stderr = log, log
			if err := child.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if child.ProcessState == nil {
					_ = child.Process.Kill()
					_ = child.Wait()
				}
				if t.Failed() {
					raw, _ := os.ReadFile(log.Name())
					t.Logf("child log:\n%s", raw)
				}
			})
			deadline := time.Now().Add(30 * time.Second)
			for {
				if _, err := os.Stat(conf.Ready); err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("child never reached the effect-before-cursor barrier")
				}
				time.Sleep(10 * time.Millisecond)
			}
			if _, exists, err := store.Stat(ctx, root.Path()); err != nil || exists {
				t.Fatalf("barrier preceded the actual root effect: exists=%v err=%v", exists, err)
			}
			if err := child.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			if err := child.Wait(); err == nil {
				t.Fatal("child exited successfully instead of SIGKILL")
			}
			status, ok := child.ProcessState.Sys().(syscall.WaitStatus)
			if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
				t.Fatalf("child did not die at the SIGKILL barrier: %v", child.ProcessState)
			}
			h, _, err := cat.ReadHead(ctx, v)
			if err != nil || h.VolumeDelete == nil {
				t.Fatalf("persisted continuation missing after kill: %+v %v", h, err)
			}
			want := layout.RootDir
			if after {
				want = layout.SegDir
			}
			if h.VolumeDelete.Phase != want {
				t.Fatalf("wrong crash prefix: phase=%s want=%s", h.VolumeDelete.Phase, want)
			}
			// Advance the injected policy clock, not the real elapsed-time claim.
			// This is a crash/resume control; it is not a 10-minute soak.
			now := time.Unix(0, h.VolumeDelete.ResweepUntilNs+1)
			policy := layout.DeleteSweepPolicy{Now: func() time.Time { return now }}
			injectedLate := false
			for range 30 {
				cat, err = NewBCatalog(cl, cl, base)
				if err != nil {
					t.Fatal(err)
				}
				if h.VolumeDelete.Phase == layout.SweepPhaseWaiting && !injectedLate {
					late := []byte("late request behind the completed cursor")
					if err := layout.EnsureObject(ctx, store, layout.NameChunk(0, late).Path(), late, "dead-holder"); err != nil {
						t.Fatal(err)
					}
					injectedLate = true
				}
				h, err = cat.SweepVolumePage(ctx, v, nil, policy)
				if err != nil {
					t.Fatal(err)
				}
				if h.VolumeDelete.Phase == layout.SweepPhaseSwept {
					break
				}
			}
			if h.VolumeDelete.Phase != layout.SweepPhaseSwept || !injectedLate {
				t.Fatal("new executor did not finish swept")
			}
			objects, err := cat.listObjects(ctx, v)
			if err != nil || len(objects) != 0 {
				t.Fatalf("restart leaked objects: %v %v", objects, err)
			}
			if _, found, err := store.Stat(ctx, pagePath); err != nil || found {
				t.Fatalf("immutable list page leaked: found=%v err=%v", found, err)
			}
			afterBytes, found, err := store.Fetch(ctx, filepath.ToSlash(filepath.Join(base, v.Dir(), layout.VolumeName)))
			if err != nil || !found || string(afterBytes) != string(volumeBytes) || h.VolumeID != v.ID {
				t.Fatalf("control identity changed: found=%v err=%v head=%+v", found, err, h)
			}
			kh, _, err := cat.ReadHead(ctx, keeper)
			keeperBytesAfter, encodeErr := kh.Encode()
			if err != nil || encodeErr != nil || kh.VolumeDelete != nil || string(keeperBytesAfter) != string(keeperBytesBefore) {
				t.Fatalf("another volume changed: %+v %v", kh, err)
			}
			_, reader, err := cat.open(keeper)
			if err != nil {
				t.Fatal(err)
			}
			image, err := reader.Open(ctx, kh.Snapshots["daily"].Root)
			if err != nil {
				t.Fatal(err)
			}
			if chunk, err := image.Chunk(ctx, 1); err != nil || string(chunk.Data) != "keeper payload" {
				t.Fatalf("another volume lost data: %q %v", chunk.Data, err)
			}
		})
	}
}
