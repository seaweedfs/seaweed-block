package volume

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
)

// Diagnostic witness: default provider + real HTTP handler; only payload I/O
// is delayed. Virtual time exercises the actual five-minute defaults.
func TestManualCutAPIDefaultFiveMinutesReturnsFailureDespiteUploads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := testutil.NewLayoutFixture(t, "v1", 256, 16)
		cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16, ChunkUploadConcurrency: 1}
		fixture.Configure(&cfg)
		p, err := durable.NewDurableProvider(cfg, healthyView{})
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		st, err := p.EnsureStorage("v1")
		if err != nil {
			t.Fatal(err)
		}
		if _, err = p.RecoverVolume(context.Background(), "v1"); err != nil {
			t.Fatal(err)
		}
		attempts := 0
		fixture.Blobs.PutHook = func(ctx context.Context) error {
			attempts++
			select {
			case <-time.After(19 * time.Second):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		for i := uint32(0); i < 16; i++ {
			if _, err = st.Write(i*16, bytes.Repeat([]byte{byte(i + 1)}, 4096)); err != nil {
				t.Fatal(err)
			}
		}
		if _, err = st.Sync(); err != nil {
			t.Fatal(err)
		}
		server := chunkServer(t, NewChunkControl(p, fixture.Catalog, fixture.Ref), true)
		began := time.Now()
		w := serve(t, server, http.MethodPost, "/chunk/cut", `{"volumeID":"v1","timeoutMs":600000}`, "")
		elapsed := time.Since(began)
		var body struct {
			Code      string `json:"code"`
			Retryable bool   `json:"retryable"`
		}
		if err = json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		t.Logf("manual API caller: elapsed=%s HTTP=%d body=%s completed blob puts=%d attempted=%d", elapsed, w.Code, w.Body.String(), fixture.Blobs.Puts(), attempts)
		if elapsed != 5*time.Minute || w.Code != http.StatusServiceUnavailable || body.Code != "cut_aborted" || !body.Retryable || fixture.Blobs.Puts() != 15 || attempts != 16 {
			t.Fatalf("unexpected manual-cut observation: elapsed=%s HTTP=%d body=%+v completed=%d attempts=%d", elapsed, w.Code, body, fixture.Blobs.Puts(), attempts)
		}
		// The original request has already returned failure. Only an explicit
		// second request performs the remaining upload; staged work is kept.
		retryStart := time.Now()
		retry := serve(t, server, http.MethodPost, "/chunk/cut", `{"volumeID":"v1","timeoutMs":600000}`, "")
		t.Logf("explicit second API request: elapsed=%s HTTP=%d completed blob puts=%d attempted=%d", time.Since(retryStart), retry.Code, fixture.Blobs.Puts(), attempts)
		var success struct {
			CutLSN uint64 `json:"cutLSN"`
			Stats  struct {
				UploadedChunks   int `json:"uploadedChunks"`
				StagedChunksUsed int `json:"stagedChunksUsed"`
			} `json:"stats"`
		}
		if err := json.Unmarshal(retry.Body.Bytes(), &success); err != nil {
			t.Fatal(err)
		}
		if retry.Code != http.StatusOK || success.CutLSN != 16 || success.Stats.UploadedChunks != 1 || success.Stats.StagedChunksUsed != 15 {
			t.Fatalf("explicit retry did not reuse staged uploads: HTTP=%d body=%s", retry.Code, retry.Body.String())
		}
	})
}
