package volume

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func TestSnapshotReplayFlagDoesNotRewriteOutcome(t *testing.T) {
	ctx := context.Background()
	dp, f, s, head := limitVolume(t)
	if _, err := s.Write(0, bytes.Repeat([]byte{'X'}, 4096)); err != nil {
		t.Fatal(err)
	}
	ctl := NewChunkControl(dp, f.Catalog, f.Ref).(*chunkControl)
	defer ctl.closeSnapshotOperations(ctx)
	server := chunkServer(t, ctl, true)
	body := `{"volumeID":"v1","name":"daily","requestID":"replay-flag"}`
	first := serve(t, server, http.MethodPost, "/chunk/snapshot", body, "")
	var initial struct {
		Replayed bool `json:"replayed"`
	}
	if err := json.Unmarshal(first.Body.Bytes(), &initial); err != nil || first.Code != 200 || initial.Replayed {
		t.Fatalf("first: %v %d %s", err, first.Code, first.Body)
	}
	var firstFields map[string]json.RawMessage
	if err := json.Unmarshal(first.Body.Bytes(), &firstFields); err != nil {
		t.Fatal(err)
	}
	st, _ := f.Catalog.Store(f.Ref)
	before, found, err := st.ReadSnapshotOperation(ctx, "replay-flag", "create")
	if err != nil || !found {
		t.Fatal(err)
	}
	beforeHead := head()
	for _, async := range []bool{false, true} {
		prefer := ""
		if async {
			prefer = "respond-async"
		}
		req := httptest.NewRequest(http.MethodPost, "/chunk/snapshot", bytes.NewBufferString(body))
		req.RemoteAddr = "127.0.0.1:5555"
		req.Header.Set("Prefer", prefer)
		w := httptest.NewRecorder()
		server.chunkMux().ServeHTTP(w, req)
		var answer map[string]json.RawMessage
		if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil {
			t.Fatal(err)
		}
		if async {
			if w.Code != 202 {
				t.Fatalf("async: %d %s", w.Code, w.Body)
			}
			if err := json.Unmarshal(answer["result"], &answer); err != nil {
				t.Fatal(err)
			}
		} else if w.Code != 200 {
			t.Fatalf("sync: %d %s", w.Code, w.Body)
		}
		for key, value := range firstFields {
			if key != "replayed" && !bytes.Equal(value, answer[key]) {
				t.Errorf("replay changed %s: %s -> %s", key, value, answer[key])
			}
		}
		if string(answer["replayed"]) != "true" {
			t.Errorf("repeat async=%v has replayed=%s: %s", async, answer["replayed"], w.Body)
		}
	}
	after, found, err := st.ReadSnapshotOperation(ctx, "replay-flag", "create")
	if err != nil || !found || !reflect.DeepEqual(before, after) || !reflect.DeepEqual(beforeHead, head()) {
		t.Fatalf("replay changed durable facts: before=%+v after=%+v err=%v", before, after, err)
	}
}
