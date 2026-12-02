package storage

import "testing"

// StagedChunksUsed includes uploads made in THIS attempt too. It is not
// a counter of previous attempts that can simply be added to UploadedChunks.
func TestCutUploadCountAlreadyIncludesSameAttemptStaging(t *testing.T) {
	_, _, l, _ := precopyLayer(t, 1, 5)
	r, err := l.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	st := r.Stats
	t.Logf("same-attempt upload count=%d staging used=%d naive total=%d", st.UploadedChunks, st.StagedChunksUsed, st.UploadedChunks+st.StagedChunksUsed)
	if st.UploadedChunks != 5 || st.StagedChunksUsed == 0 {
		t.Fatalf("control did not cover overlapping stage counts: %+v", st)
	}
}
