package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const cutObservationSlack = 5 * time.Second
const chunkExitUnknown = 3

// chunkObserveCut re-sends one identity. Only this cut's completed-upload
// sequence renews observation; an answered request alone is not progress.
// A chosen deadline remains absolute across every request.
func chunkObserveCut(addr string, window time.Duration, id string, deadline time.Time, body map[string]any, stdout, stderr io.Writer) int {
	if window < time.Millisecond || window > time.Duration(1<<63-1)-cutObservationSlack {
		return chunkFail("cut", stdout, stderr, 2, codeBadRequestCLI, "--timeout must be at least 1ms and leave room for observation slack", false)
	}
	body["requestID"], body["timeoutMs"] = id, window.Milliseconds()
	if !deadline.IsZero() {
		body["deadlineNs"] = deadline.UnixNano()
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return chunkFail("cut", stdout, stderr, 2, codeBadRequestCLI, err.Error(), false)
	}
	if !strings.Contains(addr, "://") {
		addr = "http://" + addr
	}
	fmt.Fprintf(stderr, "sw-block ops chunk cut: request id %s (reuse it to resume)\n", id)
	last := time.Now()
	seen := uint64(0)
	bound := window + cutObservationSlack
	unknown := func(why string) int {
		return chunkFail("cut", stdout, stderr, chunkExitUnknown, "outcome_unknown", why+"; resume with --request-id "+id, true)
	}
	for {
		until := last.Add(bound)
		if !deadline.IsZero() && deadline.Before(until) {
			until = deadline
		}
		if !time.Now().Before(until) {
			return unknown("cut observation window or explicit deadline expired")
		}
		ctx, cancel := context.WithDeadline(context.Background(), until)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(addr, "/")+"/chunk/cut", bytes.NewReader(payload))
		if err != nil {
			cancel()
			return chunkFail("cut", stdout, stderr, 2, codeBadRequestCLI, err.Error(), false)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := chunkHTTPClient.Do(req)
		var raw []byte
		if err == nil {
			raw, err = io.ReadAll(io.LimitReader(resp.Body, chunkResponseLimit+1))
			_ = resp.Body.Close()
			if len(raw) > chunkResponseLimit {
				err = fmt.Errorf("cut answer exceeds response limit")
			}
		}
		cancel()
		// Late sequence rises cannot revive silence already exhausted.
		if !time.Now().Before(until) {
			return unknown("cut observation window or explicit deadline expired")
		}
		if err == nil {
			if resp.StatusCode == http.StatusOK {
				var result struct {
					VolumeID string  `json:"volumeID"`
					CutID    string  `json:"cutID"`
					CutLSN   *uint64 `json:"cutLSN"`
					HeadGen  *uint64 `json:"headGen"`
				}
				if json.Unmarshal(raw, &result) == nil && (result.CutID == "" || result.CutID == id) && result.VolumeID == body["volumeID"] && result.CutLSN != nil && result.HeadGen != nil {
					if err := writeAll(stdout, raw); err != nil {
						return chunkExitFailed
					}
					return 0
				}
			}
			var answer struct {
				Code      string `json:"code"`
				ID        string `json:"cutID"`
				Sequence  uint64 `json:"sequence"`
				Retryable bool   `json:"retryable"`
			}
			if json.Unmarshal(raw, &answer) == nil && answer.Code != "" {
				if resp.StatusCode == http.StatusAccepted && answer.Code == "in_progress" {
					if answer.ID == id && answer.Sequence > seen {
						seen = answer.Sequence
						last = time.Now()
					}
				} else if (answer.ID == "" || answer.ID == id) && (answer.Code == "cut_stalled" || (!answer.Retryable && answer.Code != "outcome_unknown")) {
					if err := writeAll(stdout, raw); err != nil {
						return chunkExitFailed
					}
					return chunkExitFailed
				}
			}
		}
		// Prompt short polling keeps the observation gap within the modeled slack.
		next := last.Add(bound)
		if !deadline.IsZero() && deadline.Before(next) {
			next = deadline
		}
		pause := min(100*time.Millisecond, max(time.Duration(0), time.Until(next)))
		if pause > 0 {
			time.Sleep(pause)
		}
	}
}
