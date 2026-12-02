package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

const volumeSweepInterrupted = 75

var volumeCatalogDial = func(master string) (control.LifecycleServiceClient, control.ClusterEvidenceServiceClient, func() error, error) {
	conn, err := link.DialMasterFromEnv(master)
	if err != nil {
		return nil, nil, nil, err
	}
	return control.NewLifecycleServiceClient(conn), control.NewClusterEvidenceServiceClient(conn), conn.Close, nil
}

type volumeSweepAnswer struct {
	Volume       string `json:"volume"`
	State        string `json:"state"`
	SweepPending bool   `json:"sweep_pending"`
}

func waitVolumeSweep(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(max(delay, 0))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// driveVolumeSweep owns no durable scheduling state: every next action and
// wake-up time comes from the HEAD returned by the bounded step. Restart or
// interruption cannot reset the window or turn elapsed time into completion.
func driveVolumeSweep(ctx context.Context, step func(context.Context) (layout.Head, error), noWait bool, now func() time.Time, wait func(context.Context, time.Duration) error, report func(layout.Head)) (layout.Head, error) {
	for {
		if err := ctx.Err(); err != nil {
			return layout.Head{}, err
		}
		h, err := step(ctx)
		if err != nil {
			return h, err
		}
		if h.VolumeDelete == nil {
			return h, layout.ErrMalformed
		}
		report(h)
		if h.VolumeDelete.Phase == layout.SweepPhaseSwept || noWait && h.State == layout.StateDeleted {
			return h, nil
		}
		if h.VolumeDelete.Phase == layout.SweepPhaseWaiting {
			if err := wait(ctx, time.Unix(0, h.VolumeDelete.NextResweepNs).Sub(now())); err != nil {
				return h, err
			}
		}
	}
}

func runVolumeCatalogDelete(args []string, sweepOnly bool, stdout, realStderr io.Writer) int {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	return volumeCatalogDelete(ctx, args, sweepOnly, stdout, realStderr)
}

func volumeCatalogDelete(ctx context.Context, args []string, sweepOnly bool, stdout, realStderr io.Writer) (result int) {
	defer func() {
		if result != 0 && ctx.Err() != nil {
			result = volumeSweepInterrupted
		}
	}()
	stderr := newDiagWriter(realStderr)
	defer stderr.close()
	if ctx.Err() != nil {
		return chunkFail("volume delete", stdout, stderr, volumeSweepInterrupted, "interrupted", "deletion interrupted; resume the durable cursor", true)
	}
	name := "volume delete"
	if sweepOnly {
		name = "volume sweep"
	}
	c := newBCommand(name, 2*time.Minute, stdout, stderr)
	c.fs.Usage = func() {
		fmt.Fprintf(stderr, "usage: sw-block %s <volume> [flags]\n", name)
		c.fs.PrintDefaults()
	}
	var all, noWait, asJSON bool
	var requestID string
	var cutInterval, cutTimeout, metadataTimeout time.Duration
	c.fs.BoolVar(&all, "all", false, "resume every volume with a pending sweep (sweep only)")
	c.fs.BoolVar(&noWait, "no-wait-sweep", false, "return once deleted is durable, leaving the scheduled sweep pending")
	c.fs.BoolVar(&asJSON, "json", false, "print the final answer as JSON; progress stays on stderr")
	c.fs.StringVar(&requestID, "request-id", "", "stable admission id (default derived from the full volume id)")
	c.fs.DurationVar(&cutInterval, "holder-cut-interval", 5*time.Minute, "last holder's configured cut interval for the resweep window")
	c.fs.DurationVar(&cutTimeout, "holder-cut-timeout", durable.DefaultChunkCutTimeout, "last holder's configured chunk cut timeout")
	c.fs.DurationVar(&metadataTimeout, "holder-metadata-timeout", durable.ChunkSnapshotRequestTimeout(0), "longest last-holder metadata write request bound")
	if err := c.fs.Parse(volumeArgsFirst(args)); err != nil || c.master == "" || c.filer == "" || c.timeout <= 0 || cutInterval < 0 || cutTimeout <= 0 || cutTimeout > time.Duration(1<<63-1)/4 || metadataTimeout <= 0 || all && !sweepOnly || all && c.fs.NArg() != 0 || !all && c.fs.NArg() != 1 {
		fmt.Fprintln(stderr, "usage: sw-block volume delete <volume> | volume sweep <volume>|--all --master host:port --chunk-filer host:port [--no-wait-sweep] [--json]")
		return 1
	}
	lifecycle, evidence, closeMaster, err := volumeCatalogDial(c.master)
	if err != nil {
		return chunkFail(name, stdout, stderr, 1, codeUnavailableCLI, err.Error(), true)
	}
	defer closeMaster()
	readCtx, stopRead := context.WithTimeout(ctx, c.timeout)
	cluster, err := evidence.GetClusterStatus(readCtx, &control.GetClusterStatusRequest{})
	stopRead()
	if err != nil {
		return chunkFail(name, stdout, stderr, 1, codeUnavailableCLI, err.Error(), true)
	}
	if cluster == nil || cluster.GetFormatLevel() > 1 {
		return chunkFail(name, stdout, stderr, 1, "unsupported_format_level", "master returned an unsupported format level", false)
	}
	ctx = layout.WithFormatLevel(ctx, uint8(cluster.GetFormatLevel()))
	cat, closeCatalog, exit := bCatalog(name, c.filer, c.base, true, c.timeout, stdout, stderr)
	if exit >= 0 {
		return 1
	}
	defer closeCatalog()
	names := []string{c.fs.Arg(0)}
	if all {
		names = nil
		seen := map[string]bool{}
		for _, v := range cluster.GetVolumes() {
			if v != nil && v.GetVolumeId() != "" && !seen[v.GetVolumeId()] {
				seen[v.GetVolumeId()] = true
				names = append(names, v.GetVolumeId())
			}
		}
	}
	answers := make([]volumeSweepAnswer, 0, len(names))
	for _, volume := range names {
		resolveCtx, stopResolve := context.WithTimeout(ctx, c.timeout)
		id, err := resolveVolumeID(resolveCtx, c.master, volume)
		stopResolve()
		if err != nil {
			return chunkFail(name, stdout, stderr, 1, codeUnavailableCLI, err.Error(), true)
		}
		ref := chunkstore.VolumeRef{Name: volume, ID: id}
		probeCtx, stopProbe := context.WithTimeout(ctx, c.timeout)
		h, found, err := cat.ReadHead(probeCtx, ref)
		stopProbe()
		if err != nil || !found {
			if err == nil {
				err = layout.ErrHeadAbsent
			}
			return chunkResult(name, nil, err, stdout, stderr)
		}
		if sweepOnly && (h.VolumeDelete == nil || h.VolumeDelete.Phase == layout.SweepPhaseSwept) {
			if all {
				continue
			}
			if h.VolumeDelete == nil {
				return chunkResult(name, nil, layout.ErrNotDeleting, stdout, stderr)
			}
		}
		token := requestID
		if token == "" {
			token = "volume-delete-" + id.String()
		}
		auth := &masterAuthority{lc: lifecycle, req: &control.MarkVolumeDeletingRequest{VolumeId: volume, Token: token}}
		policy := layout.DeleteSweepPolicy{RequestBound: max(durable.ChunkSnapshotRequestTimeout(cutTimeout), cutInterval, metadataTimeout), Interval: time.Minute, Now: time.Now}
		announced := false
		h, err = driveVolumeSweep(ctx, func(ctx context.Context) (layout.Head, error) {
			pageCtx, stop := context.WithTimeout(ctx, c.timeout)
			defer stop()
			return cat.SweepVolumePage(pageCtx, ref, auth, policy)
		}, noWait, time.Now, waitVolumeSweep, func(h layout.Head) {
			if h.State == layout.StateDeleted && !announced {
				if h.VolumeDelete.Phase != layout.SweepPhaseSwept {
					fmt.Fprintf(stderr, "volume %s: deleted; scheduled sweep pending\n", volume)
				}
				if !asJSON {
					fmt.Fprintf(stdout, "volume %s: deleted\n", volume)
				}
				announced = true
			}
			fmt.Fprintf(stderr, "volume %s: sweep pass=%d phase=%s after=%s\n", volume, h.VolumeDelete.Pass, h.VolumeDelete.Phase, h.VolumeDelete.After)
		})
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				return chunkFail(name, stdout, stderr, volumeSweepInterrupted, "interrupted", "deletion interrupted; resume the same volume's durable cursor", true)
			}
			return chunkResult(name, nil, err, stdout, stderr)
		}
		state := "swept"
		pending := h.VolumeDelete.Phase != layout.SweepPhaseSwept
		if pending {
			state = "sweep_pending"
		}
		answers = append(answers, volumeSweepAnswer{Volume: ref.Dir(), State: state, SweepPending: pending})
	}
	if asJSON {
		if err := json.NewEncoder(stdout).Encode(answers); err != nil {
			return 1
		}
	} else {
		for _, answer := range answers {
			fmt.Fprintf(stdout, "volume %s: %s\n", answer.Volume, answer.State)
		}
	}
	return 0
}
