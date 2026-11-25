package main

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"timerwicket/internal/timing"
	"timerwicket/internal/work"
)

type attemptKey struct {
	job     uint64
	attempt uint32
}

type observedAttempt struct {
	Identity     work.Identity   `json:"identity"`
	Start        *timing.Reading `json:"start,omitempty"`
	Preparation  *timing.Reading `json:"preparation,omitempty"`
	Effect       *timing.Reading `json:"effect,omitempty"`
	Finish       *timing.Reading `json:"finish,omitempty"`
	Code         work.Code       `json:"code,omitempty"`
	EffectName   string          `json:"effect_name,omitempty"`
	EffectDigest string          `json:"effect_sha256,omitempty"`
	EffectSize   int             `json:"effect_size,omitempty"`
	Observations []string        `json:"observations,omitempty"`
}

type attemptReport struct {
	Entries         int               `json:"entries_examined"`
	Files           []string          `json:"journals"`
	Attempts        []observedAttempt `json:"attempts"`
	More            bool              `json:"more"`
	UnobservedFiles []string          `json:"files_without_retained_effect_event,omitempty"`
	MoreUnobserved  bool              `json:"more_unobserved_files,omitempty"`
}

type traceConfig struct {
	root     string
	job      uint64
	limit    int
	physical bool
}

func trace(args []string, out, errs io.Writer) error {
	set := flags("trace", errs)
	cfg := traceConfig{}
	set.StringVar(&cfg.root, "workdir", "", "service work directory")
	set.Uint64Var(&cfg.job, "job", 0, "optional job filter")
	set.IntVar(&cfg.limit, "limit", 128, "maximum output attempt count")
	set.BoolVar(&cfg.physical, "verify-files", false, "read committed effect files and hash bytes")
	if err := parseFlags(set, args); err != nil {
		return err
	}
	if cfg.root == "" || cfg.limit < 1 || cfg.limit > 8192 {
		return errors.New("workdir and a limit of 1–8192 are required")
	}
	result, err := readAttempts(cfg)
	if err != nil {
		return err
	}
	return printJSON(out, result)
}

func readAttempts(cfg traceConfig) (attemptReport, error) {
	snapshots := make(map[attemptKey]*observedAttempt)
	report := attemptReport{}
	for _, name := range []string{"attempts.jsonl.previous", "attempts.jsonl"} {
		file, err := readLimitedFile(filepath.Join(cfg.root, name), 5*1024*1024)
		if errors.Is(err, os.ErrNotExist) && name == "attempts.jsonl.previous" {
			continue
		}
		if err != nil {
			return report, err
		}
		report.Files = append(report.Files, name)
		err = work.DecodeTrace(io.LimitReader(file, 5*1024*1024), func(record work.Trace) error {
			report.Entries++
			if cfg.job != 0 && cfg.job != record.Job {
				return nil
			}
			key := attemptKey{job: record.Job, attempt: record.Attempt}
			attempt := snapshots[key]
			if attempt == nil {
				attempt = &observedAttempt{Identity: record.Identity}
				snapshots[key] = attempt
			}
			return attempt.apply(record)
		})
		if err := errors.Join(err, file.Close()); err != nil {
			return report, fmt.Errorf("read %s: %w", name, err)
		}
	}
	keys := make([]attemptKey, 0, len(snapshots))
	for key := range snapshots {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].job != keys[j].job {
			return keys[i].job < keys[j].job
		}
		return keys[i].attempt < keys[j].attempt
	})
	report.More = len(keys) > cfg.limit
	report.Attempts = make([]observedAttempt, 0, min(cfg.limit, len(keys)))
	for _, key := range keys[:min(cfg.limit, len(keys))] {
		observed := snapshots[key]
		observed.checkOrder()
		if cfg.physical && observed.EffectName != "" {
			observed.hashFile(cfg.root)
		}
		report.Attempts = append(report.Attempts, *observed)
	}
	if cfg.physical {
		files, more, err := correlateEffectIndex(cfg, snapshots)
		if err != nil {
			return report, err
		}
		report.UnobservedFiles, report.MoreUnobserved = files, more
	}
	return report, nil
}

func correlateEffectIndex(cfg traceConfig, snapshots map[attemptKey]*observedAttempt) ([]string, bool, error) {
	files, err := work.EffectIndex(cfg.root)
	if err != nil {
		return nil, false, err
	}
	recorded := make(map[string]bool, len(snapshots))
	for _, attempt := range snapshots {
		if attempt.EffectName != "" {
			recorded[attempt.EffectName] = true
		}
	}
	filtered := ""
	if cfg.job != 0 {
		filtered = fmt.Sprintf("job-%020d.txt", cfg.job)
	}
	result := make([]string, 0)
	for _, file := range files {
		if recorded[file] || filtered != "" && file != filtered {
			continue
		}
		if len(result) == cfg.limit {
			return result, true, nil
		}
		result = append(result, file)
	}
	return result, false, nil
}

func (a *observedAttempt) apply(record work.Trace) error {
	if a.Identity != record.Identity {
		return fmt.Errorf("inconsistent identity for job %d attempt %d", record.Job, record.Attempt)
	}
	var field **timing.Reading
	switch record.Phase {
	case work.Started:
		field = &a.Start
	case work.Prepared:
		field = &a.Preparation
	case work.Effect:
		field = &a.Effect
		a.EffectName = record.EffectName
	case work.Finished:
		field = &a.Finish
		a.Code = record.Code
	default:
		return fmt.Errorf("unknown phase %q in worker trace", record.Phase)
	}
	if *field != nil {
		a.Observations = append(a.Observations, "duplicate "+string(record.Phase)+" observation")
		return nil
	}
	*field = &record.Moment
	return nil
}

func (a *observedAttempt) checkOrder() {
	if a.Start == nil {
		a.Observations = append(a.Observations, "start unavailable in journal window")
	}
	if a.Finish == nil {
		a.Observations = append(a.Observations, "finish unavailable in journal window")
	}
	var previous *timing.Reading
	for _, moment := range []*timing.Reading{a.Start, a.Preparation, a.Effect, a.Finish} {
		if moment == nil {
			continue
		}
		if previous != nil && previous.Tick > moment.Tick {
			a.Observations = append(a.Observations, "phase order disagrees with monotonic timestamps")
			break
		}
		previous = moment
	}
}

func (a *observedAttempt) hashFile(root string) {
	expected := fmt.Sprintf("job-%020d.txt", a.Identity.Job)
	if a.EffectName != expected {
		a.Observations = append(a.Observations, "effect file name does not match job identity")
		return
	}
	file, err := readLimitedFile(filepath.Join(root, "effects", expected), work.MaxTextBytes)
	if err != nil {
		a.Observations = append(a.Observations, "effect unavailable: "+err.Error())
		return
	}
	defer file.Close()
	encoded, err := io.ReadAll(io.LimitReader(file, work.MaxTextBytes+1))
	if err != nil || len(encoded) > work.MaxTextBytes {
		a.Observations = append(a.Observations, "effect cannot be read within byte limit")
		return
	}
	checksum := sha256.Sum256(encoded)
	a.EffectDigest = hex.EncodeToString(checksum[:])
	a.EffectSize = len(encoded)
}
