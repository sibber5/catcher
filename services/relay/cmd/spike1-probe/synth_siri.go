// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/sibber5/catcher/services/relay/internal/probe"
)

const (
	defaultSynthTime     = "2026-03-27T08:30:00+03:00"
	defaultSynthMaxTrips = 200
	defaultSynthSeed     = int64(42)
)

func newSynthSiriCmd(rootOpts *rootOptions) *cobra.Command {
	var (
		gtfsZip   string
		rawTime   string
		maxTrips  int
		seed      int64
		jitterSec int
		outPath   string
	)

	cmd := &cobra.Command{
		Use:   "synth-siri",
		Short: "Generate a deterministic synthetic MOT SIRI-SM v2.8 JSON fixture from a static GTFS zip",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			gtfsZip = strings.TrimSpace(gtfsZip)
			if gtfsZip == "" {
				return newUsageError(errors.New("--gtfs-zip must not be empty"))
			}
			outPath = strings.TrimSpace(outPath)
			if outPath == "" || filepath.Clean(outPath) == "." {
				return newUsageError(errors.New("--out must not be empty"))
			}
			targetTime, err := time.Parse(time.RFC3339, rawTime)
			if err != nil {
				return newUsageError(fmt.Errorf("invalid --time %q (want RFC3339): %w", rawTime, err))
			}
			if maxTrips <= 0 {
				return newUsageError(fmt.Errorf("--max-trips must be positive (got %d)", maxTrips))
			}
			if jitterSec < 0 || jitterSec > probe.MaxSynthJitterSec {
				return newUsageError(fmt.Errorf("--jitter-sec must be between 0 and %d (got %d)", probe.MaxSynthJitterSec, jitterSec))
			}

			payload, summary, err := probe.GenerateSyntheticSIRI(gtfsZip, probe.SynthOptions{
				TargetTime: targetTime,
				MaxTrips:   maxTrips,
				Seed:       seed,
				JitterSec:  jitterSec,
			})
			if err != nil {
				return err
			}

			if writeErr := writeFileAtomic(outPath, append(payload, '\n')); writeErr != nil {
				return writeErr
			}

			return writeReport(cmd.OutOrStdout(), rootOpts.outputFormat, summary, summary.FormatMarkdown)
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&gtfsZip, "gtfs-zip", "", "path to static MOT GTFS zip archive")
	flags.StringVar(&rawTime, "time", defaultSynthTime, "RFC3339 target timestamp for vehicle interpolation")
	flags.IntVar(&maxTrips, "max-trips", defaultSynthMaxTrips, "maximum number of active trips to emit")
	flags.Int64Var(&seed, "seed", defaultSynthSeed, "deterministic PRNG seed")
	flags.IntVar(&jitterSec, "jitter-sec", 0, "optional symmetric timestamp jitter (+/- seconds) applied deterministically per trip")
	flags.StringVar(&outPath, "out", "", "output path for generated SIRI-SM JSON fixture")
	if err := cmd.MarkFlagRequired("gtfs-zip"); err != nil {
		panic(err)
	}
	if err := cmd.MarkFlagRequired("out"); err != nil {
		panic(err)
	}

	return cmd
}
