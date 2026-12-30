// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

// Package sink implements downstream push sinks for Catcher transit feed
// payloads over HTTPS and local soak-test targets.
package sink

import (
	"context"
	"io"
	"time"
)

// FeedType identifies the transit feed category carried by a Payload.
type FeedType string

const (
	// FeedSiriSnapshot identifies a full SIRI VM active-trips snapshot.
	FeedSiriSnapshot FeedType = "siri_snapshot"

	// FeedRailStopMonitoring identifies an Israel Railways SIRI StopMonitoring poll.
	FeedRailStopMonitoring FeedType = "rail_stop_monitoring"

	// FeedGTFSRTAlerts identifies a GTFS-RT Service Alerts feed payload.
	FeedGTFSRTAlerts FeedType = "gtfs_rt_alerts"

	// FeedGTFSStatic identifies a static GTFS zip archive or 304 freshness signal.
	FeedGTFSStatic FeedType = "gtfs_static"
)

// Payload holds a transit feed payload stream and its associated metadata for
// downstream delivery.
type Payload struct {
	FeedType        FeedType
	RegionID        string
	FetchedAt       time.Time
	ContentType     string
	ContentEncoding string
	SHA256          string
	Body            io.Reader
	ContentLength   int64
	ExtraHeaders    map[string]string
}

// Sink delivers a feed Payload to a downstream target.
type Sink interface {
	Name() string
	Push(ctx context.Context, p Payload) error
}

func isValidFeedType(ft FeedType) bool {
	switch ft {
	case FeedSiriSnapshot, FeedRailStopMonitoring, FeedGTFSRTAlerts, FeedGTFSStatic:
		return true
	default:
		return false
	}
}

func drainToDiscard(r io.Reader) (int64, error) {
	if r == nil {
		return 0, nil
	}
	return io.Copy(io.Discard, r)
}
