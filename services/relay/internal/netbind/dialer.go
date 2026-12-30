// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

// Package netbind provides source-IP-bound HTTP clients, TLS guards, and
// URL/error credential redaction for the Catcher relay.
package netbind

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"time"
)

// ErrInvalidBindIP is returned when a configured source bind IP cannot be
// parsed as a valid IP literal or is an unspecified address (0.0.0.0 or ::).
var ErrInvalidBindIP = errors.New("netbind: invalid bind IP")

// NewBoundDialer returns a net.Dialer configured with the given timeout and
// keep-alive interval. When bindIP is non-empty, LocalAddr is pinned to that
// address after unmapping IPv4-mapped IPv6 literals so TCP dials use a 4-byte
// IPv4 address. Unspecified addresses (0.0.0.0, ::, ::ffff:0.0.0.0) and
// malformed literals return ErrInvalidBindIP.
func NewBoundDialer(bindIP string, timeout, keepAlive time.Duration) (*net.Dialer, error) {
	dialer := &net.Dialer{
		Timeout:   timeout,
		KeepAlive: keepAlive,
	}
	if bindIP == "" {
		return dialer, nil
	}

	addr, err := netip.ParseAddr(bindIP)
	if err != nil {
		return nil, fmt.Errorf("%w: %q: %w", ErrInvalidBindIP, bindIP, err)
	}
	addr = addr.Unmap()
	if addr.IsUnspecified() {
		return nil, fmt.Errorf("%w: unspecified address %q is not allowed", ErrInvalidBindIP, bindIP)
	}

	dialer.LocalAddr = &net.TCPAddr{
		IP:   addr.AsSlice(),
		Zone: addr.Zone(),
	}
	return dialer, nil
}
