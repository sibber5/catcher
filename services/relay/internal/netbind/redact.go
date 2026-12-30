// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package netbind

import (
	"cmp"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

const (
	redactedValue  = "REDACTED"
	maxUnwrapDepth = 64
)

var embeddedURLRegexp = regexp.MustCompile(`(?i)[a-z][a-z0-9+.-]*://[^\s"'<>)\]]+`)

// RedactURL parses rawURL, removes any userinfo, replaces all query parameter
// values (and any fragment) with REDACTED, and returns the sanitized URL. If
// parsing fails, it falls back to stripping userinfo and everything after '?'.
func RedactURL(rawURL string) string {
	if rawURL == "" {
		return ""
	}

	u, err := url.Parse(rawURL)
	if err != nil {
		return fallbackRedactURL(rawURL)
	}

	u.User = nil
	if u.RawQuery != "" {
		if hasBareQuerySegment(u.RawQuery) {
			u.RawQuery = redactedValue
		} else {
			query, qErr := url.ParseQuery(u.RawQuery)
			if qErr != nil {
				u.RawQuery = redactedValue
			} else {
				for key, vals := range query {
					for i := range vals {
						vals[i] = redactedValue
					}
					query[key] = vals
				}
				u.RawQuery = query.Encode()
			}
		}
	}
	if u.Fragment != "" {
		u.Fragment = redactedValue
		u.RawFragment = ""
	}

	return u.String()
}

// RedactURLHostOnly returns "<scheme>://<host>/REDACTED", stripping userinfo,
// path, query string, and fragment so path-embedded secrets such as
// Healthchecks.io UUIDs never leak. Invalid URLs return "REDACTED".
func RedactURLHostOnly(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return redactedValue
	}
	return fmt.Sprintf("%s://%s/%s", u.Scheme, u.Host, redactedValue)
}

// SafeError formats err for logging while redacting credentials in URLs and
// query strings. Direct *url.Error values and joined errors preserve structure,
// while wrapped errors retain their outer context with every inner *url.Error
// URL and any embedded URL scrubbed.
func SafeError(err error) string {
	if err == nil {
		return ""
	}

	if urlErr, ok := err.(*url.Error); ok { //nolint:errorlint // intentionally match direct *url.Error so wrapped errors preserve outer context.
		if urlErr == nil {
			return ""
		}
		redacted := RedactURL(urlErr.URL)
		if urlErr.Err == nil {
			return fmt.Sprintf("%s %s", urlErr.Op, redacted)
		}
		return fmt.Sprintf("%s %s: %s", urlErr.Op, redacted, SafeError(urlErr.Err))
	}

	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		children := joined.Unwrap()
		rawParts := make([]string, 0, len(children))
		safeParts := make([]string, 0, len(children))
		for _, child := range children {
			if child == nil {
				continue
			}
			rawParts = append(rawParts, child.Error())
			safeParts = append(safeParts, SafeError(child))
		}
		if len(safeParts) > 0 && err.Error() == strings.Join(rawParts, "\n") {
			return strings.Join(safeParts, "\n")
		}
	}

	msg := err.Error()
	var urls []string
	collectURLErrorURLs(err, 0, &urls)
	if len(urls) > 1 {
		slices.SortFunc(urls, func(a, b string) int {
			return cmp.Compare(len(b), len(a))
		})
	}
	for _, rawURL := range urls {
		redacted := RedactURL(rawURL)
		if quoted := strconv.Quote(rawURL); strings.Contains(msg, quoted) {
			msg = strings.ReplaceAll(msg, quoted, strconv.Quote(redacted))
		}
		msg = strings.ReplaceAll(msg, rawURL, redacted)
	}

	return scrubEmbeddedURLs(msg)
}

func collectURLErrorURLs(err error, depth int, out *[]string) {
	if err == nil || depth >= maxUnwrapDepth {
		return
	}
	if urlErr, ok := err.(*url.Error); ok { //nolint:errorlint // manually traverse unwrap chain to collect every *url.Error URL.
		if urlErr == nil {
			return
		}
		if urlErr.URL != "" && !slices.Contains(*out, urlErr.URL) {
			*out = append(*out, urlErr.URL)
		}
		collectURLErrorURLs(urlErr.Err, depth+1, out)
		return
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, child := range joined.Unwrap() {
			collectURLErrorURLs(child, depth+1, out)
		}
		return
	}
	if unwrapped := errors.Unwrap(err); unwrapped != nil {
		collectURLErrorURLs(unwrapped, depth+1, out)
	}
}

func scrubEmbeddedURLs(s string) string {
	return embeddedURLRegexp.ReplaceAllStringFunc(s, RedactURL)
}

func hasBareQuerySegment(rawQuery string) bool {
	for rawQuery != "" {
		var seg string
		if idx := strings.IndexAny(rawQuery, "&;"); idx >= 0 {
			seg = rawQuery[:idx]
			rawQuery = rawQuery[idx+1:]
		} else {
			seg = rawQuery
			rawQuery = ""
		}
		if seg != "" && !strings.ContainsRune(seg, '=') {
			return true
		}
	}
	return false
}

func fallbackRedactURL(rawURL string) string {
	cleaned := rawURL
	if schemeIdx := strings.Index(cleaned, "://"); schemeIdx >= 0 {
		rest := cleaned[schemeIdx+3:]
		end := len(rest)
		if cut := strings.IndexAny(rest, "/?#"); cut >= 0 {
			end = cut
		}
		if at := strings.LastIndex(rest[:end], "@"); at >= 0 {
			cleaned = cleaned[:schemeIdx+3] + rest[at+1:]
		}
	}

	if cut := strings.IndexAny(cleaned, "?#"); cut >= 0 {
		return cleaned[:cut+1] + redactedValue
	}
	return cleaned
}
