// Copyright Contributors to the Catcher project
// SPDX-License-Identifier: MPL-2.0

package netbind

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
)

const redactedValue = "REDACTED"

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

// SafeError unwraps *url.Error recursively via errors.As and scrubs any
// embedded URLs so credentials in URLs or query strings are redacted before
// returning a log-safe error string.
func SafeError(err error) string {
	if err == nil {
		return ""
	}

	if urlErr, ok := errors.AsType[*url.Error](err); ok {
		redacted := RedactURL(urlErr.URL)
		if urlErr.Err == nil {
			return fmt.Sprintf("%s %s", urlErr.Op, redacted)
		}
		return fmt.Sprintf("%s %s: %s", urlErr.Op, redacted, SafeError(urlErr.Err))
	}

	return scrubEmbeddedURLs(err.Error())
}

func scrubEmbeddedURLs(s string) string {
	return embeddedURLRegexp.ReplaceAllStringFunc(s, RedactURL)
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
