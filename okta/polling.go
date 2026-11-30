package usp_okta

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/refractionPOINT/usp-adapters/internal/vendorerr"
	"github.com/refractionPOINT/usp-adapters/utils"
)

var (
	errInvalidContinuation = errors.New("okta continuation rejected")
	errVendorCredential    = errors.New("okta credentials rejected")
	errRequestRetry        = errors.New("okta request retry")
	errInvalidPage         = errors.New("okta page invalid")
)

type oktaPage struct {
	items []utils.Dict
	next  string
	delay time.Duration
}

// pageError carries the bounded reason of an invalid page next to its
// (redacted) text, for the hosted counter.
type pageError struct {
	reason utils.LookbackReason
	err    error
}

func (e *pageError) Error() string { return e.err.Error() }
func (e *pageError) Unwrap() error { return e.err }

func invalidPage(reason utils.LookbackReason, detail string, cause error, secrets ...string) error {
	return &pageError{reason: reason, err: vendorerr.Kind(errInvalidPage, detail, cause, secrets...)}
}

// pageReason is the bounded reason of an invalid page, or None.
func pageReason(err error) utils.LookbackReason {
	var p *pageError
	if errors.As(err, &p) {
		return p.reason
	}
	return utils.LookbackReasonNone
}

// canonicalHost compares hosts as the same origin: case, one trailing dot and
// the scheme's default port are spelling, not another host.
func canonicalHost(u *url.URL) string {
	// ASCII-only folding: Unicode case rules would equate look-alikes such as
	// the Kelvin sign with "k".
	host := strings.TrimSuffix(strings.Map(func(r rune) rune {
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return r
	}, u.Hostname()), ".")
	port := u.Port()
	switch {
	case port == "443" && strings.EqualFold(u.Scheme, "https"), port == "80" && strings.EqualFold(u.Scheme, "http"):
		port = ""
	}
	return net.JoinHostPort(host, port)
}

// validateContinuation accepts only a link to the configured origin's log
// endpoint. Another host is never accepted: it would receive the API token.
func (a *OktaAdapter) validateContinuation(raw string) error {
	rejected := &pageError{reason: utils.LookbackReasonNextRejected, err: errInvalidPage}
	u, err := url.Parse(raw)
	if err != nil || u == nil || u.User != nil || u.Fragment != "" || u.Opaque != "" {
		return rejected
	}
	if u.Host == "" || canonicalHost(u) != canonicalHost(a.endpoint) {
		return &pageError{reason: utils.LookbackReasonNextOtherHost, err: errInvalidPage}
	}
	if !strings.EqualFold(u.Scheme, a.endpoint.Scheme) {
		return rejected
	}
	if u.EscapedPath() != logsURL {
		return rejected
	}
	// A vendor continuation is opaque, but must never carry credentials.
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return rejected
	}
	if q.Has("until") || (q.Get("sortOrder") != "" && q.Get("sortOrder") != "ASCENDING") {
		return rejected
	}
	for key := range q {
		switch strings.ToLower(key) {
		case "apikey", "api_key", "access_token", "token", "authorization":
			return rejected
		}
	}
	return nil
}

// redirectDetail names where a refused redirect pointed (scheme and host only:
// a path or query could carry anything) and whether it stays on the configured
// host. A redirect with no usable target is not a redirect to anywhere, so it
// counts as another status. The text only ever suggests an https address.
func (a *OktaAdapter) redirectDetail(resp *http.Response) (utils.LookbackReason, string) {
	target, err := resp.Location()
	if err != nil || target.Host == "" {
		return utils.LookbackReasonHTTPOther, "redirect without a usable target refused"
	}
	origin := strings.ToLower(target.Scheme) + "://" + target.Host
	if canonicalHost(target) != canonicalHost(a.endpoint) {
		// Never suggest another host: the redirecting server chose it, and the
		// adapter would send it the API token.
		return utils.LookbackReasonRedirectOtherHost, "redirect to another host, " + origin + ", refused; redirects are never followed, set the adapter URL to the Okta organization address"
	}
	// Name the target only when it is https and spelled differently (scheme or
	// host name; a default port alone changes nothing).
	if strings.EqualFold(target.Scheme, "https") && (!strings.EqualFold(target.Scheme, a.endpoint.Scheme) || !strings.EqualFold(target.Hostname(), a.endpoint.Hostname())) {
		return utils.LookbackReasonRedirectSameHost, "redirect to " + origin + " (same host) refused; redirects are never followed, set the adapter URL to " + origin
	}
	if !strings.EqualFold(target.Scheme, a.endpoint.Scheme) {
		return utils.LookbackReasonRedirectSameHost, "redirect to " + origin + " (same host) refused; redirects are never followed, set the adapter URL to the Okta organization address"
	}
	return utils.LookbackReasonRedirectSameHost, "redirect to another page on the same host refused; redirects are never followed, is the adapter URL the Okta organization address?"
}

func (a *OktaAdapter) requestPage(ctx context.Context, raw string) (oktaPage, error) {
	var page oktaPage
	if err := a.validateContinuation(raw); err != nil {
		return page, err
	}
	secrets := []string{a.conf.ApiKey}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, raw, nil)
	if err != nil {
		return page, invalidPage(utils.LookbackReasonNextRejected, "building request: "+err.Error(), err, secrets...)
	}
	req.Header.Set("Authorization", "SSWS "+a.conf.ApiKey)
	req.Header.Set("Accept", "application/json")
	resp, err := a.httpClient.Do(req)
	if err != nil {
		return page, vendorerr.Kind(errRequestRetry, err.Error(), err, secrets...)
	}
	defer resp.Body.Close()
	now := time.Now()
	page.delay = rateDelay(resp.Header, now)
	// Header delays apply even when the error body is truncated or oversized.
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		if d := retryAfter(resp.Header.Get("Retry-After"), now); d > page.delay {
			page.delay = d
		}
	}
	if resp.StatusCode != http.StatusOK {
		// Classify by status first: the body only supplies the vendor's words, so
		// a body cut short by the vendor never hides the status or the credential
		// classification.
		body, cut := vendorerr.ReadBody(resp)
		status := vendorerr.HTTPText(resp, body, cut, secrets...)
		switch {
		case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
			return page, vendorerr.Kind(errVendorCredential, status, nil, secrets...)
		case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
			return page, vendorerr.Kind(errRequestRetry, status, nil, secrets...)
		}
		if resp.StatusCode == http.StatusBadRequest && req.URL.Query().Get("after") != "" {
			var envelope struct {
				Code string `json:"errorCode"`
			}
			if json.Unmarshal(body, &envelope) == nil && envelope.Code == "E0000001" {
				return page, vendorerr.Kind(errInvalidContinuation, status, nil, secrets...)
			}
		}
		switch {
		case resp.StatusCode >= 300 && resp.StatusCode < 400:
			reason, detail := a.redirectDetail(resp)
			return page, invalidPage(reason, detail+"; "+status, nil, secrets...)
		case resp.StatusCode == http.StatusBadRequest:
			return page, invalidPage(utils.LookbackReasonHTTP400, status, nil, secrets...)
		case resp.StatusCode == http.StatusNotFound:
			return page, invalidPage(utils.LookbackReasonHTTP404, status+" (is the adapter URL the Okta organization address?)", nil, secrets...)
		}
		return page, invalidPage(utils.LookbackReasonHTTPOther, status, nil, secrets...)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, (16<<20)+1))
	if err != nil {
		return page, vendorerr.Kind(errRequestRetry, "reading response body: "+err.Error(), err, secrets...)
	}
	if len(body) > 16<<20 {
		return page, vendorerr.Kind(errRequestRetry, "response body exceeds 16 MiB", nil)
	}
	// An invalid 200 keeps the vendor's own words: status and (bounded, redacted) body.
	received := func() string { return vendorerr.HTTPText(resp, body, false, secrets...) }
	if err := json.Unmarshal(body, &page.items); err != nil {
		return page, invalidPage(utils.LookbackReasonNotLogPage, "response is not a log page: decoding JSON response: "+err.Error()+"; received "+received(), err, secrets...)
	}
	if page.items == nil || len(page.items) > 1000 {
		return page, invalidPage(utils.LookbackReasonNotLogPage, "response is not a log page (null or more than 1000 events); received "+received(), nil, secrets...)
	}
	page.next, err = nextLink(resp.Header.Values("Link"))
	if err != nil {
		return oktaPage{}, invalidPage(utils.LookbackReasonNextMissing, "response Link header has no single valid rel=\"next\" link: "+strings.Join(resp.Header.Values("Link"), ", "), nil, secrets...)
	}
	if err := a.validateContinuation(page.next); err != nil {
		reason := pageReason(err)
		detail := "response next link was rejected as a continuation: " + page.next
		if reason == utils.LookbackReasonNextOtherHost {
			named := "no host"
			if u, perr := url.Parse(page.next); perr == nil && u.Host != "" {
				named = "host " + u.Host
			}
			detail = "response next link names " + named + ", not the configured host " + a.endpoint.Host + "; links to another host are never followed: " + page.next
		}
		return oktaPage{}, invalidPage(reason, detail, nil, secrets...)
	}
	return page, nil
}

// nextLink splits only outside angle brackets and quoted parameter values.
// URL query spelling, escaping and ordering are retained byte-for-byte.
func nextLink(headers []string) (string, error) {
	var next string
	for _, header := range headers {
		start, angled, quoted, escaped := 0, false, false, false
		parts := []string{}
		for i, r := range header {
			if escaped {
				escaped = false
				continue
			}
			if quoted && r == '\\' {
				escaped = true
				continue
			}
			if !angled && r == '"' {
				quoted = !quoted
			}
			if !quoted {
				if r == '<' {
					angled = true
				}
				if r == '>' {
					angled = false
				}
			}
			if r == ',' && !angled && !quoted {
				parts = append(parts, header[start:i])
				start = i + 1
			}
		}
		if angled || quoted {
			return "", errInvalidPage
		}
		parts = append(parts, header[start:])
		for _, part := range parts {
			part = strings.TrimSpace(part)
			end := strings.IndexByte(part, '>')
			if !strings.HasPrefix(part, "<") || end < 1 {
				return "", errInvalidPage
			}
			_, params, err := mime.ParseMediaType("link" + part[end+1:])
			if err != nil {
				return "", errInvalidPage
			}
			for _, rel := range strings.Fields(params["rel"]) {
				if rel == "next" {
					if next != "" {
						return "", errInvalidPage
					}
					next = part[1:end]
				}
			}
		}
	}
	if next == "" {
		return "", errInvalidPage
	}
	return next, nil
}

func retryAfter(value string, now time.Time) time.Duration {
	if n, err := strconv.ParseInt(value, 10, 32); err == nil && n >= 0 {
		return time.Duration(n) * time.Second
	}
	if when, err := http.ParseTime(value); err == nil && when.After(now) {
		return when.Sub(now)
	}
	return 0
}

func rateDelay(h http.Header, now time.Time) time.Duration {
	limit, e1 := strconv.ParseInt(h.Get("X-Rate-Limit-Limit"), 10, 64)
	remaining, e2 := strconv.ParseInt(h.Get("X-Rate-Limit-Remaining"), 10, 64)
	if e2 != nil {
		return 0
	}
	reserve := int64(1)
	if e1 == nil && limit/10 > reserve {
		reserve = limit / 10
	}
	if remaining > reserve {
		return 0
	}
	reset, err := strconv.ParseInt(h.Get("X-Rate-Limit-Reset"), 10, 64)
	if err == nil && reset > now.Unix() {
		return time.Unix(reset, 0).Sub(now)
	}
	return defaultPollInterval
}
