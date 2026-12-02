package usp_falconcloud

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/crowdstrike/gofalcon/falcon/client/event_streams"
	"github.com/crowdstrike/gofalcon/falcon/client/oauth2"
	"github.com/crowdstrike/gofalcon/falcon/models"
	httptransport "github.com/go-openapi/runtime/client"
	"github.com/go-openapi/strfmt"
	"golang.org/x/oauth2/clientcredentials"
)

// The adapter uses one service of the CrowdStrike API, the event streams.
// The SDK's entry point, falcon.NewClient, builds a client for every service
// of the API, more than a hundred of them. Worse, package client declares a
// default client that does the same, so importing that package, or package
// falcon which imports it, links every service into the adapter whether or
// not NewClient is called: about half of the adapter's code.
//
// So this package imports neither. newFalconEventStreams does what
// falcon.NewClient does for a client ID and secret, including finding the
// cloud the credentials belong to, and builds the event streams service
// only. The stream reader, which the SDK ties to the full client, is carried
// in internal/falconstream.
//
// Keep this file in step with falcon.NewClient and CloudType.Autodiscover
// when updating gofalcon. TestAdapterDoesNotLinkTheWholeSDK fails if the
// packages come back.

const (
	falconHTTPTimeout = 5 * time.Minute

	// Below these many requests left in the rate limit window, requests are
	// slowed down, as the SDK does.
	falconRateLimitHigh = 10
	falconRateLimitLow  = 5
)

// falconEndpoints is where the API is reached. Tests point it at a local
// server.
type falconEndpoints struct {
	// discoveryHost answers the first token request, whose response names
	// the cloud the credentials belong to.
	discoveryHost string
	// hostOf is the API host of a cloud, as named by the API (us-1, eu-1...).
	hostOf  func(cloud string) (string, error)
	schemes []string
}

const falconDefaultHost = "api.crowdstrike.com"

var defaultFalconEndpoints = falconEndpoints{
	discoveryHost: falconDefaultHost,
	hostOf:        falconCloudHost,
	schemes:       []string{"https"},
}

// falconCloudHost is the SDK's table of clouds (falcon.CloudValidate and
// CloudType.Host). A response that names no cloud means the default one.
func falconCloudHost(cloud string) (string, error) {
	switch name := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(cloud), "-", "")); name {
	case "", "autodiscover", "us1":
		return falconDefaultHost, nil
	case "us2":
		return "api.us-2.crowdstrike.com", nil
	case "us3":
		return "api.us-3.crowdstrike.com", nil
	case "eu1":
		return "api.eu-1.crowdstrike.com", nil
	case "usgov1", "gov1":
		return "api.laggar.gcw.crowdstrike.com", nil
	case "usgov2", "gov2":
		return "api.us-gov-2.crowdstrike.mil", nil
	default:
		return "", fmt.Errorf("unrecognized CrowdStrike Falcon Cloud: %s", name)
	}
}

func newFalconEventStreams(ctx context.Context, clientID string, clientSecret string) (event_streams.ClientService, error) {
	return newFalconEventStreamsAt(ctx, clientID, clientSecret, defaultFalconEndpoints)
}

func newFalconEventStreamsAt(ctx context.Context, clientID string, clientSecret string, ep falconEndpoints) (event_streams.ClientService, error) {
	if clientID == "" || clientSecret == "" {
		return nil, errors.New("must provide a client ID and secret")
	}
	if ctx == nil {
		return nil, errors.New("missing context")
	}
	host, err := discoverFalconHost(ctx, clientID, clientSecret, ep)
	if err != nil {
		return nil, err
	}

	config := clientcredentials.Config{
		ClientID:     clientID,
		ClientSecret: clientSecret,
		TokenURL:     ep.schemes[0] + "://" + host + "/oauth2/token",
	}
	httpClient := config.Client(ctx)
	httpClient.Timeout = falconHTTPTimeout
	rt := &falconRoundTripper{next: httpClient.Transport}
	rt.remaining.Store(-1)
	httpClient.Transport = rt

	return event_streams.New(httptransport.NewWithClient(host, "/", ep.schemes, httpClient), strfmt.Default), nil
}

// discoverFalconHost finds the API host of the cloud the credentials belong
// to: a token request to the default cloud is answered with the name of
// theirs. The token obtained that way is revoked, in its own cloud.
func discoverFalconHost(ctx context.Context, clientID string, clientSecret string, ep falconEndpoints) (string, error) {
	auth := oauth2.New(httptransport.New(ep.discoveryHost, "/", ep.schemes), strfmt.Default)
	token, err := auth.Oauth2AccessToken(&oauth2.Oauth2AccessTokenParams{
		Context:      ctx,
		ClientID:     clientID,
		ClientSecret: clientSecret,
	})
	if err != nil {
		if e, ok := err.(*oauth2.Oauth2AccessTokenForbidden); ok {
			if e.Payload != nil && len(e.Payload.Errors) == 1 && e.Payload.Errors[0] != nil && e.Payload.Errors[0].Message != nil && *e.Payload.Errors[0].Message == "access denied, authorization failed" {
				return "", fmt.Errorf("please check the settings of IP-based allowlisting in CrowdStrike Falcon Console. %s", e)
			}
			return "", fmt.Errorf("Client authentication failed, ensure your client id and client secret are valid and are part of the same key pair. Error was: %s", err)
		}
		return "", fmt.Errorf("could not autodiscover Falcon cloud region: %v", err)
	}
	host, err := ep.hostOf(token.XCSRegion)
	if err != nil {
		return "", fmt.Errorf("could not validate Falcon cloud region '%s' during autodiscover: %v", token.XCSRegion, err)
	}

	if host != ep.discoveryHost {
		auth = oauth2.New(httptransport.New(host, "/", ep.schemes), strfmt.Default)
	}
	if token.Payload == nil || token.Payload.AccessToken == "" {
		return host, nil
	}
	revocation, err := auth.Oauth2RevokeToken(&oauth2.Oauth2RevokeTokenParams{
		Context: ctx,
		Token:   token.Payload.AccessToken,
	}, oauth2.AuthenticateRevocation(clientID, clientSecret))
	if err != nil {
		// The token expires on its own.
		return host, nil
	}
	if revocation.Payload != nil {
		if err := falconAPIError(revocation.Payload.Errors); err != nil {
			return "", err
		}
	}
	return host, nil
}

// falconAPIError turns the errors the API reports inside a response into an
// error, as falcon.AssertNoError does.
func falconAPIError(payloadErrors []*models.MsaAPIError) error {
	if len(payloadErrors) == 0 {
		return nil
	}
	var sb strings.Builder
	for _, payloadError := range payloadErrors {
		if payloadError == nil {
			continue
		}
		msg := "(no message)"
		if payloadError.Message != nil {
			msg = *payloadError.Message
		}
		sb.WriteString("API Error ")
		sb.WriteString(payloadError.ID)
		sb.WriteString(": ")
		sb.WriteString(msg)
	}
	return errors.New(sb.String())
}

// falconUserAgent is the SDK's own: its name and the version in use.
var falconUserAgent = func() string {
	version := "unknown"
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, dep := range info.Deps {
			if dep.Path == "github.com/crowdstrike/gofalcon" {
				version = strings.TrimPrefix(dep.Version, "v")
			}
		}
	}
	return "crowdstrike-gofalcon/" + version
}()

// falconRoundTripper sends what the SDK sends with every request, and slows
// down when the API says its rate limit is close.
type falconRoundTripper struct {
	next http.RoundTripper
	// remaining is the last X-Ratelimit-Remaining seen, -1 before any.
	remaining atomic.Int64
}

// delay is how long to hold the next request back, given what the API last
// said was left of its rate limit.
func (rt *falconRoundTripper) delay() time.Duration {
	switch remaining := rt.remaining.Load(); {
	case remaining < 0:
		return 0
	case remaining <= falconRateLimitLow:
		return 500 * time.Millisecond
	case remaining <= falconRateLimitHigh:
		return 200 * time.Millisecond
	default:
		return 0
	}
}

func (rt *falconRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	req.Header.Add("User-Agent", falconUserAgent)
	req.Header.Add("CrowdStrike-SDK", falconUserAgent)
	// The API requires a content type even for an empty body, which the
	// OpenAPI runtime does not send (the stream session refresh is one).
	if req.Header.Get("Content-Type") == "" {
		req.Header.Add("Content-Type", "application/json")
	}

	if delay := rt.delay(); delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-req.Context().Done():
			timer.Stop()
			return nil, req.Context().Err()
		}
	}

	resp, err := rt.next.RoundTrip(req)
	if resp != nil {
		if s := resp.Header.Get("X-Ratelimit-Remaining"); s != "" {
			if v, err := strconv.ParseInt(s, 10, 64); err == nil {
				rt.remaining.Store(v)
			}
		}
	}
	return resp, err
}
