package transfer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"time"

	"github.com/pyrohost/elytra/src/config"
	"github.com/pyrohost/elytra/src/internal/progress"
)

// internalRanges mirrors the downloader package's block list of internal IP
// ranges that the daemon must never connect to when given a panel-supplied
// destination. This prevents the transfer push from being abused to POST a
// full server archive to arbitrary internal addresses (SSRF).
var internalRanges = []*net.IPNet{
	mustParseCIDR("127.0.0.1/8"),
	mustParseCIDR("10.0.0.0/8"),
	mustParseCIDR("172.16.0.0/12"),
	mustParseCIDR("192.168.0.0/16"),
	mustParseCIDR("169.254.0.0/16"),
	mustParseCIDR("::1/128"),
	mustParseCIDR("fe80::/10"),
	mustParseCIDR("fc00::/7"),
}

func mustParseCIDR(ip string) *net.IPNet {
	_, block, err := net.ParseCIDR(ip)
	if err != nil {
		panic(fmt.Errorf("transfer: failed to parse CIDR: %s", err))
	}
	return block
}

// newTransferClient returns the http.Client used to push the server archive to
// the transfer destination.
//
// When config.Get().RestrictTransferDestinations is FALSE (the default), a
// plain http.Client is returned with no internal-IP dial restrictions and the
// default redirect behaviour. This is required because the transfer
// destination is the Panel-trusted connection address of another node, and
// real clusters routinely run their nodes on private networks — blocking those
// would break legitimate node-to-node transfers.
//
// When the flag is TRUE, the hardened newPushClient is returned, which blocks
// internal/private destinations at dial time and refuses to follow redirects.
func newTransferClient() *http.Client {
	if config.Get().RestrictTransferDestinations {
		return newPushClient()
	}
	return &http.Client{Timeout: 0}
}

// newPushClient returns an http.Client hardened against SSRF in the same way
// as the downloader package: it blocks connections that resolve to loopback,
// link-local, or RFC1918/ULA ranges at dial time, and refuses to follow
// redirects. This is only used when RestrictTransferDestinations is enabled, as
// the destination is panel-supplied.
func newPushClient() *http.Client {
	dialer := &net.Dialer{LocalAddr: nil}

	trnspt := http.DefaultTransport.(*http.Transport).Clone()
	trnspt.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}

		ipStr, _, err := net.SplitHostPort(c.RemoteAddr().String())
		if err != nil {
			return c, err
		}
		ip := net.ParseIP(ipStr)
		if ip == nil {
			return c, errors.New("transfer: invalid IP address")
		}
		if ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsInterfaceLocalMulticast() {
			return c, errors.New("transfer: destination resolves to internal network location")
		}
		for _, block := range internalRanges {
			if !block.Contains(ip) {
				continue
			}
			return c, errors.New("transfer: destination resolves to internal network location")
		}
		return c, nil
	}

	return &http.Client{
		Timeout:   0,
		Transport: trnspt,
		// Disallow any redirect on an HTTP call. This is a security requirement:
		// do not modify this logic without first ensuring that the new target
		// location IS NOT within the current instance's local network.
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// PushArchiveToTarget POSTs the archive to the target node and returns the
// response body.
func (t *Transfer) PushArchiveToTarget(url, token string) ([]byte, error) {
	ctx, cancel := context.WithCancel(t.ctx)
	defer cancel()

	// The transfer streams the live filesystem long after the initiating HTTP
	// request has returned. Pin that generation for the complete stream so an
	// atomic restore cannot retire it mid-transfer.
	filesystemLease, err := t.Server.AcquireFilesystemLeaseContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to acquire server filesystem for transfer: %w", err)
	}
	defer filesystemLease.Release()

	t.SendMessage("Preparing to stream server data to destination...")
	t.SetStatus(StatusProcessing)

	a, err := t.Archive()
	if err != nil {
		t.Error(err, "Failed to get archive for transfer.")
		return nil, errors.New("failed to get archive for transfer")
	}

	t.SendMessage("Streaming archive to destination...")

	// Send the upload progress to the websocket every 5 seconds.
	ctx2, cancel2 := context.WithCancel(ctx)
	defer cancel2()
	go func(ctx context.Context, p *progress.Progress, tc *time.Ticker) {
		defer tc.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-tc.C:
				t.SendMessage("Uploading " + p.Progress(25))
			}
		}
	}(ctx2, a.Progress(), time.NewTicker(5*time.Second))

	// Create a new request using the pipe as the body.
	body, writer := io.Pipe()
	defer body.Close()
	defer writer.Close()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", token)

	// Create a new multipart writer that writes the archive to the pipe.
	mp := multipart.NewWriter(writer)
	req.Header.Set("Content-Type", mp.FormDataContentType())

	// Create a new goroutine to write the archive to the pipe used by the
	// multipart writer.
	errChan := make(chan error, 1)
	streamDone := make(chan struct{})
	defer func() {
		cancel()
		_ = body.Close()
		// Keep the filesystem generation pinned until the archive producer has
		// stopped, including when the destination rejects the request early.
		<-streamDone
	}()
	go func() {
		defer close(streamDone)
		defer cancel2()
		err := func() error {
			dest, err := mp.CreateFormFile("archive", "archive.tar.gz")
			if err != nil {
				return fmt.Errorf("failed to create form file: %w", err)
			}
			h := sha256.New()
			if err := a.Stream(ctx, io.MultiWriter(dest, h)); err != nil {
				return fmt.Errorf("failed to stream archive to destination: %w", err)
			}
			if err := mp.WriteField("checksum", hex.EncodeToString(h.Sum(nil))); err != nil {
				return fmt.Errorf("failed to stream checksum: %w", err)
			}
			if err := mp.Close(); err != nil {
				return fmt.Errorf("failed to close multipart writer: %w", err)
			}
			t.SendMessage("Finished streaming archive to destination.")
			return nil
		}()
		_ = writer.CloseWithError(err)
		errChan <- err
	}()

	t.Log().Debug("sending archive to destination")
	client := newTransferClient()
	res, err := client.Do(req)
	if err != nil {
		t.Log().Debug("error while sending archive to destination")
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status code from destination: %d", res.StatusCode)
	}
	t.Log().Debug("waiting for stream to complete")
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case streamErr := <-errChan:
		t.Log().Debug("stream completed")
		if streamErr != nil {
			return nil, streamErr
		}
		t.Log().Debug("received response from destination")

		v, err := io.ReadAll(io.LimitReader(res.Body, 64<<10))
		if err != nil {
			return nil, fmt.Errorf("failed to read response body: %w", err)
		}

		return v, nil
	}
}
