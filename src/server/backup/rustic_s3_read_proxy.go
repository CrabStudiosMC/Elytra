package backup

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/minio/minio-go/v7/pkg/signer"
)

// rusticS3ReadProxy splits object reads from S3 operations without changing the
// repository format. Its unguessable loopback URL is kept in private profiles.
type rusticS3ReadProxy struct {
	endpoint   string
	server     *http.Server
	transports []*http.Transport
}

func startRusticS3ReadProxy(cfg *S3Config, roots ...string) (*rusticS3ReadProxy, error) {
	readURL, err := url.Parse(strings.TrimSpace(cfg.ReadEndpoint))
	if err != nil || readURL.Host == "" || (readURL.Scheme != "https" && readURL.Scheme != "http") ||
		readURL.User != nil || readURL.RawQuery != "" || readURL.ForceQuery || readURL.Fragment != "" {
		return nil, fmt.Errorf("S3 read endpoint must be an HTTP(S) URL without credentials, query or fragment")
	}
	readURL.Path = strings.TrimRight(readURL.Path, "/")
	readURL.RawPath = ""
	originEndpoint, err := rusticS3Endpoint(cfg.Endpoint, cfg.DisableSSL)
	if err != nil {
		return nil, err
	}
	region := cfg.Region
	if region == "" {
		region = "us-east-1"
	}
	if originEndpoint == "" {
		scheme := "https"
		if cfg.DisableSSL {
			scheme = "http"
		}
		originEndpoint = scheme + "://s3." + region + ".amazonaws.com"
	}
	originURL, err := url.Parse(originEndpoint)
	if err != nil {
		return nil, fmt.Errorf("invalid S3 origin endpoint")
	}
	originTransport := http.DefaultTransport.(*http.Transport).Clone()
	if cfg.CACertPath != "" {
		originTransport, err = s3PurgeTransport(cfg.CACertPath)
		if err != nil {
			return nil, err
		}
	}
	originTransport.DisableCompression = true
	readTransport := http.DefaultTransport.(*http.Transport).Clone()
	readTransport.DisableCompression = true
	readTransport.ResponseHeaderTimeout = 30 * time.Second
	// The Worker allow-list uses the node's public IPv4 address. Do not let a
	// dual-stack node unexpectedly leave via its unlisted IPv6 address.
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	readTransport.DialContext = func(ctx context.Context, _, address string) (net.Conn, error) {
		return dialer.DialContext(ctx, "tcp4", address)
	}
	proxyError := func(w http.ResponseWriter, _ *http.Request, _ error) {
		http.Error(w, "S3 upstream request failed", http.StatusBadGateway)
	}
	origin := &httputil.ReverseProxy{
		Transport:    originTransport,
		ErrorHandler: proxyError,
		Rewrite: func(p *httputil.ProxyRequest) {
			p.SetURL(originURL)
			p.Out.Host = originURL.Host
			p.Out.Header.Del("Authorization")
			p.Out.Header.Del("X-Amz-Security-Token")
			if p.Out.Header.Get("X-Amz-Content-Sha256") == "" {
				p.Out.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
			}
			p.Out = signer.SignV4(*p.Out, cfg.AccessKeyID, cfg.SecretAccessKey, cfg.SessionToken, region)
		},
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen for S3 read routing: %w", err)
	}
	token := rand.Text()
	var failedReads sync.Map
	handler := http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		parts := strings.SplitN(strings.TrimPrefix(request.URL.Path, "/"), "/", 3)
		if len(parts) < 2 || subtle.ConstantTimeCompare([]byte(parts[0]), []byte(token)) != 1 || parts[1] != cfg.Bucket {
			http.Error(w, "Forbidden", http.StatusForbidden)
			return
		}
		key := ""
		if len(parts) == 3 {
			key = parts[2]
		}
		inScope := func(key string) bool {
			for _, root := range roots {
				if exactS3RepositoryKey(root, key) {
					return true
				}
			}
			return false
		}
		listPrefix := request.URL.Query().Get("prefix")
		listInScope := false
		for _, root := range roots {
			if strings.HasPrefix(listPrefix, strings.TrimSuffix(root, "/")+"/") {
				listInScope = true
			}
		}
		// Reject traversal and restrict object operations and list prefixes to
		// this server's configured and historical repository roots.
		if (key != "" && (path.Clean(key) != strings.TrimSuffix(key, "/") || !inScope(key))) ||
			(key == "" && request.Method == http.MethodGet && !listInScope) ||
			(key == "" && request.Method != http.MethodGet && request.Method != http.MethodHead) {
			http.Error(w, "Forbidden", http.StatusForbidden)
			return
		}
		forward := request.Clone(request.Context())
		forward.URL.RawPath = ""
		if key != "" && (request.Method == http.MethodGet || request.Method == http.MethodHead) && request.URL.RawQuery == "" {
			if _, failed := failedReads.Load(key); !failed {
				if serveRusticS3Read(w, forward, readURL, key, readTransport, func() {
					failedReads.Store(key, struct{}{})
				}) {
					return
				}
			}
			// Cloudflare is preferred; a failed fetch is retried against B2
			// before any headers or body have been sent to Rustic.
		}
		forward.URL.Path = "/" + cfg.Bucket
		if len(parts) == 3 {
			forward.URL.Path += "/" + key
		}
		origin.ServeHTTP(w, forward)
	})
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	proxy := &rusticS3ReadProxy{
		endpoint:   "http://" + listener.Addr().String() + "/" + token,
		server:     server,
		transports: []*http.Transport{originTransport, readTransport},
	}
	go func() { _ = server.Serve(listener) }()
	return proxy, nil
}

func (p *rusticS3ReadProxy) Close() error {
	err := p.server.Close()
	for _, transport := range p.transports {
		transport.CloseIdleConnections()
	}
	return err
}

// serveRusticS3Read returns false when the origin should be tried instead.
// A failed upstream body aborts this response and sends subsequent retries of
// the same object to S3, without buffering or mixing two upstream responses.
func serveRusticS3Read(w http.ResponseWriter, request *http.Request, base *url.URL, key string, transport http.RoundTripper, failedRead func()) bool {
	upstream := request.Clone(request.Context())
	target := *base
	target.Path = strings.TrimRight(base.Path, "/") + "/" + key
	target.RawPath = ""
	upstream.URL = &target
	upstream.RequestURI = ""
	upstream.Host = target.Host
	// The Worker uses its own B2 credentials. Only forward read semantics.
	upstream.Header = make(http.Header)
	for _, name := range []string{"Range", "If-Match", "If-None-Match", "If-Modified-Since", "If-Unmodified-Since"} {
		if value := request.Header.Get(name); value != "" {
			upstream.Header.Set(name, value)
		}
	}
	upstream.Header.Set("Accept-Encoding", "identity")
	response, err := transport.RoundTrip(upstream)
	if err != nil {
		return false
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 ||
		(request.Header.Get("Range") != "" && (response.StatusCode != http.StatusPartialContent || response.Header.Get("Content-Range") == "")) {
		return false
	}
	// Drop hop-by-hop response headers before streaming through the local hop.
	for _, name := range strings.Split(response.Header.Get("Connection"), ",") {
		response.Header.Del(strings.TrimSpace(name))
	}
	for _, name := range []string{"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "TE", "Trailer", "Transfer-Encoding", "Upgrade"} {
		response.Header.Del(name)
	}
	for name, values := range response.Header {
		w.Header()[name] = values
	}
	w.WriteHeader(response.StatusCode)
	body := &rusticS3ReadBody{Reader: response.Body}
	if _, err := io.Copy(w, body); err != nil {
		// A downstream disconnect is not evidence of a failed Worker body.
		if body.readErr != nil && request.Context().Err() == nil {
			failedRead()
		}
		panic(http.ErrAbortHandler)
	}
	return true
}

// Record upstream failures separately from errors writing to the local client.
type rusticS3ReadBody struct {
	io.Reader
	readErr error
}

func (body *rusticS3ReadBody) Read(buffer []byte) (int, error) {
	n, err := body.Reader.Read(buffer)
	if err != nil && err != io.EOF {
		body.readErr = err
	}
	return n, err
}
