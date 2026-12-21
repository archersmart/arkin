package server

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"
	openapicommon "k8s.io/kube-openapi/pkg/common"
	"k8s.io/kube-openapi/pkg/validation/spec"
)

func pickFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())
	return port
}

func minimalOpenAPIDefs(_ openapicommon.ReferenceCallback) map[string]openapicommon.OpenAPIDefinition {
	empty := openapicommon.OpenAPIDefinition{
		Schema: spec.Schema{SchemaProps: spec.SchemaProps{Type: []string{"object"}}},
	}
	return map[string]openapicommon.OpenAPIDefinition{
		"io.k8s.apimachinery.pkg.version.Info":                       empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.APIGroup":              empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.APIGroupList":          empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.APIResourceList":       empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.APIVersions":           empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.Status":                empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.WatchEvent":            empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.DeleteOptions":         empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.ObjectMeta":            empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.ListMeta":              empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.Patch":                 empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.Table":                 empty,
		"io.k8s.apimachinery.pkg.apis.meta.v1.PartialObjectMetadata": empty,
		"k8s.io/apimachinery/pkg/version.Info":                       empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.APIGroup":              empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.APIGroupList":          empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.APIResourceList":       empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.APIVersions":           empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.Status":                empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.WatchEvent":            empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.DeleteOptions":         empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.ObjectMeta":            empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.ListMeta":              empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.Patch":                 empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.Table":                 empty,
		"k8s.io/apimachinery/pkg/apis/meta/v1.PartialObjectMetadata": empty,
	}
}

func newTestServerConfig(t *testing.T) *Config {
	t.Helper()
	opts := DefaultOpts()
	// Use an isolated temporary cert directory so tests never pollute the working tree.
	opts.SecureServing.ServerCert.CertDirectory = t.TempDir()
	opts.SecureServing.BindAddress = net.ParseIP("127.0.0.1")

	return &Config{
		Name:            "arkin-test",
		Version:         "v0.1.0",
		HTTPListenPort:  pickFreePort(t),
		HTTPSListenPort: pickFreePort(t),
		OpenAPIConfig:   minimalOpenAPIDefs,
		DefaultOptions:  opts,
	}
}

func TestServerDefaultCertIsECDSAP256AndRespectsCertDirectory(t *testing.T) {
	cfg := newTestServerConfig(t)
	certDir := cfg.DefaultOptions.SecureServing.ServerCert.CertDirectory

	srv, err := New(cfg)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	_ = srv.Handler(ctx)
	require.NotNil(t, srv.Loopback)
	require.NotEmpty(t, srv.Loopback.CAData)

	// Connect over real TLS to the HTTPS listener and inspect the presented serving certificate.
	certPath := filepath.Join(certDir, "apiserver.crt")
	keyPath := filepath.Join(certDir, "apiserver.key")
	require.FileExists(t, certPath)
	require.FileExists(t, keyPath)

	servingCertPEM, err := os.ReadFile(certPath)
	require.NoError(t, err)

	pool := x509.NewCertPool()
	require.True(t, pool.AppendCertsFromPEM(servingCertPEM))

	hostPort := fmt.Sprintf("127.0.0.1:%d", cfg.HTTPSListenPort)
	conn, err := tls.Dial("tcp", hostPort, &tls.Config{
		RootCAs:    pool,
		ServerName: "127.0.0.1",
	})
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	certs := conn.ConnectionState().PeerCertificates
	require.NotEmpty(t, certs)
	pub, ok := certs[0].PublicKey.(*ecdsa.PublicKey)
	require.True(t, ok, "expected ECDSA public key, got %T", certs[0].PublicKey)
	require.Equal(t, elliptic.P256(), pub.Curve)

	// Starting a second server pointing at the same CertDirectory must reuse the persisted cert.
	cfg2 := newTestServerConfig(t)
	cfg2.DefaultOptions.SecureServing.ServerCert.CertDirectory = certDir
	srv2, err := New(cfg2)
	require.NoError(t, err)
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	_ = srv2.Handler(ctx2)

	reloadedCertPEM, err := os.ReadFile(certPath)
	require.NoError(t, err)
	require.Equal(t, servingCertPEM, reloadedCertPEM, "CertDirectory cert should be reused across restarts")

	// Empty CertDirectory generates an in-memory ECDSA P-256 cert without writing files.
	cfgMem := newTestServerConfig(t)
	cfgMem.DefaultOptions.SecureServing.ServerCert.CertDirectory = ""
	srvMem, err := New(cfgMem)
	require.NoError(t, err)
	require.NotNil(t, cfgMem.DefaultOptions.SecureServing.ServerCert.GeneratedCert)
	memCertPEM, _ := cfgMem.DefaultOptions.SecureServing.ServerCert.GeneratedCert.CurrentCertKeyContent()
	require.NotEmpty(t, memCertPEM)
	_ = srvMem
}

func TestServerDisableOpenAPIV2(t *testing.T) {
	t.Run("default enables OpenAPI v2", func(t *testing.T) {
		cfg := newTestServerConfig(t)
		srv, err := New(cfg)
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_ = srv.Handler(ctx)

		require.NotNil(t, srv.GenericAPIServer.StaticOpenAPISpec)

		httpClient, err := rest.HTTPClientFor(srv.Loopback)
		require.NoError(t, err)
		resp, err := httpClient.Get(srv.Loopback.Host + "/openapi/v2")
		require.NoError(t, err)
		defer func() { _ = resp.Body.Close() }()
		require.Equal(t, http.StatusOK, resp.StatusCode)
	})

	t.Run("DisableOpenAPIV2 skips v2 while keeping v3", func(t *testing.T) {
		cfg := newTestServerConfig(t)
		cfg.DisableOpenAPIV2 = true
		srv, err := New(cfg)
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_ = srv.Handler(ctx)

		require.Nil(t, srv.GenericAPIServer.StaticOpenAPISpec)

		httpClient, err := rest.HTTPClientFor(srv.Loopback)
		require.NoError(t, err)

		respV2, err := httpClient.Get(srv.Loopback.Host + "/openapi/v2")
		require.NoError(t, err)
		defer func() { _ = respV2.Body.Close() }()
		require.Equal(t, http.StatusNotFound, respV2.StatusCode)

		respV3, err := httpClient.Get(srv.Loopback.Host + "/openapi/v3")
		require.NoError(t, err)
		defer func() { _ = respV3.Body.Close() }()
		require.Equal(t, http.StatusOK, respV3.StatusCode)
	})
}

func TestServerHandlerDoesNotDeadlockOnCancelOrStartFailure(t *testing.T) {
	t.Run("cancelled context returns promptly", func(t *testing.T) {
		cfg := newTestServerConfig(t)
		cfg.IgnoreStartFailure = true
		srv, err := New(cfg)
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		done := make(chan struct{})
		go func() {
			_ = srv.Handler(ctx)
			close(done)
		}()

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Handler deadlocked when called with already-cancelled context")
		}
	})

	t.Run("start failure with IgnoreStartFailure returns promptly", func(t *testing.T) {
		cfg := newTestServerConfig(t)
		cfg.IgnoreStartFailure = true
		srv, err := New(cfg)
		require.NoError(t, err)

		// Force SecureServingInfo.Serve inside RunWithContext to fail before post-start hooks run.
		if srv.GenericAPIServer.SecureServingInfo.Listener != nil {
			_ = srv.GenericAPIServer.SecureServingInfo.Listener.Close()
		}
		srv.GenericAPIServer.SecureServingInfo.Listener = nil

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		done := make(chan struct{})
		go func() {
			_ = srv.Handler(ctx)
			close(done)
		}()

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Handler deadlocked when RunWithContext failed")
		}
	})
}

func TestServerRunGracefulShutdownDoesNotFatal(t *testing.T) {
	cfg := newTestServerConfig(t)
	srv, err := New(cfg)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t, srv.Run(ctx))

	// Wait briefly until HTTP port is accepting connections.
	httpURL := fmt.Sprintf("http://127.0.0.1:%d/healthz", cfg.HTTPListenPort)
	require.Eventually(t, func() bool {
		resp, err := http.Get(httpURL)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 5*time.Second, 25*time.Millisecond)

	// Cancel context to trigger graceful shutdown; ListenAndServe returns
	// http.ErrServerClosed which must NOT trigger logrus.Fatalf.
	cancel()
	time.Sleep(150 * time.Millisecond)
}
