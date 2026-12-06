package client

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"

	"github.com/Trendyol/go-dcp-elasticsearch/config"
	"github.com/Trendyol/go-dcp/logger"
)

func buildTLSConfig(cfg *config.TLS) (*tls.Config, error) {
	if cfg == nil {
		return nil, errors.New("tls config cannot be nil")
	}
	if (len(cfg.Cert) > 0) != (len(cfg.Key) > 0) {
		return nil, errors.New("load client cert: both cert and key must be provided")
	}
	if cfg.SkipVerify {
		logger.Log.Warn("elasticsearch TLS certificate verification is disabled (skipVerify=true)")
	}

	tlsConfig := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: cfg.SkipVerify, //nolint:gosec // Explicitly opt-in via config.TLS.SkipVerify with warning logged above.
	}

	if len(cfg.CaCert) > 0 {
		caPool, err := parseCACertPool(cfg.CaCert)
		if err != nil {
			return nil, err
		}
		tlsConfig.RootCAs = caPool
	}

	if len(cfg.Cert) > 0 {
		cert, err := tls.X509KeyPair(cfg.Cert, cfg.Key)
		if err != nil {
			return nil, fmt.Errorf("load client cert: %w", err)
		}
		tlsConfig.Certificates = []tls.Certificate{cert}
	}

	return tlsConfig, nil
}

var (
	pemBeginMarker = []byte("-----BEGIN ")
	pemEndMarker   = []byte("-----END ")
)

func trimPEMLeadingCommentsAndSpace(data []byte) []byte {
	for {
		data = bytes.TrimLeft(data, " \t\r\n")
		if !bytes.HasPrefix(data, []byte("#")) {
			return data
		}
		nl := bytes.IndexByte(data, '\n')
		if nl < 0 {
			return nil
		}
		data = data[nl+1:]
	}
}

func parseCACertPool(pemBytes []byte) (*x509.CertPool, error) {
	caPool := x509.NewCertPool()
	rest := trimPEMLeadingCommentsAndSpace(pemBytes)
	count := 0
	for len(rest) > 0 {
		block, nextRest := pem.Decode(rest)
		if block == nil {
			return nil, errors.New("failed to append CA cert: invalid PEM data")
		}
		// pem.Decode silently skips malformed leading/middle PEM blocks when a valid
		// block follows; verify the consumed slice held exactly one BEGIN/END pair.
		consumed := rest[:len(rest)-len(nextRest)]
		if bytes.Count(consumed, pemBeginMarker) != 1 || bytes.Count(consumed, pemEndMarker) != 1 {
			return nil, errors.New("failed to append CA cert: malformed PEM block in CA bundle")
		}
		if block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return nil, fmt.Errorf("failed to append CA cert: unexpected PEM block %q", block.Type)
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("failed to append CA cert: %w", err)
		}
		caPool.AddCert(cert)
		count++
		rest = trimPEMLeadingCommentsAndSpace(nextRest)
	}
	if count == 0 {
		return nil, errors.New("failed to append CA cert")
	}
	return caPool, nil
}

func isZeroTLS(cfg *config.TLS) bool {
	if cfg == nil {
		return true
	}
	return !cfg.SkipVerify &&
		len(cfg.CaCert) == 0 &&
		len(cfg.Cert) == 0 &&
		len(cfg.Key) == 0
}
