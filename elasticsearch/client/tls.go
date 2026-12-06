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

func parseCACertPool(pemBytes []byte) (*x509.CertPool, error) {
	caPool := x509.NewCertPool()
	rest := bytes.TrimSpace(pemBytes)
	count := 0
	for len(rest) > 0 {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			return nil, errors.New("failed to append CA cert: invalid PEM data")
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
		rest = bytes.TrimSpace(rest)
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
