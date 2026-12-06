package client

import (
	"crypto/tls"
	"crypto/x509"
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
		caPool := x509.NewCertPool()
		if !caPool.AppendCertsFromPEM(cfg.CaCert) {
			return nil, errors.New("failed to append CA cert")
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

func isZeroTLS(cfg *config.TLS) bool {
	if cfg == nil {
		return true
	}
	return !cfg.SkipVerify &&
		len(cfg.CaCert) == 0 &&
		len(cfg.Cert) == 0 &&
		len(cfg.Key) == 0
}
