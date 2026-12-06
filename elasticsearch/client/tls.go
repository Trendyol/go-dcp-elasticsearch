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
	pemDashRun   = []byte("---")
	pemBeginWord = []byte("BEGIN")
	pemEndWord   = []byte("END")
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

func hasMalformedPEMMarker(trimmed []byte) bool {
	upper := bytes.ToUpper(trimmed)
	for i := 0; i < len(upper); {
		rel := bytes.Index(upper[i:], pemDashRun)
		if rel < 0 {
			return false
		}
		j := i + rel + len(pemDashRun)
		for j < len(upper) && (upper[j] == '-' || upper[j] == ' ' || upper[j] == '\t') {
			j++
		}
		if bytes.HasPrefix(upper[j:], pemBeginWord) || bytes.HasPrefix(upper[j:], pemEndWord) {
			return true
		}
		i = j
	}
	return false
}

func hasMalformedPEMPrefix(prefix []byte) bool {
	for len(prefix) > 0 {
		var line []byte
		if nl := bytes.IndexByte(prefix, '\n'); nl >= 0 {
			line = prefix[:nl]
			prefix = prefix[nl+1:]
		} else {
			line = prefix
			prefix = nil
		}
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 || trimmed[0] == '#' {
			continue
		}
		if hasMalformedPEMMarker(trimmed) {
			return true
		}
	}
	return false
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
		// block follows; reject any non-comment prefix lines containing PEM markers.
		consumed := rest[:len(rest)-len(nextRest)]
		beginHeader := []byte("-----BEGIN " + block.Type + "-----")
		beginIdx := bytes.LastIndex(consumed, beginHeader)
		if beginIdx < 0 || hasMalformedPEMPrefix(consumed[:beginIdx]) {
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
