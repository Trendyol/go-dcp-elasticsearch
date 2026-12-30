package config

import (
	"testing"
	"time"

	dcpConfig "github.com/Trendyol/go-dcp/config"
	"gopkg.in/yaml.v3"
)

func Test_ApplyDefaults_RetryDefaultsOnlyWhenEnabled(t *testing.T) {
	t.Run("nil_retry_stays_nil_on_default_cluster", func(t *testing.T) {
		c := &Config{Elasticsearch: Elasticsearch{Urls: []string{"http://localhost:9200"}}}
		c.ApplyDefaults()
		if c.Elasticsearch.Retry != nil {
			t.Fatalf("expected nil retry, got %+v", c.Elasticsearch.Retry)
		}
	})

	t.Run("disabled_retry_keeps_zero_values", func(t *testing.T) {
		c := &Config{Elasticsearch: Elasticsearch{
			Urls:  []string{"http://localhost:9200"},
			Retry: &Retry{Enabled: false, MaxRetries: 0},
		}}
		c.ApplyDefaults()
		if c.Elasticsearch.Retry.MaxRetries != 0 {
			t.Fatalf("disabled retry must not be defaulted, got MaxRetries=%d", c.Elasticsearch.Retry.MaxRetries)
		}
		if len(c.Elasticsearch.Retry.RetryOnStatus) != 0 {
			t.Fatalf("disabled retry must not gain RetryOnStatus, got %v", c.Elasticsearch.Retry.RetryOnStatus)
		}
	})

	t.Run("enabled_retry_gets_defaults", func(t *testing.T) {
		c := &Config{Elasticsearch: Elasticsearch{
			Urls:  []string{"http://localhost:9200"},
			Retry: &Retry{Enabled: true},
		}}
		c.ApplyDefaults()
		r := c.Elasticsearch.Retry
		if r == nil {
			t.Fatal("expected retry to be set")
		}
		if r.MaxRetries != 3 {
			t.Fatalf("MaxRetries = %d, want 3", r.MaxRetries)
		}
		if r.InitialInterval != 200*time.Millisecond {
			t.Fatalf("InitialInterval = %v, want 200ms", r.InitialInterval)
		}
		if r.MaxInterval != 5*time.Second {
			t.Fatalf("MaxInterval = %v, want 5s", r.MaxInterval)
		}
		if len(r.RetryOnStatus) != 4 {
			t.Fatalf("RetryOnStatus = %v, want [429 502 503 504]", r.RetryOnStatus)
		}
	})
}

func Test_ApplyDefaults_ClusterInheritsRetry(t *testing.T) {
	c := &Config{Elasticsearch: Elasticsearch{
		Urls:  []string{"http://localhost:9200"},
		Retry: &Retry{Enabled: true, MaxRetries: 7},
		Clusters: map[string]Elasticsearch{
			"analytics": {Urls: []string{"http://localhost:9201"}}, // no retry -> inherits
			"reporting": {Urls: []string{"http://localhost:9202"}, Retry: &Retry{Enabled: true, MaxRetries: 9}},
		},
	}}
	c.ApplyDefaults()

	analytics := c.Elasticsearch.Clusters["analytics"]
	if analytics.Retry == nil || analytics.Retry.MaxRetries != 7 {
		t.Fatalf("analytics must inherit default retry (MaxRetries=7), got %+v", analytics.Retry)
	}

	reporting := c.Elasticsearch.Clusters["reporting"]
	if reporting.Retry == nil || reporting.Retry.MaxRetries != 9 {
		t.Fatalf("reporting must keep its own retry (MaxRetries=9), got %+v", reporting.Retry)
	}
	// explicit block still gets defaults filled for unset fields
	if len(reporting.Retry.RetryOnStatus) != 4 {
		t.Fatalf("reporting retry defaults not applied: %v", reporting.Retry.RetryOnStatus)
	}
}

func Test_ApplyDefaults_ClusterNoInheritWhenDefaultRetryNil(t *testing.T) {
	c := &Config{Elasticsearch: Elasticsearch{
		Urls: []string{"http://localhost:9200"},
		Clusters: map[string]Elasticsearch{
			"analytics": {Urls: []string{"http://localhost:9201"}},
		},
	}}
	c.ApplyDefaults()

	if c.Elasticsearch.Clusters["analytics"].Retry != nil {
		t.Fatal("cluster must not gain retry when default cluster has none")
	}
}

func Test_ApplyDefaults_TunedBatchAndCommitDefaults(t *testing.T) {
	c := &Config{Elasticsearch: Elasticsearch{Urls: []string{"http://localhost:9200"}}}
	c.ApplyDefaults()
	es := c.Elasticsearch
	if es.BatchSizeLimit != 1000 {
		t.Fatalf("BatchSizeLimit = %d, want 1000", es.BatchSizeLimit)
	}
	if es.BatchTickerDuration != time.Second {
		t.Fatalf("BatchTickerDuration = %v, want 1s", es.BatchTickerDuration)
	}
	if es.ConcurrentRequest != 4 {
		t.Fatalf("ConcurrentRequest = %d, want 4", es.ConcurrentRequest)
	}
	if c.Dcp.Checkpoint.Type != "" || c.Dcp.Checkpoint.Interval != 0 {
		t.Fatalf("checkpoint defaults must be left to go-dcp, got type=%q interval=%v",
			c.Dcp.Checkpoint.Type, c.Dcp.Checkpoint.Interval)
	}
	if c.Dcp.Dcp.Config.Priority != dcpConfig.DcpPriorityHigh {
		t.Fatalf("Dcp.Config.Priority = %q, want %q", c.Dcp.Dcp.Config.Priority, dcpConfig.DcpPriorityHigh)
	}

	// Explicit priority and checkpoint settings must be preserved.
	c2 := &Config{Elasticsearch: Elasticsearch{
		Urls: []string{"http://localhost:9200"},
	}}
	c2.Dcp.Checkpoint.Type = "manual"
	c2.Dcp.Checkpoint.Interval = 15 * time.Second
	c2.Dcp.Dcp.Config.Priority = dcpConfig.DcpPriorityLow
	c2.ApplyDefaults()
	if c2.Dcp.Checkpoint.Type != "manual" || c2.Dcp.Checkpoint.Interval != 15*time.Second {
		t.Fatalf("explicit checkpoint settings overwritten: type=%q interval=%v",
			c2.Dcp.Checkpoint.Type, c2.Dcp.Checkpoint.Interval)
	}
	if c2.Dcp.Dcp.Config.Priority != dcpConfig.DcpPriorityLow {
		t.Fatalf("explicit Dcp.Config.Priority overwritten: got %q", c2.Dcp.Dcp.Config.Priority)
	}

	// Whitespace-only priority defaults to high.
	c3 := &Config{Elasticsearch: Elasticsearch{Urls: []string{"http://localhost:9200"}}}
	c3.Dcp.Dcp.Config.Priority = "   "
	c3.ApplyDefaults()
	if c3.Dcp.Dcp.Config.Priority != dcpConfig.DcpPriorityHigh {
		t.Fatalf("whitespace Dcp.Config.Priority = %q, want %q", c3.Dcp.Dcp.Config.Priority, dcpConfig.DcpPriorityHigh)
	}
}

func Test_NormalizeClusterKeyAndClusters(t *testing.T) {
	if got := NormalizeClusterKey("  DEFAULT "); got != "" {
		t.Fatalf("expected empty for reserved default, got %q", got)
	}
	if got := NormalizeClusterKey("  analytics  "); got != "analytics" {
		t.Fatalf("expected trimmed analytics, got %q", got)
	}
	if got := NormalizeClusterKey("   "); got != "" {
		t.Fatalf("expected empty for whitespace, got %q", got)
	}

	empty := &Config{}
	if err := empty.NormalizeElasticsearchClusterKeys(); err != nil {
		t.Fatalf("unexpected error for empty clusters: %v", err)
	}

	valid := &Config{Elasticsearch: Elasticsearch{
		Clusters: map[string]Elasticsearch{
			" eu ": {Urls: []string{"http://eu:9200"}},
		},
	}}
	if err := valid.NormalizeElasticsearchClusterKeys(); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := valid.Elasticsearch.Clusters["eu"]; !ok {
		t.Fatalf("expected normalized key 'eu', got %+v", valid.Elasticsearch.Clusters)
	}

	for _, bad := range []string{"", "   ", "default", "DeFaUlT"} {
		cfg := &Config{Elasticsearch: Elasticsearch{
			Clusters: map[string]Elasticsearch{bad: {Urls: []string{"http://x:9200"}}},
		}}
		if err := cfg.NormalizeElasticsearchClusterKeys(); err == nil {
			t.Fatalf("expected error for reserved/empty key %q", bad)
		}
	}

	padded := " eu "
	dup := &Config{Elasticsearch: Elasticsearch{
		Clusters: map[string]Elasticsearch{
			"eu":   {Urls: []string{"http://eu1:9200"}},
			padded: {Urls: []string{"http://eu2:9200"}},
		},
	}}
	if err := dup.NormalizeElasticsearchClusterKeys(); err == nil {
		t.Fatal("expected duplicate normalized key error")
	}
}

func Test_VersionConflictPolicy_DefaultsInheritanceAndClone(t *testing.T) {
	// Default is strict and inherited by named clusters.
	def := &Config{Elasticsearch: Elasticsearch{
		Urls: []string{"http://localhost:9200"},
		Clusters: map[string]Elasticsearch{
			"analytics": {Urls: []string{"http://localhost:9201"}},
		},
	}}
	def.ApplyDefaults()
	if def.Elasticsearch.VersionConflictPolicy == nil || *def.Elasticsearch.VersionConflictPolicy != VersionConflictPolicyStrict {
		t.Fatalf("root default VersionConflictPolicy = %v, want strict", def.Elasticsearch.VersionConflictPolicy)
	}
	analytics := def.Elasticsearch.Clusters["analytics"]
	if analytics.VersionConflictPolicy == nil || *analytics.VersionConflictPolicy != VersionConflictPolicyStrict {
		t.Fatalf("analytics VersionConflictPolicy = %v, want strict", analytics.VersionConflictPolicy)
	}
	if analytics.VersionConflictPolicy == def.Elasticsearch.VersionConflictPolicy {
		t.Fatal("inherited VersionConflictPolicy must not alias root pointer")
	}

	// YAML unmarshal: root ignore_external inherited by analytics, overridden by explicit strict on critical.
	rawYAML := `
elasticsearch:
  urls: ["http://localhost:9200"]
  versionConflictPolicy: ignore_external
  clusters:
    analytics:
      urls: ["http://es-analytics:9200"]
    critical:
      urls: ["http://es-critical:9200"]
      versionConflictPolicy: strict
`
	var parsed Config
	if err := yaml.Unmarshal([]byte(rawYAML), &parsed); err != nil {
		t.Fatalf("yaml.Unmarshal: %v", err)
	}
	parsed.ApplyDefaults()
	if err := parsed.Validate(); err != nil {
		t.Fatalf("parsed.Validate: %v", err)
	}
	if parsed.Elasticsearch.VersionConflictPolicy == nil || *parsed.Elasticsearch.VersionConflictPolicy != VersionConflictPolicyIgnoreExternal {
		t.Fatalf("root = %v, want ignore_external", parsed.Elasticsearch.VersionConflictPolicy)
	}
	if p := parsed.Elasticsearch.Clusters["analytics"].VersionConflictPolicy; p == nil || *p != VersionConflictPolicyIgnoreExternal {
		t.Fatalf("analytics = %v, want ignore_external", p)
	}
	if p := parsed.Elasticsearch.Clusters["critical"].VersionConflictPolicy; p == nil || *p != VersionConflictPolicyStrict {
		t.Fatalf("critical = %v, want strict", p)
	}

	// Clone deep-copies VersionConflictPolicy pointers on root and clusters.
	cloned := parsed.Clone()
	if cloned.Elasticsearch.VersionConflictPolicy == nil {
		t.Fatal("cloned root VersionConflictPolicy is nil")
	}
	*cloned.Elasticsearch.VersionConflictPolicy = VersionConflictPolicyStrict
	cAnalytics := cloned.Elasticsearch.Clusters["analytics"]
	if cAnalytics.VersionConflictPolicy == nil {
		t.Fatal("cloned analytics VersionConflictPolicy is nil")
	}
	*cAnalytics.VersionConflictPolicy = VersionConflictPolicyStrict
	cloned.Elasticsearch.Clusters["analytics"] = cAnalytics
	if parsed.Elasticsearch.VersionConflictPolicy == nil || *parsed.Elasticsearch.VersionConflictPolicy != VersionConflictPolicyIgnoreExternal {
		t.Fatal("mutating cloned root VersionConflictPolicy mutated original")
	}
	if p := parsed.Elasticsearch.Clusters["analytics"].VersionConflictPolicy; p == nil || *p != VersionConflictPolicyIgnoreExternal {
		t.Fatal("mutating cloned cluster VersionConflictPolicy mutated original")
	}
}
