package config

import "testing"

// validConfig returns a configuration that passes Validate.
func validConfig() Config {
	return Config{
		Server:    ServerConfig{Port: 8080},
		Mongo:     MongoConfig{URI: "mongodb://localhost:27017", DB: "cachepilot"},
		Cache:     CacheConfig{Policy: "lru", Capacity: 250, RuleMinFrequency: 6},
		MLService: MLServiceConfig{GRPCAddr: "localhost:50051", TimeoutMs: 8},
		Logging:   LoggingConfig{Path: "service.jsonl"},
	}
}

// TestValidateAcceptsEveryPolicy checks that all five policies pass.
func TestValidateAcceptsEveryPolicy(t *testing.T) {
	for _, policy := range []string{"lru", "lfu", "ml", "rule", "none"} {
		cfg := validConfig()
		cfg.Cache.Policy = policy
		if err := cfg.Validate(); err != nil {
			t.Errorf("policy %q rejected: %v", policy, err)
		}
	}
}

// TestValidateRejectsUnknownPolicy checks that a policy outside the
// list is still refused.
func TestValidateRejectsUnknownPolicy(t *testing.T) {
	cfg := validConfig()
	cfg.Cache.Policy = "fifo"
	if err := cfg.Validate(); err == nil {
		t.Fatal("policy \"fifo\" was accepted")
	}
}

// TestPolicyEnvOverride checks that CACHEPILOT_CACHE_POLICY reaches the
// configuration.
func TestPolicyEnvOverride(t *testing.T) {
	t.Setenv("CACHEPILOT_CACHE_POLICY", "none")
	cfg := validConfig()
	applyEnvOverrides(&cfg)
	if cfg.Cache.Policy != "none" {
		t.Fatalf("policy = %q, want none", cfg.Cache.Policy)
	}
}

// TestValidateRejectsRuleThresholdBelowOne checks that the rule needs at
// least one request in the last minute.
func TestValidateRejectsRuleThresholdBelowOne(t *testing.T) {
	cfg := validConfig()
	cfg.Cache.RuleMinFrequency = 0
	if err := cfg.Validate(); err == nil {
		t.Fatal("rule_min_frequency 0 was accepted")
	}
}

// TestRuleThresholdEnvOverride checks that CACHEPILOT_CACHE_RULE_MIN_FREQUENCY
// reaches the configuration.
func TestRuleThresholdEnvOverride(t *testing.T) {
	t.Setenv("CACHEPILOT_CACHE_RULE_MIN_FREQUENCY", "4")
	cfg := validConfig()
	applyEnvOverrides(&cfg)
	if cfg.Cache.RuleMinFrequency != 4 {
		t.Fatalf("rule_min_frequency = %d, want 4", cfg.Cache.RuleMinFrequency)
	}
}
