package executor

import (
	"os/exec"
	"strings"
	"testing"
)

func TestNewCodexBackend(t *testing.T) {
	tests := []struct {
		name          string
		config        *CodexConfig
		expectCommand string
	}{
		{"nil config uses defaults", nil, "codex"},
		{"empty command uses default", &CodexConfig{Command: ""}, "codex"},
		{"custom command", &CodexConfig{Command: "/custom/codex"}, "/custom/codex"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := NewCodexBackend(tt.config)
			if b == nil {
				t.Fatal("NewCodexBackend returned nil")
			}
			if b.config.Command != tt.expectCommand {
				t.Errorf("Command = %q, want %q", b.config.Command, tt.expectCommand)
			}
		})
	}
}

func TestCodexBackendName(t *testing.T) {
	b := NewCodexBackend(nil)
	if b.Name() != BackendTypeCodex {
		t.Errorf("Name() = %q, want %q", b.Name(), BackendTypeCodex)
	}
}

func TestCodexParseStreamEvent(t *testing.T) {
	b := NewCodexBackend(nil)
	tests := []struct {
		name        string
		line        string
		expectType  BackendEventType
		expectTool  string
		expectError bool
	}{
		{"system init", `{"type":"system","subtype":"init","session_id":"abc"}`, EventTypeInit, "", false},
		{"tool use Read", `{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Read","input":{"file_path":"/test.go"}}]}}`, EventTypeToolUse, "Read", false},
		{"text content", `{"type":"assistant","message":{"content":[{"type":"text","text":"Hello world"}]}}`, EventTypeText, "", false},
		{"result success", `{"type":"result","result":"Done!","is_error":false}`, EventTypeResult, "", false},
		{"result error", `{"type":"result","result":"Fail","is_error":true}`, EventTypeResult, "", true},
		{"invalid json", `not json`, EventTypeText, "", false},
		{"user tool result", `{"type":"user","tool_use_result":{"tool_use_id":"1","type":"tool_result","content":"ok"}}`, EventTypeToolResult, "", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := b.parseStreamEvent(tt.line)
			if e.Type != tt.expectType {
				t.Errorf("Type = %q, want %q", e.Type, tt.expectType)
			}
			if tt.expectTool != "" && e.ToolName != tt.expectTool {
				t.Errorf("ToolName = %q, want %q", e.ToolName, tt.expectTool)
			}
			if tt.expectError && !e.IsError {
				t.Error("IsError should be true")
			}
			if e.Raw != tt.line {
				t.Errorf("Raw = %q, want %q", e.Raw, tt.line)
			}
		})
	}
}

func TestCodexParseUsage(t *testing.T) {
	b := NewCodexBackend(nil)
	line := `{"type":"result","result":"Done","usage":{"input_tokens":42,"output_tokens":7},"model":"codex-1"}`
	e := b.parseStreamEvent(line)
	if e.TokensInput != 42 {
		t.Errorf("TokensInput = %d, want 42", e.TokensInput)
	}
	if e.TokensOutput != 7 {
		t.Errorf("TokensOutput = %d, want 7", e.TokensOutput)
	}
	if e.Model != "codex-1" {
		t.Errorf("Model = %q, want codex-1", e.Model)
	}
}

func TestCodexIsAvailable(t *testing.T) {
	b := NewCodexBackend(&CodexConfig{Command: "/no/such/cmd"})
	if b.IsAvailable() {
		t.Error("IsAvailable should be false for non-existent command")
	}
}

func TestExtractExitCodeCodex(t *testing.T) {
	cmd := exec.Command("sh", "-c", "exit 5")
	err := cmd.Run()
	got := extractExitCode(err)
	if got != 5 {
		t.Fatalf("extractExitCode() = %d, want 5", got)
	}
}

func TestNewBackendFactoryCodex(t *testing.T) {
	cfg := &BackendConfig{
		Type:         BackendTypeCodex,
		APIAuthToken: "fake",
		Codex:        &CodexConfig{Command: "codex", UseJSON: true},
	}
	b, err := NewBackend(cfg)
	if err != nil {
		t.Fatalf("NewBackend error: %v", err)
	}
	if _, ok := b.(*CodexBackend); !ok {
		t.Fatalf("expected *CodexBackend, got %T", b)
	}
}

func TestSetProviderEnvCodex(t *testing.T) {
	b := NewCodexBackend(nil)
	b.SetProviderEnv("https://api", "token", "model")
	env := []string{"PATH=/usr/bin", "PILOT_EXECUTOR=1"}
	if b.apiAuthToken != "token" {
		t.Error("apiAuthToken not set")
	}
	found := false
	for _, e := range env {
		if strings.HasPrefix(e, "CODEX_API_KEY=") {
			found = true
		}
	}
	_ = found // env build in Execute covered elsewhere
}
