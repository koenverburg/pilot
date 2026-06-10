package executor

import (
	"os/exec"
	"strings"
	"testing"
)

func TestNewDroidBackend(t *testing.T) {
	tests := []struct {
		name          string
		config        *DroidConfig
		expectCommand string
	}{
		{
			name:          "nil config uses defaults",
			config:        nil,
			expectCommand: "droid",
		},
		{
			name:          "empty command uses default",
			config:        &DroidConfig{Command: ""},
			expectCommand: "droid",
		},
		{
			name:          "custom command",
			config:        &DroidConfig{Command: "/custom/droid"},
			expectCommand: "/custom/droid",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backend := NewDroidBackend(tt.config)
			if backend == nil {
				t.Fatal("NewDroidBackend returned nil")
			}
			if backend.config.Command != tt.expectCommand {
				t.Errorf("Command = %q, want %q", backend.config.Command, tt.expectCommand)
			}
		})
	}
}

func TestDroidBackendName(t *testing.T) {
	b := NewDroidBackend(nil)
	if b.Name() != BackendTypeDroidExec {
		t.Errorf("Name() = %q, want %q", b.Name(), BackendTypeDroidExec)
	}
}

func TestDroidBackendParseStreamEvent(t *testing.T) {
	backend := NewDroidBackend(nil)

	tests := []struct {
		name        string
		line        string
		expectType  BackendEventType
		expectTool  string
		expectError bool
	}{
		{
			name:       "system init",
			line:       `{"type":"system","subtype":"init","session_id":"abc"}`,
			expectType: EventTypeInit,
		},
		{
			name:       "tool use Read",
			line:       `{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Read","input":{"file_path":"/test.go"}}]}}`,
			expectType: EventTypeToolUse,
			expectTool: "Read",
		},
		{
			name:       "text content",
			line:       `{"type":"assistant","message":{"content":[{"type":"text","text":"Hello world"}]}}`,
			expectType: EventTypeText,
		},
		{
			name:       "result success",
			line:       `{"type":"result","result":"Done!","is_error":false}`,
			expectType: EventTypeResult,
		},
		{
			name:        "result error",
			line:        `{"type":"result","result":"Failed","is_error":true}`,
			expectType:  EventTypeResult,
			expectError: true,
		},
		{
			name:       "invalid json",
			line:       `not valid json`,
			expectType: EventTypeText,
		},
		{
			name:       "user tool result",
			line:       `{"type":"user","tool_use_result":{"tool_use_id":"123","type":"tool_result","content":"[main abc1234] commit"}}`,
			expectType: EventTypeToolResult,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event := backend.parseStreamEvent(tt.line)

			if event.Type != tt.expectType {
				t.Errorf("Type = %q, want %q", event.Type, tt.expectType)
			}
			if tt.expectTool != "" && event.ToolName != tt.expectTool {
				t.Errorf("ToolName = %q, want %q", event.ToolName, tt.expectTool)
			}
			if tt.expectError && !event.IsError {
				t.Error("IsError should be true")
			}
			if event.Raw != tt.line {
				t.Errorf("Raw = %q, want %q", event.Raw, tt.line)
			}
		})
	}
}

func TestDroidBackendParseUsageInfo(t *testing.T) {
	backend := NewDroidBackend(nil)

	line := `{"type":"result","result":"Done","usage":{"input_tokens":100,"output_tokens":50},"model":"glm-5"}`
	event := backend.parseStreamEvent(line)

	if event.TokensInput != 100 {
		t.Errorf("TokensInput = %d, want 100", event.TokensInput)
	}
	if event.TokensOutput != 50 {
		t.Errorf("TokensOutput = %d, want 50", event.TokensOutput)
	}
	if event.Model != "glm-5" {
		t.Errorf("Model = %q, want glm-5", event.Model)
	}
}

func TestDroidBackendParseToolInput(t *testing.T) {
	backend := NewDroidBackend(nil)

	line := `{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Bash","input":{"command":"go test ./..."}}]}}`
	event := backend.parseStreamEvent(line)

	if event.ToolName != "Bash" {
		t.Errorf("ToolName = %q, want Bash", event.ToolName)
	}
	if event.ToolInput == nil {
		t.Fatal("ToolInput should not be nil")
	}
	if cmd, ok := event.ToolInput["command"].(string); !ok || cmd != "go test ./..." {
		t.Errorf("ToolInput[command] = %v, want 'go test ./...'", event.ToolInput["command"])
	}
}

func TestDroidBackendIsAvailable(t *testing.T) {
	backend := NewDroidBackend(&DroidConfig{
		Command: "/nonexistent/path/to/droid",
	})

	if backend.IsAvailable() {
		t.Error("IsAvailable() should return false for non-existent command")
	}
}

func TestSetProviderEnvDroid(t *testing.T) {
	b := NewDroidBackend(nil)
	b.SetProviderEnv("https://api.factory.ai", "fk-fake-token", "glm-5")

	// Mirror Execute()'s env build logic for tests
	env := []string{"PATH=/usr/bin", "PILOT_EXECUTOR=1"}
	if b.apiBaseURL != "" {
		env = append(env, "FACTORY_BASE_URL="+b.apiBaseURL)
	}
	if b.apiAuthToken != "" {
		env = append(env, "FACTORY_API_KEY="+b.apiAuthToken)
	}
	if b.defaultModel != "" {
		env = append(env, "FACTORY_MODEL="+b.defaultModel)
	}

	// verify
	foundKey := false
	for _, e := range env {
		if strings.HasPrefix(e, "FACTORY_API_KEY=") {
			foundKey = true
			break
		}
	}
	if !foundKey {
		t.Error("expected FACTORY_API_KEY in env")
	}
}

func TestNewBackendFactoryDroid(t *testing.T) {
	cfg := &BackendConfig{
		Type:         BackendTypeDroidExec,
		APIBaseURL:   "https://api.factory.ai",
		APIAuthToken: "fk-fake-token",
		DefaultModel: "glm-5",
		Droid:        &DroidConfig{Command: "droid"},
	}
	backend, err := NewBackend(cfg)
	if err != nil {
		t.Fatalf("NewBackend() error: %v", err)
	}
	_, ok := backend.(*DroidBackend)
	if !ok {
		t.Fatalf("expected *DroidBackend, got %T", backend)
	}
}

func TestExtractExitCodeDroid(t *testing.T) {
	// ensure helper works as expected
	cmd := exec.Command("sh", "-c", "exit 3")
	err := cmd.Run()
	got := extractExitCode(err)
	if got != 3 {
		t.Fatalf("extractExitCode() = %d, want 3", got)
	}
}
