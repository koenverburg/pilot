package executor

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	"github.com/qf-studio/pilot/internal/logging"
)

// CodexBackend implements Backend for Codex CLI.
type CodexBackend struct {
	config           *CodexConfig
	heartbeatTimeout time.Duration
	log              *slog.Logger

	apiBaseURL   string
	apiAuthToken string
	defaultModel string

	subprocessLimits *SubprocessLimitsConfig
}

// NewCodexBackend creates a new Codex backend.
func NewCodexBackend(config *CodexConfig) *CodexBackend {
	if config == nil {
		config = &CodexConfig{Command: "codex"}
	}
	if config.Command == "" {
		config.Command = "codex"
	}
	return &CodexBackend{
		config:           config,
		heartbeatTimeout: DefaultHeartbeatTimeout,
		log:              logging.WithComponent("executor.codex"),
	}
}

func (b *CodexBackend) SetHeartbeatTimeout(d time.Duration) {
	b.heartbeatTimeout = d
}

func (b *CodexBackend) SetSubprocessLimits(cfg *SubprocessLimitsConfig) {
	b.subprocessLimits = cfg
}

func (b *CodexBackend) SetProviderEnv(baseURL, authToken, model string) {
	b.apiBaseURL = baseURL
	b.apiAuthToken = authToken
	b.defaultModel = model
}

func (b *CodexBackend) Name() string { return BackendTypeCodex }

func (b *CodexBackend) IsAvailable() bool {
	_, err := exec.LookPath(b.config.Command)
	return err == nil
}

func (b *CodexBackend) Execute(ctx context.Context, opts ExecuteOptions) (*BackendResult, error) {
	var args []string
	args = append(args, "exec")

	// session resume: codex exec resume <id>
	if opts.ResumeSessionID != "" && b.config.UseSessionResume {
		args = append(args, "resume", opts.ResumeSessionID)
	}

	// json output
	if b.config.UseJSON {
		args = append(args, "--json")
	}

	// model
	if opts.Model != "" {
		args = append(args, "--model", opts.Model)
	}

	// append extra args
	if b.config != nil && len(b.config.ExtraArgs) > 0 {
		args = append(args, b.config.ExtraArgs...)
	}

	if opts.Prompt != "" {
		args = append(args, opts.Prompt)
	}

	cmd := exec.CommandContext(ctx, b.config.Command, args...)
	cmd.Dir = opts.ProjectPath

	env := append(os.Environ(), "PILOT_EXECUTOR=1")
	if b.apiAuthToken != "" {
		env = append(env, "CODEX_API_KEY="+b.apiAuthToken)
	}
	if b.defaultModel != "" {
		env = append(env, "CODEX_MODEL="+b.defaultModel)
	}
	cmd.Env = env

	b.log.Debug("Starting codex exec", slog.String("command", b.config.Command), slog.Any("args", args))

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("failed to create stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("failed to create stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("failed to start codex exec: %w", err)
	}
	b.log.Debug("codex started", slog.Int("pid", cmd.Process.Pid))

	applyResourceLimits(cmd.Process.Pid, b.subprocessLimits)

	rssSamplerCtx, cancelRSSSampler := context.WithCancel(context.Background())
	rssCh := StartRSSSampler(rssSamplerCtx, cmd.Process.Pid, 10*time.Second)

	result := &BackendResult{}
	stderrOutput := newBoundedBuffer(MaxStderrBufferBytes)
	var wg sync.WaitGroup

	cmdDone := make(chan struct{})
	var lastEventAt atomic.Int64
	lastEventAt.Store(time.Now().UnixNano())

	heartbeatCtx, cancelHeartbeat := context.WithCancel(context.Background())
	defer cancelHeartbeat()
	go func() {
		ticker := time.NewTicker(HeartbeatCheckInterval)
		defer ticker.Stop()
		for {
			select {
			case <-heartbeatCtx.Done():
				return
			case <-cmdDone:
				return
			case <-ticker.C:
				lastNano := lastEventAt.Load()
				lastTime := time.Unix(0, lastNano)
				age := time.Since(lastTime)
				if age > b.heartbeatTimeout {
					b.log.Warn("Heartbeat timeout detected, killing hung process", slog.Int("pid", cmd.Process.Pid), slog.Duration("last_event_age", age), slog.Duration("timeout", b.heartbeatTimeout))
					if opts.HeartbeatCallback != nil {
						opts.HeartbeatCallback(cmd.Process.Pid, age)
					}
					if cmd.Process != nil {
						_ = cmd.Process.Kill()
					}
					return
				}
			}
		}
	}()

	// Watchdog
	if opts.WatchdogTimeout > 0 {
		go func() {
			select {
			case <-cmdDone:
				return
			case <-time.After(opts.WatchdogTimeout):
				if cmd.Process == nil {
					return
				}
				b.log.Warn("Watchdog timeout expired, killing subprocess", slog.Int("pid", cmd.Process.Pid), slog.Duration("watchdog_timeout", opts.WatchdogTimeout))
				if opts.WatchdogCallback != nil {
					opts.WatchdogCallback(cmd.Process.Pid, opts.WatchdogTimeout)
				}
				_ = cmd.Process.Kill()
			}
		}()
	}

	// Read stdout
	wg.Add(1)
	go func() {
		defer wg.Done()
		scanner := bufio.NewScanner(stdout)
		buf := make([]byte, 0, 64*1024)
		scanner.Buffer(buf, 1024*1024)
		for scanner.Scan() {
			line := scanner.Text()
			lastEventAt.Store(time.Now().UnixNano())
			if opts.Verbose {
				fmt.Printf("   %s\n", line)
			}
			event := b.parseStreamEvent(line)
			if opts.EventHandler != nil {
				opts.EventHandler(event)
			}
			if event.Type == EventTypeText && event.Message != "" {
				result.LastAssistantText = event.Message
			}
			if event.Type == EventTypeResult {
				cancelHeartbeat()
				if event.IsError {
					result.Error = event.Message
				} else {
					result.Output = event.Message
					result.SawSuccessResult = true
				}
				cancelHeartbeat()
			}
			if event.SessionID != "" {
				result.SessionID = event.SessionID
			}
			result.TokensInput += event.TokensInput
			result.TokensOutput += event.TokensOutput
			result.CacheCreationInputTokens += event.CacheCreationInputTokens
			result.CacheReadInputTokens += event.CacheReadInputTokens
			if event.Model != "" {
				result.Model = event.Model
			}
		}
	}()

	// Read stderr
	wg.Add(1)
	go func() {
		defer wg.Done()
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			line := sc.Text()
			stderrOutput.WriteLine(line)
			if opts.Verbose {
				fmt.Printf("   [err] %s\n", line)
			}
		}
	}()

	// Context cancel monitor
	go func() {
		select {
		case <-cmdDone:
			return
		case <-ctx.Done():
			if cmd.Process == nil {
				return
			}
			b.log.Warn("Context cancelled, waiting grace period before hard kill", slog.Int("pid", cmd.Process.Pid), slog.Duration("grace_period", GracePeriod))
			select {
			case <-cmdDone:
				return
			case <-time.After(GracePeriod):
				if cmd.Process != nil {
					_ = cmd.Process.Kill()
				}
			}
		}
	}()

	wg.Wait()

	err = cmd.Wait()
	close(cmdDone)

	cancelRSSSampler()
	if rssSample, ok := <-rssCh; ok {
		result.PeakRSSMB = rssSample.PeakMB
		result.FinalRSSMB = rssSample.FinalMB
	}

	if err != nil {
		if result.SawSuccessResult {
			b.log.Info("Recovering success: process exited with error after successful result event (codex)", slog.String("exit_error", err.Error()), slog.String("output_preview", truncate(result.Output, 200)))
			result.Success = true
			return result, nil
		}
		result.Success = false
		stderrStr := stderrOutput.String()
		parsedErr := parseClaudeCodeError(stderrStr, err)
		var ccErr *ClaudeCodeError
		if ce, ok := parsedErr.(*ClaudeCodeError); ok {
			ccErr = ce
		}
		result.Stderr = stderrStr
		if ccErr != nil {
			result.ErrorType = string(ccErr.Type)
			if ccErr.Type == ErrorTypeOOM {
				b.log.Error("codex process OOM-killed", slog.String("error_type", string(ccErr.Type)), slog.String("message", ccErr.Message), slog.String("stderr", ccErr.Stderr))
			} else {
				b.log.Warn("codex execution failed", slog.String("error_type", string(ccErr.Type)), slog.String("message", ccErr.Message), slog.String("stderr", ccErr.Stderr))
			}
			if result.Error == "" {
				result.Error = ccErr.Error()
			}
			return result, ccErr
		}
		return result, parsedErr
	}

	result.Success = true
	result.Stderr = stderrOutput.String()
	return result, nil
}

// parseStreamEvent maps codex jsonl to BackendEvent using StreamEvent
func (b *CodexBackend) parseStreamEvent(line string) BackendEvent {
	event := BackendEvent{Raw: line}
	var se StreamEvent
	if err := json.Unmarshal([]byte(line), &se); err != nil {
		// not json
		event.Type = EventTypeText
		event.Message = line
		return event
	}

	switch se.Type {
	case "system":
		if se.Subtype == "init" {
			event.Type = EventTypeInit
			event.SessionID = se.SessionID
			event.Message = "Codex initialized"
		}
	case "assistant":
		if se.Message != nil {
			for _, block := range se.Message.Content {
				switch block.Type {
				case "tool_use":
					event.Type = EventTypeToolUse
					event.ToolName = block.Name
					event.ToolInput = block.Input
					event.Message = fmt.Sprintf("Using %s", block.Name)
				case "text":
					event.Type = EventTypeText
					event.Message = block.Text
				}
			}
		}
	case "user":
		if se.ToolUseResult != nil {
			event.Type = EventTypeToolResult
			var tr ToolResultContent
			if err := json.Unmarshal(se.ToolUseResult, &tr); err == nil {
				event.ToolResult = tr.Content
				event.IsError = tr.IsError
			}
		}
	case "result":
		event.Type = EventTypeResult
		event.Message = se.Result
		event.IsError = se.IsError
	}

	if se.Usage != nil {
		event.TokensInput = se.Usage.InputTokens
		event.TokensOutput = se.Usage.OutputTokens
		event.CacheCreationInputTokens = se.Usage.CacheCreationInputTokens
		event.CacheReadInputTokens = se.Usage.CacheReadInputTokens
	}
	if se.Model != "" {
		event.Model = se.Model
	}
	return event
}
