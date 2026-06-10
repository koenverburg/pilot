package executor

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/qf-studio/pilot/internal/logging"
)

// DroidBackend implements Backend for Factory Droid CLI.
type DroidBackend struct {
	config           *DroidConfig
	heartbeatTimeout time.Duration
	log              *slog.Logger

	apiBaseURL   string
	apiAuthToken string
	defaultModel string

	subprocessLimits *SubprocessLimitsConfig
}

// NewDroidBackend creates a new Droid backend.
func NewDroidBackend(config *DroidConfig) *DroidBackend {
	if config == nil {
		config = &DroidConfig{Command: "droid"}
	}
	if config.Command == "" {
		config.Command = "droid"
	}
	return &DroidBackend{
		config:           config,
		heartbeatTimeout: DefaultHeartbeatTimeout,
		log:              logging.WithComponent("executor.droid"),
	}
}

func (b *DroidBackend) SetHeartbeatTimeout(d time.Duration) {
	b.heartbeatTimeout = d
}

func (b *DroidBackend) SetSubprocessLimits(cfg *SubprocessLimitsConfig) {
	b.subprocessLimits = cfg
}

func (b *DroidBackend) SetProviderEnv(baseURL, authToken, model string) {
	b.apiBaseURL = baseURL
	b.apiAuthToken = authToken
	b.defaultModel = model
}

// Name returns backend identifier
func (b *DroidBackend) Name() string {
	return BackendTypeDroidExec
}

// IsAvailable checks if droid CLI installed
func (b *DroidBackend) IsAvailable() bool {
	_, err := exec.LookPath(b.config.Command)
	return err == nil
}

// Execute runs prompt through droid exec CLI.
func (b *DroidBackend) Execute(ctx context.Context, opts ExecuteOptions) (*BackendResult, error) {
	// Build args: "exec" + flags
	var args []string
	args = append(args, "exec")

	// Input format
	inputFmt := b.config.InputFormat
	if inputFmt == "" {
		inputFmt = "stream-json"
	}
	args = append(args, "--input-format", inputFmt)

	// session resume
	if opts.ResumeSessionID != "" && b.config.UseSessionResume {
		args = append(args, "--session-id", opts.ResumeSessionID)
	}

	// model
	if opts.Model != "" {
		args = append(args, "--model", opts.Model)
	}

	// max turns not officially supported by droid exec flags; map to --reasoning-effort if numeric? skip
	if opts.MaxTurns > 0 {
		// no-op: droid exec doesn't expose --max-turns in help; ignore or map elsewhere
		b.log.Debug("MaxTurns provided but droid exec has no --max-turns flag, ignoring")
	}

	// effort mapping
	if opts.Effort != "" {
		args = append(args, "--reasoning-effort", opts.Effort)
	}

	// enabled/disabled tools
	if len(opts.AllowedTools) > 0 {
		args = append(args, "--enabled-tools", strings.Join(opts.AllowedTools, ","))
	}
	if b.config != nil && len(b.config.DisabledTools) > 0 {
		args = append(args, "--disabled-tools", strings.Join(b.config.DisabledTools, ","))
	}

	// append extra args from config
	if b.config != nil && len(b.config.ExtraArgs) > 0 {
		args = append(args, b.config.ExtraArgs...)
	}

	// finally append prompt as positional argument if present
	if opts.Prompt != "" {
		args = append(args, opts.Prompt)
	}

	cmd := exec.CommandContext(ctx, b.config.Command, args...)
	cmd.Dir = opts.ProjectPath

	// env
	env := append(os.Environ(), "PILOT_EXECUTOR=1")
	if b.apiAuthToken != "" {
		// map provider auth token into FACTORY_API_KEY
		env = append(env, "FACTORY_API_KEY="+b.apiAuthToken)
	}
	if b.defaultModel != "" {
		// not required but set FACTORY_MODEL for clarity
		env = append(env, "FACTORY_MODEL="+b.defaultModel)
	}
	if b.config != nil && b.config.InputFormat != "" {
		env = append(env, "FACTORY_INPUT_FORMAT="+b.config.InputFormat)
	}
	if b.config != nil && b.config.Disable1MContext {
		env = append(env, "DROID_DISABLE_1M_CONTEXT=1")
	}
	if b.config != nil && b.config.MaxOutputTokens > 0 {
		env = append(env, fmt.Sprintf("DROID_MAX_OUTPUT_TOKENS=%d", b.config.MaxOutputTokens))
	}
	cmd.Env = env

	b.log.Debug("Starting droid exec", slog.String("command", b.config.Command), slog.Any("args", args))

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("failed to create stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("failed to create stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("failed to start droid exec: %w", err)
	}
	b.log.Debug("droid started", slog.Int("pid", cmd.Process.Pid))

	applyResourceLimits(cmd.Process.Pid, b.subprocessLimits)

	// RSS sampler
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
			// try parse stream event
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
		scanner := bufio.NewScanner(stderr)
		for scanner.Scan() {
			line := scanner.Text()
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
			b.log.Info("Recovering success: process exited with error after successful result event (droid)", slog.String("exit_error", err.Error()), slog.String("output_preview", truncate(result.Output, 200)))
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
				b.log.Error("droid process OOM-killed", slog.String("error_type", string(ccErr.Type)), slog.String("message", ccErr.Message), slog.String("stderr", ccErr.Stderr))
			} else {
				b.log.Warn("droid execution failed", slog.String("error_type", string(ccErr.Type)), slog.String("message", ccErr.Message), slog.String("stderr", ccErr.Stderr))
			}
			if result.Error == "" {
				result.Error = ccErr.Error()
			}
			return result, ccErr
		}
		// fallback: return generic parsed error
		return result, parsedErr
	}

	result.Success = true
	result.Stderr = stderrOutput.String()
	return result, nil
}

// parseStreamEvent converts droid stream-json to BackendEvent.
func (b *DroidBackend) parseStreamEvent(line string) BackendEvent {
	event := BackendEvent{Raw: line}
	var se StreamEvent
	if err := json.Unmarshal([]byte(line), &se); err != nil {
		// Not valid JSON, return as text
		event.Type = EventTypeText
		event.Message = line
		return event
	}

	switch se.Type {
	case "system":
		if se.Subtype == "init" {
			event.Type = EventTypeInit
			event.SessionID = se.SessionID
			event.Message = "Droid initialized"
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
