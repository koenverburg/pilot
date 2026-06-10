Plan: Implement "droid exec" backend

Goal
Add Droid headless CLI backend to executor so Runner can use `droid exec` as alternative to Claude Code.

What `droid exec` provides (from `droid exec --help`)
- CLI command: `droid exec [options] [prompt]`.
- Output formats: default text; supports `--input-format stream-json` and `stream-jsonrpc`.
- Session control: `--session-id` (resume), `--fork` (fork session), `-r/--resume` top-level.
- Model select: `-m/--model <id>`.
- Reasoning effort: `--reasoning-effort` (model-specific), `--auto <level>` autonomy levels.
- Tool control: `--enabled-tools` and `--disabled-tools`.
- Tool discovery: `--list-tools`.
- Mission mode (multi-agent) flags present; requires higher autonomy.
- Auth via FACTORY_API_KEY env var.
- Examples show prompt-from-file (-f) and stdin support.
- CLI appears to stream structured output when `--input-format stream-json` used.

Conclusions from help
- droid exec is compatible style-wise with Claude Code CLI (stream-json support, session resume, model flag, tool enable/disable).
- We can implement Droid backend by adapting Claude Code backend implementation pattern.
- Key parity features likely available: session resume, model routing, tool restrictions, stream-json events.

Implementation approach
- Implement CLI-based backend: internal/executor/backend_droid.go modeled after internal/executor/backend_claudecode.go.
- Use `droid exec --input-format stream-json` for streaming structured events.
- Map droid stream JSON to our BackendEvent / StreamEvent types (reuse Runner.StreamEvent structure where possible).
- Wire auth by setting FACTORY_API_KEY in subprocess env when config.APIAuthToken provided.
- Support flags: --session-id / --fork, --model, --reasoning-effort, --input-format stream-json, --enabled-tools/--disabled-tools, --auto mapping to our AllowedTools/Effort semantics.
- Reuse existing watchdog, heartbeat, bounded stderr buffer, RSS sampler, and error-classification patterns.

Concrete tasks
1) Spec gather (blocking, quick)
   - Run `droid exec --input-format stream-json --list-tools` to capture sample event JSON and tool names (if binary available in CI/dev machine).
   - If binary not available during CI, include sample fixtures in tests.

2) Config additions
   - Add DroidConfig struct to internal/executor/backend.go (fields: Command, ExtraArgs, InputFormat, UseSessionResume, AllowedTools, DisabledTools, MaxOutputTokens, Disable1MContext, AuthEnvName optional).
   - Add BackendTypeDroidExec const and default values in DefaultBackendConfig (Command: "droid", InputFormat: "stream-json", AllowedTools: DefaultAllowedToolsExecution()).

3) Backend implementation
   - Create internal/executor/backend_droid.go.
   - Build command args similar to Claude backend:
     • Always include `exec` subcommand.
     • Use `--input-format stream-json` unless stream-jsonrpc required.
     • Map opts.FromPR / opts.ResumeSessionID → `--session-id` / `--fork` if applicable.
     • Map AllowedTools/MCPConfigPath → `--enabled-tools`/`--disabled-tools` flags.
     • Map Model → `--model` when provided (note: Runner.resolveSelectedModel may skip passing model for claude-code; for droid we should pass when non-empty).
     • Map MaxTurns/Effort → corresponding `--max-turns` / `--reasoning-effort` if supported (help shows `--reasoning-effort` exists).
   - Set env: inherit os.Environ(), append PILOT_EXECUTOR=1, if config.APIAuthToken provided set FACTORY_API_KEY=...
   - Start subprocess with exec.CommandContext, capture stdout/stderr.
   - Reuse bounded stderr buffer, heartbeat monitor, watchdog, RSS sampler.
   - Parse stdout lines as JSON events: implement parseStreamEvent to map droid JSON fields to BackendEvent. Sample mapping:
     • droid assistant/user/result types -> EventTypeText, ToolUse, ToolResult, EventTypeResult as appropriate.
     • Usage fields -> TokensInput/TokensOutput when present.
     • session id -> SessionID field capture.
   - Implement error classification similar to classifyClaudeCodeError but matching droid stderr messages (rate limit, auth errors, session not found, timeout, killed).

4) Backend factory
   - Update internal/executor/backend_factory.go to return NewDroidBackend when config.Type == BackendTypeDroidExec.
   - Add NewDroidBackend constructor mirroring NewClaudeCodeBackend conventions (heartbeat timeout injection, provider env wiring, subprocess limits).

5) Tests
   - Add internal/executor/backend_droid_test.go.
   - Unit tests: parseStreamEvent mapping for sample event fixtures; classifyDroidError for sample stderr strings; factory creation.
   - Integration-like test using e2e/mocks pattern: spawn a small Go program that writes sample stream-json lines to stdout and ensure backend.Execute consumes them and emits expected BackendResult.

6) Runner integration
   - Ensure Runner.resolveSelectedModel passes model to Droid backend appropriately.
   - Ensure self-review/resume flows handle session-id/fork semantics: if opts.ResumeSessionID present, pass `--session-id`.
   - If Droid lacks `--from-pr` semantic, accept reduced resume fidelity.

7) Documentation & config
   - Update docs and configs/pilot.example.yaml to show `executor.type: droid-exec` example and FACTORY_API_KEY notes.
   - Document differences vs claude-code (session resume behavior, autonomy flags mapping, tool control semantics).

8) CI & lint
   - Run `go test ./...`, `make lint`, `make fmt`.

Files to add/modify
- Add: internal/executor/backend_droid.go
- Add: internal/executor/backend_droid_test.go
- Modify: internal/executor/backend.go (DroidConfig, BackendTypeDroidExec)
- Modify: internal/executor/backend_factory.go (NewBackend case)
- Modify: internal/executor/runner.go if StreamEvent mapping requires tweaks
- Modify: DefaultBackendConfig() to include droid defaults
- Add: test fixtures under internal/executor/testdata/droid_stream_* JSON
- Docs: docs/integrations/droid.md or .agent/ notes

Edge cases and unknowns
- Exact stream-json schema for droid events. Assume similar shape to Claude stream-json; plan includes parsing with graceful fallback to text events when JSON unexpected.
- Token usage fields presence not guaranteed. Implement token accounting only when present in events.
- `--enabled-tools` and `--disabled-tools` accept lists; map our AllowedTools by name translation if necessary.
- Autonomy (`--auto`) overlaps with AllowedTools and AllowedActions. Runner needs safe defaults: default read-only behavior unless task explicitly allows write/autonomy.
- Mission mode complexity out of scope initially.

Acceptance criteria
- Executor supports config.Type == "droid-exec" and runs `droid exec` subprocess for tasks.
- Streamed structured events parsed and translated to BackendEvent types.
- Session resume passed via `--session-id` when ResumeSessionID present.
- AllowedTools mapping applied via `--enabled-tools`/`--disabled-tools`.
- FACTORY_API_KEY injected when configured.
- Tests cover parsing, error classification, and basic Execute flow using fixtures/mocks.

Time estimate (after spec confirmed)
- Spec + sample capture: 0.5 day
- Config + factory + scaffolding: 0.5 day
- Backend implementation: 1–2 days
- Tests + fixtures: 1 day
- Docs + CI fixes: 0.5 day
Total: 3.5–4.5 days

Next steps
- Run `droid exec --input-format stream-json --list-tools` to capture real sample events and tools. If available, attach sample output here.
- I will implement backend_droid.go using captured samples and open PR branch.

