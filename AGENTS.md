# AGENTS

## Purpose
This file defines collaboration guidelines for human developers and coding agents in this repository.

## Core Rules
- Keep changes minimal and task-focused.
- Do not revert unrelated local modifications.
- Prefer small, reviewable commits.
- Run relevant checks before finishing work.

## Workflow
1. Understand the task and locate impacted files.
2. Implement the smallest correct change.
3. Validate with build/tests for touched areas.
4. Summarize what changed and any follow-up risks.

## Code Style
- Follow existing Rust style and project conventions.
- Avoid adding dependencies unless necessary.
- Add comments only when logic is non-obvious.

## Validation
- Use `cargo build` for compile validation.
- Use targeted tests/examples when relevant.

## Communication
- Report blockers early with concrete error output.
- State assumptions explicitly when requirements are ambiguous.
