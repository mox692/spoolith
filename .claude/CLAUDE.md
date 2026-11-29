# CLAUDE.md

## Code comments

- Do not write comments that merely describe what the code does. The code already says that.
- Add a comment only where the code is hard to understand, and explain the intent (the "why"), not the mechanics.
- Keep comments simple and concise.
- Public structs and public fns should have a doc comment, but it should be short by default. Structs and fns that play a key role in the crate may have a detailed comment explaining their intent.
- Every `unsafe` block must have a `// SAFETY:` comment explaining why the usage is sound.
- Don't refer to design document. The comment should be self-contained.

## Before committing

- Run the same checks as the CI `lint` job and fix any failure before committing:
  - `cargo fmt --check` (run `cargo fmt` to fix)
  - `cargo clippy --all-targets -- -D warnings`
  - `cargo clippy --all-targets --features metrics -- -D warnings`
  - `cargo doc --no-deps` and `cargo doc --no-deps --features metrics`

## Commit messages

- Do not add `Co-Authored-By` lines to commit messages.
- You don't have to generate a message body; a one-line title is fine.
  - Refer to existing commit messages.
- Don't refer to design document. The commit message should be self-contained.
