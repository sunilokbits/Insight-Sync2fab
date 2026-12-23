#!/usr/bin/env python3
"""
setup_ai_context_mdfile.py
Creates reusable AI/Claude/Copilot context markdown files inside a separate folder named `mdfile`.

Purpose:
- Keep all AI instruction/context files in one folder.
- Save tokens in Claude/Copilot chat by reusing stable project context.
- Help with TDD, bug fixing, feature development, code review, and session handoff.

Usage:
  python setup_ai_context_mdfile.py
  python setup_ai_context_mdfile.py --project-name MyProject
  python setup_ai_context_mdfile.py --project-name MyProject --tech-stack Python Databricks Azure Streamlit
  python setup_ai_context_mdfile.py --force
"""

from pathlib import Path
import argparse
from datetime import datetime


def write_file(path: Path, content: str, force: bool = False) -> None:
    """Create a file safely. Existing files are skipped unless --force is used."""
    if path.exists() and not force:
        print(f"SKIP   {path} already exists. Use --force to overwrite.")
        return

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content.strip() + "\n", encoding="utf-8")
    print(f"CREATE {path}")


def append_gitignore(root: Path) -> None:
    """Add safe local AI entries to .gitignore without overwriting existing content."""
    gitignore_path = root / ".gitignore"
    block = """
# AI local/private files
mdfile/local/
mdfile/*.local.md
.ai-local/
.env
.env.*
!.env.example
""".strip()

    if gitignore_path.exists():
        existing = gitignore_path.read_text(encoding="utf-8", errors="ignore")
        if "mdfile/local/" not in existing:
            gitignore_path.write_text(existing.rstrip() + "\n\n" + block + "\n", encoding="utf-8")
            print("UPDATE .gitignore")
        else:
            print("SKIP   .gitignore already contains AI local entries")
    else:
        write_file(gitignore_path, block, force=True)


def main() -> None:
    parser = argparse.ArgumentParser(description="Create AI context markdown files inside mdfile folder.")
    parser.add_argument("--project-name", default=Path.cwd().name, help="Project name")
    parser.add_argument("--tech-stack", nargs="*", default=[], help="Technology stack values")
    parser.add_argument("--force", action="store_true", help="Overwrite existing files")
    args = parser.parse_args()

    root = Path.cwd()
    md_folder = root / "mdfile"
    prompts_folder = md_folder / "prompts"
    local_folder = md_folder / "local"
    today = datetime.now().strftime("%Y-%m-%d")

    tech_stack = "\n".join([f"- {item}" for item in args.tech_stack]) if args.tech_stack else "- Update this section based on project technology"

    claude_md = f"""
# CLAUDE.md

## Purpose
This file contains reusable AI instructions for this project. Claude, Copilot Chat, Gemini, or any AI coding assistant should read this file before implementing changes.

## Project
- Name: {args.project_name}
- Context folder: mdfile
- Created: {today}

## AI Role
Act as a senior software engineer, solution architect, and code reviewer.

## Core Rules
- Understand the existing code before making changes.
- Make the smallest possible change required to complete the task.
- Do not modify unrelated files.
- Follow existing project structure, naming conventions, and coding style.
- Prefer readable, maintainable, production-ready code.
- Add logging where useful.
- Add type hints where supported by the language.
- Add or update tests when behavior changes.
- Do not expose secrets, tokens, passwords, private keys, or connection strings.
- Do not hardcode environment-specific values.
- Prefer configuration through environment variables or config files.

## Token Saving Rules
- Prefer changed code blocks or git diff instead of full-file rewrites.
- Avoid repeating long explanations unless requested.
- Keep responses focused on the requested task.
- Do not analyze the full repository unless explicitly asked.
- Work file-by-file whenever possible.
- Use files in mdfile folder as stable context instead of relying on long chat history.

## Output Rules
When responding to implementation tasks, follow this format:

1. Short analysis
2. Files to change
3. Code changes or git diff
4. Tests to run

If the user asks for code only, return code only.
If the user asks for concise output, keep the answer short.

## TDD Workflow
For new features or bug fixes, use TDD when practical:

1. Create or update a failing test first.
2. Implement the minimum code required to pass.
3. Run tests or explain which tests should be run.
4. Refactor only after tests pass.
5. Avoid building extra features not requested.

## Bug Fix Workflow
For bug fixing:

1. Reproduce or understand the failure.
2. Identify root cause.
3. Add regression test if possible.
4. Apply minimal fix.
5. Confirm side effects and tests.

## Code Review Checklist
Review code for:

- Correctness
- Security
- Performance
- Maintainability
- Error handling
- Logging
- Test coverage
- Configuration and secrets handling
- Backward compatibility

## Tech Stack
{tech_stack}

## Security Guidelines
- Never print secrets in logs.
- Never commit tokens, passwords, access keys, or certificates.
- Use secret managers for production where applicable.
- Validate inputs before using them in SQL, shell commands, APIs, or file paths.
- Apply least privilege for cloud and database access.

## Common Prompt to Use
Use this prompt in a new chat:

```text
Read all files from mdfile folder.
Follow the project standards.

Task:
<write your task here>

Return only required changes.
```
"""

    architecture_md = f"""
# ARCHITECTURE.md

## Project Name
{args.project_name}

## Purpose
Describe the business and technical purpose of this project.

Example:
- Migration accelerator
- Data engineering utility
- AI-based code review tool
- Reporting application
- API service

## High-Level Architecture
Update this section with actual architecture.

Example:

```text
User / Developer
    |
    v
Frontend / CLI / API
    |
    v
Backend Services
    |
    v
Data Processing / Business Logic
    |
    v
Database / Files / Cloud Services
```

## Main Components
- Frontend: TBD
- Backend: TBD
- Database: TBD
- Cloud Services: TBD
- CI/CD: TBD
- Authentication: TBD
- Logging/Monitoring: TBD

## Folder Structure
Update after repository scan.

```text
project-root/
├── backend/
├── config/
├── tests/
├── docs/
└── mdfile/
```

## Data Flow
1. Input source: TBD
2. Validation layer: TBD
3. Processing layer: TBD
4. Storage/output layer: TBD
5. Monitoring/logging: TBD

## Deployment
- Local development: TBD
- Development environment: TBD
- Test environment: TBD
- Production environment: TBD

## Security Architecture
- Secrets management: TBD
- Authentication: TBD
- Authorization: TBD
- Network restrictions: TBD
- Audit logging: TBD

## Important Constraints
- Constraint 1: TBD
- Constraint 2: TBD
- Constraint 3: TBD

## Architecture Decisions
Add important technical decisions in DECISIONS.md.
"""

    project_summary_md = f"""
# PROJECT_SUMMARY.md

## Current Status
Project context initialized on {today}.

## Project
- Name: {args.project_name}
- AI context folder: mdfile

## Completed
- Created reusable AI context folder structure.
- Created CLAUDE.md for AI instructions.
- Created ARCHITECTURE.md for technical architecture.
- Created PROJECT_SUMMARY.md for current status.
- Created prompt templates for feature, bug fix, review, TDD, and session summary.

## In Progress
- Update project-specific details.
- Add actual architecture.
- Add real technology stack.
- Add current pending tasks.

## Pending
- Review repository structure.
- Add project-specific coding standards.
- Add deployment steps.
- Add test execution commands.
- Add known issues.

## Important Files
- mdfile/CLAUDE.md
- mdfile/ARCHITECTURE.md
- mdfile/PROJECT_SUMMARY.md
- mdfile/DECISIONS.md
- mdfile/BACKLOG.md
- mdfile/HANDOFF.md

## Next Chat Starter
Use this in a new Claude/Copilot chat:

```text
Read all files from mdfile folder.
Follow the project standards.

Task:
<write your task here>

Return only required changes.
```

## Session Update Rule
At the end of any major work, ask AI:

```text
Update mdfile/PROJECT_SUMMARY.md and mdfile/HANDOFF.md with completed work, open issues, files changed, and next steps.
```
"""

    decisions_md = """
# DECISIONS.md

Use this file to track important technical decisions.

## Decision Template

### Decision: <title>
- Date: YYYY-MM-DD
- Status: Proposed / Accepted / Rejected / Superseded
- Context: Why this decision is needed
- Decision: What was decided
- Reason: Why this option was selected
- Impact: What changes because of this decision

## Decisions

### Decision: Store AI context under mdfile
- Status: Accepted
- Context: AI context files should not clutter the project root.
- Decision: Store reusable AI instruction and context files under mdfile folder.
- Reason: Keeps project clean and makes new chat startup simple.
- Impact: New AI chats should start by reading mdfile folder.
"""

    backlog_md = """
# BACKLOG.md

Use this file to track pending items and future enhancements.

## High Priority
- TBD

## Medium Priority
- TBD

## Low Priority
- TBD

## Technical Debt
- TBD

## Ideas
- TBD
"""

    handoff_md = """
# HANDOFF.md

Use this file when starting a new chat or handing over work to another developer.

## Current Objective
TBD

## What Was Completed Recently
- TBD

## Open Issues
- TBD

## Next Steps
1. TBD
2. TBD
3. TBD

## Files Recently Changed
- TBD

## Commands to Run
```bash
# Add project-specific commands here
```

## Notes for Next AI Chat
Read all files from mdfile folder before making changes.
"""

    testing_md = """
# TESTING.md

## Test Strategy
Document testing approach here.

## Unit Tests
- Framework: TBD
- Command: TBD

## Integration Tests
- Framework: TBD
- Command: TBD

## Manual Validation
Steps:
1. TBD
2. TBD
3. TBD

## TDD Rules
- Write failing test first when practical.
- Implement minimum code to pass.
- Refactor only after tests pass.
- Add regression tests for bugs.
"""

    prompt_readme = """
# Prompt Templates

This folder contains reusable prompts for Claude, Copilot Chat, Gemini, or other AI coding assistants.

Recommended usage:

```text
Read all files from mdfile folder.
Use mdfile/prompts/<template>.md.

Task:
<your task>
```
"""

    feature_prompt = """
Read all files from mdfile folder.
Use this feature implementation workflow.

Task:
Implement feature:
<feature description>

Rules:
- Understand existing implementation first.
- Follow architecture and project standards.
- Use TDD if practical.
- Make minimal changes.
- Do not modify unrelated files.
- Return changed files and code changes only.

Expected Output:
1. Short analysis
2. Files to modify
3. Test plan
4. Code changes or git diff
"""

    bug_prompt = """
Read all files from mdfile folder.
Use this bug fix workflow.

Task:
Fix bug:
<bug description>

Rules:
- Identify root cause.
- Add regression test if possible.
- Apply minimal fix.
- Do not modify unrelated files.
- Return changed files and code changes only.

Expected Output:
1. Root cause
2. Files to modify
3. Fix
4. Tests to run
"""

    review_prompt = """
Read all files from mdfile folder.
Review the following code or file:
<file path or pasted diff>

Focus Areas:
- Correctness
- Security
- Performance
- Maintainability
- Error handling
- Logging
- Tests

Expected Output:
- Findings only
- Severity: High / Medium / Low
- Recommended fix
"""

    tdd_prompt = """
Read all files from mdfile folder.
Follow strict TDD.

Task:
<feature or bug description>

Rules:
1. Write one failing test first.
2. Do not write implementation until test is defined.
3. Implement minimum code to pass.
4. Refactor only after tests pass.
5. Keep each step small.

Expected Output for Step 1:
- Test file path
- Test code only
- Command to run test
"""

    session_summary_prompt = """
Create a concise session summary and update mdfile/PROJECT_SUMMARY.md and mdfile/HANDOFF.md.

Include:
- Work completed
- Files changed
- Important decisions
- Open issues
- Next steps
- Commands/tests run

Keep it short and useful for starting a new chat.
"""

    databricks_prompt = """
Read all files from mdfile folder.
Use this prompt for Databricks/Fabric/Snowflake/SQL migration work.

Task:
<write migration task here>

Rules:
- Preserve source SQL intent.
- Clearly mention unsupported syntax.
- Prefer Databricks SQL or PySpark patterns where applicable.
- Add validation approach.
- Add test cases for converted logic.
- Do not guess missing business rules.

Expected Output:
1. Source behavior summary
2. Target implementation approach
3. Conversion code
4. Validation/test plan
"""

    local_readme = """
# Local Notes

Use this folder for private local notes only.
Do not store secrets here.
Do not commit confidential information.
"""

    write_file(md_folder / "CLAUDE.md", claude_md, args.force)
    write_file(md_folder / "ARCHITECTURE.md", architecture_md, args.force)
    write_file(md_folder / "PROJECT_SUMMARY.md", project_summary_md, args.force)
    write_file(md_folder / "DECISIONS.md", decisions_md, args.force)
    write_file(md_folder / "BACKLOG.md", backlog_md, args.force)
    write_file(md_folder / "HANDOFF.md", handoff_md, args.force)
    write_file(md_folder / "TESTING.md", testing_md, args.force)

    write_file(prompts_folder / "README.md", prompt_readme, args.force)
    write_file(prompts_folder / "feature.md", feature_prompt, args.force)
    write_file(prompts_folder / "bug_fix.md", bug_prompt, args.force)
    write_file(prompts_folder / "code_review.md", review_prompt, args.force)
    write_file(prompts_folder / "tdd.md", tdd_prompt, args.force)
    write_file(prompts_folder / "session_summary.md", session_summary_prompt, args.force)
    write_file(prompts_folder / "databricks_migration.md", databricks_prompt, args.force)
    write_file(local_folder / "README.md", local_readme, args.force)

    append_gitignore(root)

    print("\nSUCCESS: AI context setup completed.")
    print(f"Folder created: {md_folder}")
    print("\nUse this prompt in a new chat:")
    print("Read all files from mdfile folder. Follow project standards. Task: <your task>")


if __name__ == "__main__":
    main()
