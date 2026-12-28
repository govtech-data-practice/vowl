# Contributing to vowl

Thank you for your interest in contributing to `vowl`! We welcome contributions from the community and are grateful for any help you can provide.

## 📋 Table of Contents

- [Branching & Workflow Strategy](#branching--workflow-strategy)
- [Code of Conduct](#code-of-conduct)
- [Getting Started](#getting-started)
- [Development Setup](#development-setup)
- [How to Contribute](#how-to-contribute)
- [Coding Standards](#coding-standards)
- [Testing](#testing)
- [Release Workflow](#release-workflow)
- [Submitting Changes](#submitting-changes)
- [Reporting Issues](#reporting-issues)

## 🔀 Branching & Workflow Strategy

To maintain quality and consistency, this repository follows an issue-first, fork-and-PR workflow.

1.  **Open an issue first:** describe the bug, feature, or improvement before writing code. This allows maintainers to triage, discuss scope, and avoid duplicate work.
2.  **Fork & branch:** fork the repository, then create a feature branch (e.g. `feature/your-feature-name` or `fix/issue-description`) from `main`.
3.  **Submit a Pull Request:** open a PR against `main` that references the issue (e.g. `Closes #42`). CI must pass and at least one maintainer must approve before merge.
4.  **Keep your fork in sync:** pull from `upstream main` regularly to stay current with the latest changes and security patches.

## 📜 Code of Conduct

By participating in this project, you agree to maintain a respectful and inclusive environment. Please:

- Be respectful and considerate in all interactions
- Welcome newcomers and help them get started
- Focus on constructive feedback
- Accept responsibility for your mistakes and learn from them

## 🚀 Getting Started

Before contributing, please:

1. **Fork the repository** and clone your fork
2. **Set up the development environment** using the instructions in this document
3. **Create a new branch** for your changes

## 🛠️ Development Setup

The Makefile is the canonical source for local development commands. If a README example and a Make target ever diverge, follow the Make target.

### Prerequisites

- Install `uv`
- Install Python 3.11 or newer
- Fork and clone this repository

### Clone the Repository

```bash
git clone https://github.com/<your-username>/vowl.git
cd vowl
git remote add upstream https://github.com/govtech-data-practice/vowl.git
```

### Install Development Dependencies

For standard contributor setup:

```bash
make install-dev
```

This uses the Makefile target that runs:

```bash
uv sync --group dev
```

If you need all optional dependencies as well:

```bash
make install-all
```

### Common Development Commands

Run tests:

```bash
make test
```

Format code:

```bash
make format-fix
```

Run lint checks:

```bash
make lint
```

Run type checking:

```bash
make typecheck
```

Run all code quality checks (format + lint + typecheck):

```bash
make check
```

Run security scan:

```bash
make security-scan
```

Run dependency vulnerability audit:

```bash
make security-audit
```

Run all checks and tests:

```bash
make verify
```

Clean build artifacts:

```bash
make clean
```

## 🤝 How to Contribute

### Types of Contributions

We welcome several types of contributions:

- **Bug fixes**: Found a bug? Submit a fix!
- **New features**: Have an idea? Implement it!
- **Documentation**: Improve docs, add examples, fix typos
- **New executors**: Add support for new DataFrame types
- **New integrations**: Add platform-specific utilities
- **Test improvements**: Add test coverage or improve existing tests

## 📝 Coding Standards

### Python Style

- Follow [PEP 8](https://pep8.org/) style guidelines
- Use meaningful variable and function names
- Add docstrings to all public functions and classes
- Keep functions focused and single-purpose

### Docstring Format

Use Google-style docstrings:

```python
def validate_data(df, contract_path: str, table_name: str = None):
    """Validates a DataFrame against a data contract.

    Args:
        df: The DataFrame to validate (pandas or Spark).
        contract_path: Path to the YAML contract file.
        table_name: Optional override for the table name in SQL queries.

    Returns:
        ValidationResult: An object containing validation results and methods.

    Raises:
        ValueError: If the DataFrame type is not supported.
    """
```

### Type Hints

Use type hints for function signatures:

```python
from typing import Optional, List, Dict

def process_rules(rules: List[Dict], table_name: str) -> Optional[str]:
    ...
```

### Commit Messages

Write clear, descriptive commit messages:

- Use the imperative mood ("Add feature" not "Added feature")
- Keep the first line under 72 characters
- Reference issues when applicable

**Examples:**

```
Add Polars DataFrame executor support

Fix null handling in resale_price validation

Update README with new API examples (#42)
```

## 🧪 Testing

### Running Tests

Before submitting changes, ensure the automated test suite passes:

```bash
make test
```

The underlying command is:

```bash
uv run pytest tests/
```

### CI Test Scope

The GitHub Actions CI workflow uses the `lean-ci-test` dependency group instead of the full `dev` environment:

```bash
uv sync --group lean-ci-test
```

This is intentional. CI is meant to catch core regressions quickly, but it does **not** represent the full backend matrix. In particular:

- Optional Ibis backends such as MySQL, MSSQL, and Oracle are not installed in the default CI job
- Backend integration tests that require missing connectors are skipped rather than provisioned in CI
- Some integrations also need host-level tools or drivers beyond Python packages (for example Docker, database client libraries, or ODBC drivers)

If your change affects backend-specific behavior, connector-specific SQL generation, or cross-database execution paths, validate it locally with the fuller dependency set:

```bash
make install-dev
make test
```

Use `make install-all` if your change also depends on optional extras outside the default development setup.

You can still run targeted scripts or tests manually when needed:

```bash
# Run the basic usage example
python examples/basic_usage.py

# Run a specific test file
uv run pytest tests/test_usage_patterns.py
```

### Writing Tests

When adding new features:

1. Add test cases that cover the new functionality
2. Include edge cases (null values, empty DataFrames, etc.)
3. Test both pandas and Spark implementations where applicable

### Test Data

- Use the existing `tests/hdb_resale/HDBResaleWithErrors.csv` for testing when possible
- For new test data, keep files small and representative
- Document any new test data files

## 🚢 Release Workflow

vowl releases a patch every night that something users install has changed, and a maintainer releases minors by hand.

### Which PRs release

A merged PR is in the next nightly patch if it changes what users install:

- any file under `src/`, or `MANIFEST.in`
- the `[project]` or `[build-system]` tables of `pyproject.toml`: dependencies and their bounds, extras, `requires-python`, build requirements.

Changes only to `[dependency-groups]` or `[tool.*]`, docs, examples, CI and `uv.lock` don't release on their own. When a release happens, its notes list every PR merged since the last release, starting with the ones that changed the package. The **Release preview** check on each PR says whether it will release.

**The PR title is the release note**, so write it for users, for example "Fix crash when a contract has no schema". Notes for the next minor go under `## [Unreleased]` in `CHANGELOG.md`.

### Nightly patch releases

At 00:00 UTC (08:00 Singapore time), [`nightly-release.yml`](.github/workflows/nightly-release.yml) finds the newest commit on `main` that passed CI. If PRs that change the package have merged since the latest release, it builds that commit as the next patch (`v0.2.0` gives `v0.2.1`), publishes it to PyPI, and creates its GitHub Release and tag with the PR titles as the notes. Nights without such PRs release nothing.

To release an urgent fix without waiting for midnight, run **Nightly release** from the Actions tab (**Run workflow**). It does exactly what the nightly run does.

Run `make release-preview` to see what the next patch would contain. It works offline, so it doesn't check labels, CI or GitHub Releases.

The workflow stores no secrets. PyPI trusts it through [Trusted Publishing](https://docs.pypi.org/trusted-publishers/), and it creates the tag with the workflow's own `GITHUB_TOKEN`. Only tags that have a GitHub Release count as releases, so a tag pushed by hand is ignored and publishes nothing.

### Holding a release for approval

Add the `hold-release` label to a PR that shouldn't ship without a maintainer's say-so, such as a breaking change.

- While a held PR is unreleased, the nightly run pauses at **Review deployments** in the `release-approval` environment and notifies its reviewers.
- PRs keep merging while it waits. When a reviewer approves it, it releases everything merged so far, as a **patch**. The next batch starts from that release, so releases go back to being automatic.
- Only one run waits at a time. Later runs queue behind it, and only the newest queued run is kept.
- During a hold, security fixes wait too. If one is urgent, approve the waiting run early.
- To release a held breaking change as a minor instead, reject the waiting run and release the minor (below).
- A waiting run fails after 30 days. The next nightly run starts a fresh one.

### Releasing a minor

Minors (0.2.0, 0.3.0, ...) are only ever released by hand.

1. **Update `CHANGELOG.md` in a PR:** rename the `[Unreleased]` section to `[X.Y.0] - YYYY-MM-DD`, add a fresh empty `[Unreleased]` section above it, and update the comparison links at the bottom of the file. Merge it.
2. **Run the release** once that PR's CI on `main` has passed: in the Actions tab, open **Nightly release**, choose **Run workflow**, and set **kind** to `minor`. Run `make release-preview KIND=minor` first to check it.
3. **Approve it.** A minor always waits for a reviewer in the `release-approval` environment.

The GitHub Release uses that CHANGELOG section. The run fails if `CHANGELOG.md` on `main` has no section for the minor. The next nightly run releases 0.2.1 from it. If a patch run is already waiting for approval, reject it first, or the minor queues behind it and a later nightly run can replace it.

### Fixing a vulnerable dependency

`uv.lock` never reaches users. Their installer picks vowl's dependencies from the ranges in `[project]` in `pyproject.toml`. Dependabot's security PRs only update `uv.lock`, which fixes vowl's own CI and development but not users. When a vulnerability affects users, open a PR that raises the dependency's lower bound to the first fixed version, for example `pillow>=12.1.1`, and no further. It ships in that night's patch, or straight away with a manual run.

### If a release is bad

Yank it on PyPI (the project's **Manage** page, then the release, then **Yank**), note it on its GitHub Release, and merge the fix. The next nightly or manual run releases the next patch. Versions are never reused.

### Build and validate locally

```bash
make release-check
```

This builds the distribution and runs Twine validation, as the release workflow does.

## 📤 Submitting Changes

### Pull Request Process

1. **Sync your fork** with the latest upstream changes:

   ```bash
   git fetch upstream
   git rebase upstream/main
   ```

2. **Create a feature branch:**

   ```bash
   git checkout -b feature/your-feature-name
   ```

3. **Make your changes** and commit them with clear messages

4. **Push your branch** to your fork:

   ```bash
   git push origin feature/your-feature-name
   ```

5. **Open a Pull Request** against the `main` branch, referencing the related issue (e.g. `Closes #42`)

### PR Guidelines

- **Title**: Write it for users, because it becomes the release note
- **Description**: Explain what changes you made and why, and link the related issue
- **Testing**: Describe how you tested your changes
- **Screenshots**: Include output examples if applicable
- **Breaking Changes**: Clearly note any breaking changes, and add the `hold-release` label (see [Holding a release for approval](#holding-a-release-for-approval))

### PR Checklist

Before submitting, ensure:

- [ ] Code follows the project's style guidelines
- [ ] Documentation is updated (if applicable)
- [ ] All CI checks pass
- [ ] Commit messages are clear and descriptive
- [ ] PR description links to the related issue

## 🐛 Reporting Issues

### Bug Reports

When reporting bugs, please include:

1. **Environment details**: Python version, OS, package versions
2. **Steps to reproduce**: Minimal code example to reproduce the issue
3. **Expected behavior**: What you expected to happen
4. **Actual behavior**: What actually happened
5. **Error messages**: Full traceback if applicable

### Feature Requests

For feature requests, please describe:

1. **Use case**: Why do you need this feature?
2. **Proposed solution**: How do you envision it working?
3. **Alternatives**: Any workarounds you've considered?

## ❓ Questions?

If you have questions about contributing:

- Check existing issues and discussions
- Open a new issue with the "question" label
- Reach out to the maintainers

---

Thank you for contributing to `vowl`! Your efforts help make data quality validation better for everyone.
