# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in `vowl`, please report it through [GitHub Security Advisories](https://github.com/govtech-data-practice/vowl/security/advisories/new).

**Please do not report security vulnerabilities through public GitHub issues.**

When reporting, please include:

- A description of the vulnerability
- Steps to reproduce the issue
- The potential impact
- Any suggested fixes (if applicable)

## What to Expect

- **Acknowledgement:** we aim to acknowledge your report within 5 working days.
- **Updates:** we will keep you informed as we investigate and work on a fix.
- **Disclosure:** we follow coordinated disclosure and will agree timing with you before any public disclosure.
- **Fix targets:** once we confirm a report, we aim to merge a fix within 2 working days for critical and high severity issues, and within 7 working days for medium.

## How Fixes Are Released

- A merged fix ships in the next nightly patch release at 00:00 UTC. For a critical issue, maintainers release it straight away by running the release workflow by hand.
- Fixes that need coordinated disclosure are prepared in a private fork of a [GitHub Security Advisory](https://docs.github.com/en/code-security/security-advisories/working-with-repository-security-advisories/collaborating-in-a-temporary-private-fork-to-resolve-a-repository-security-vulnerability), then merged and released when the advisory is published.
- When a dependency has a vulnerability that affects users, we raise its minimum version in `pyproject.toml` to the first fixed release, so upgrading vowl upgrades the dependency too.

## Supported Versions

Only the latest released version of `vowl` on [PyPI](https://pypi.org/project/vowl/) receives security updates. Please upgrade to the latest release before reporting an issue.

## Security Measures

Automated security checks run in CI on every push and pull request. See [`.github/workflows/security.yml`](.github/workflows/security.yml) for details.

Contributors can run security checks locally via `make security-scan` and `make security-audit`.

## Disclaimer

Please note that while GovTech conducts SAST scans prior to publishing the software or updates for “vowl” and may provide security updates on a “best efforts basis” from time to time, “vowl” is licensed under the MIT license, including the disclaimer relating to the software. Without prejudice and in addition to the terms of the license for “vowl”:

(a) use of the software is entirely at your own risk, and you shall not rely on the SAST scans (or any scans), security updates, or the fact that GovTech had published the software; and

(b) GovTech disclaims all warranties and representations of any kind, whether express or implied, and all liability of whatever nature, arising out of or in connection with the scans and security updates, including without limitation any warranty or representation that the software or updates are free from errors, malicious code, or security issues.

GovTech may, at its sole and absolute discretion, discontinue the scans and/or security updates at any time without giving any notice.
