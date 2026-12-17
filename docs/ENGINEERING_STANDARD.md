# Engineering lab standard

A lab demonstrates a bounded capability on synthetic or public, redistributable data. It is not a claim of employment, deployment, certification or production scale.

- Document the problem, inputs, outputs, actual implementation, setup, test command and prerequisites.
- Distinguish runnable local code, simulated adapters, integration examples and architectural proposals.
- Include positive, negative and failure/recovery checks; fail closed when required evidence is missing.
- Use synthetic fixtures, no credentials or private business data, least privileges, and bounded resource usage. Do not run deployment or chaos scripts outside isolated authorized environments.
- Record trade-offs, reliability/security limitations and acceptance criteria before claiming deployment or performance.
- Keep existing junior, semi-senior and senior branches as independent labs. Avoid duplicating them on the default branch; this branch is the entry point and contains a portable reference implementation.
- Proposed changes use a branch and PR. Review diff, run documented tests, inspect CI; merge only after owner approval.

## Definition of done

A change has reviewable code, meaningful assertions, deterministic fixtures, instructions and explicit scope. External integrations require separately recorded environment and test results. No performance or production claims without measurements.
