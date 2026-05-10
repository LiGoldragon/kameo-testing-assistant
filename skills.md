# kameo-testing-assistant skill

Work here when the task is to experimentally evaluate Kameo as a direct
actor runtime.

Rules:

- Keep experiments small and compile-checked.
- Use full English domain names even in tests.
- Put behavior on state-bearing actor types.
- Record surprising Kameo behavior in a designer-assistant report rather than
  silently papering over it.
- Do not edit workspace skills from this repo.
- Do not introduce a wrapper actor trait or compatibility layer.
- Run `nix develop -c cargo fmt`, `nix develop -c cargo test`, and
  `nix develop -c cargo clippy --all-targets -- -D warnings` before treating
  a test batch as complete.
