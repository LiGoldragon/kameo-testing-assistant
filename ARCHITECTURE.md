# kameo-testing-assistant — architecture

*Compile-tested Kameo experiments for Persona actor-runtime decisions.*

## Role

This repository tests the real `kameo` Rust actor framework as a direct
runtime candidate for Persona. It exists to produce concrete findings for
designer-assistant reports and to supplement the designer-owned Kameo usage
skill.

## Boundaries

This repo owns:

- small Kameo experiments;
- tests that expose API fit, hazards, and ergonomic pressure;
- notes that can be cited by reports.

This repo does not own:

- workspace skills;
- Persona production runtime code;
- a wrapper crate or second actor abstraction;
- compatibility with `ractor`.

## Code Map

```text
src/lib.rs                       crate marker and documentation
tests/data_bearing_patterns.rs   actor-as-state, handles, recipients, delegated replies
tests/failure_and_mailbox.rs     supervision, link death, bounded mailbox behavior
```

## Invariants

- Use Kameo directly.
- Actor types in experiments carry state unless the experiment is explicitly
  proving a framework edge.
- Tests should name the kink they are checking.
- Prefer typed handles and typed messages over exposing raw runtime details to
  consumers.
- No polling loops in actor designs. Tests may use bounded timeouts only to
  prove async behavior.
