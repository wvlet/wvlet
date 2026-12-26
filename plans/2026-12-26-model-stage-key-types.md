# Report a wrong value of a model's stage keys

## Goals

- A model with `timeout: '1s'` fails to compile, as a flow stage does. Today it builds with no timeout and no error.

## Background

- `retries`, `timeout`, `retry_delay`, `backoff`, and `max_retry_delay` of a model are the settings of its build stage. Only their names are checked.
- The executor ignores a value of the wrong type, relying on the compiler to have reported it. Reproduced for all five keys, with `build`, `build --dry-run`, and `run`.

## Design

Lane: Standard. The direction was approved by the user on 2026-12-26, so this note is an FYI.

- Model configs use the check that flow stages already have, so the message is the same: `timeout must be a duration, such as 5m`.
- The check runs where the other model configs are checked, so every command and every CLI reports it.
- A project with such a value stops compiling. It had no effect before, so removing the quotes is the fix.
- `wvlet import dbt` writes none of these keys.

## Alternatives and Why Not?

- **Accept `'1s'` as a duration.** New syntax that flow stages reject.
- **Prefix the message with the model's name.** The error already points at the line, and the item asks for the same message.
