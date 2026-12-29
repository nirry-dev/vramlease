# Changelog

All notable changes to `vramlease` will be documented in this file.

## 0.1.1 - 2026-12-29

### Fixed
- `broker`: Reject non-positive, non-integer, boolean, and overflowing `vram_mb` values in `_handle_acquire` (returning `event: "error"`) and non-positive/non-integer/bool `total_mb` in `Broker.__init__`.
- `broker`: Remove dead waiters from `self.waiters` when sending `queued` fails with `OSError`, and skip/drop cancelled waiters in `_schedule()`.
- `broker`: Collect revoke messages under `self.lock` and call `send_msg` outside the lock.
- `broker`: Guard `isinstance(msg, dict)` in `_handle` and `_hold`.
- `broker`: Catch `BlockingIOError` before `OSError` in `_alive()` and return `True`.
- `wire`: Cap `LineReader._buf` at `64 KiB` (`MAX_LINE_BYTES`), raising `ValueError` on overflow.
- `client`: Close socket in `try/finally` on any error path in `acquire()`.
- `cli`: Reject negative/non-positive `--total-mb` in `cmd_serve`, close socket in `try/finally` in `cmd_status`, and strip leading `--` from `args.run`.

## 0.1.0

- Initial public release.
