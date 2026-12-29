#!/usr/bin/env python3
"""Bound native qualification phases and retain evidence from process startup."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import signal
import shutil
import subprocess
import sys
import time
import tomllib


RETIREMENT_TEST = 'meta_runtime::tests::runtime_members_emit_canonical_structural_events'


def native_test_environment():
    # Direct executable launches do not receive Cargo's configured test stack.
    # Use the repository policy while preserving an explicit caller override.
    env = dict(os.environ)
    if 'RUST_MIN_STACK' not in env:
        config_path = Path(__file__).resolve().parents[2] / '.cargo' / 'config.toml'
        with config_path.open('rb') as config:
            stack = tomllib.load(config)['env']['RUST_MIN_STACK']
        if not isinstance(stack, str) or not stack.isdecimal() or int(stack) <= 0:
            raise ValueError('Cargo RUST_MIN_STACK must be a positive byte-count string')
        env['RUST_MIN_STACK'] = stack
    return env


class Cancellation:
    # Signal handlers must not acquire threading locks. A flag is also visible
    # to the worker threads, which poll it between bounded waits.
    def __init__(self):
        self.requested = False

    def set(self):
        self.requested = True

    def is_set(self):
        return self.requested


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def record(path, row):
    temporary = path.with_suffix('.json.tmp')
    temporary.write_text(json.dumps(row, indent=2) + '\n')
    temporary.replace(path)


def child_exited(process):
    """Observe exit without reaping the leader that reserves the group ID."""
    if process.returncode is not None:
        raise RuntimeError('Process-group ownership was lost: leader already reaped')
    status = os.waitid(os.P_PID, process.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
    return status is not None and status.si_pid == process.pid


def signal_owned_group(process, signum):
    child_exited(process)  # Fail before signalling if another waiter reaped it.
    try:
        os.killpg(process.pid, signum)
    except ProcessLookupError:
        return False
    except PermissionError:
        # Darwin reports EPERM for a group containing only zombies. Confirm
        # that no live member remains instead of masking a real denied signal.
        # The leader is still waitable, so its group ID cannot be recycled.
        if sys.platform != 'darwin':
            raise
        result = subprocess.run(['/bin/ps', '-ax', '-o', 'pgid=,stat='],
                                capture_output=True, text=True, check=True, timeout=3)
        for line in result.stdout.splitlines():
            group, state = line.split()
            if int(group) == process.pid and not state.startswith('Z'):
                raise
        return False
    return True


def stop_process_group(process):
    """Finish all group signals before releasing the owned leader's PID."""
    try:
        if signal_owned_group(process, signal.SIGTERM):
            # The unreaped leader can keep the group observable after all its
            # descendants exit. Allow bounded grace, then finish cleanup.
            # Neither poll() nor wait() is safe before the last signal.
            time.sleep(3)
            signal_owned_group(process, signal.SIGKILL)
    finally:
        process.wait(timeout=3)


def run_phase(command, report_dir, name, timeout, cancelled, env=None):
    path = report_dir / f'{name}.json'
    row = {'phase': name, 'status': 'running', 'started_at': timestamp(), 'qualified': False}
    record(path, row)
    process = None
    # Connect stdout/stderr directly to disk. An outer cancellation must not
    # discard bytes buffered by a parent subprocess.run(capture_output=True).
    with (report_dir / f'{name}.log').open('wb', buffering=0) as output:
        try:
            if not cancelled.is_set():
                child_env = native_test_environment() if env is None else env
                row['rust_min_stack'] = child_env.get('RUST_MIN_STACK')
                process = subprocess.Popen(command, env=child_env, stdout=output,
                                           stderr=subprocess.STDOUT, start_new_session=True)
                row['pid'] = process.pid
                record(path, row)
                deadline = time.monotonic() + timeout
                while not cancelled.is_set() and not child_exited(process):
                    if time.monotonic() >= deadline:
                        row['timeout'] = True
                        break
                    time.sleep(0.05)
        except Exception as error:
            row['error'] = str(error)
        finally:
            if process is not None:
                try:
                    stop_process_group(process)
                except Exception as error:
                    row['cleanup_error'] = str(error)
                row['exit'] = process.returncode
    row['cancelled'] = cancelled.is_set()
    row['qualified'] = (row.get('exit') == 0 and not row.get('timeout')
                        and not row['cancelled'] and 'error' not in row and 'cleanup_error' not in row)
    row['status'] = 'cancelled' if row['cancelled'] else ('completed' if row['qualified'] else 'failed')
    row['finished_at'] = timestamp()
    record(path, row)
    return row


def qualify_retirement(executable, report_dir, attempt, cancelled=None, timeout=180):
    # Each trial is already a separate process. Bypass the nested isolation
    # wrapper so successful exits cannot discard the actual runtime diagnostics.
    name = f'attempt-{attempt:02}'
    state_dir = report_dir / f'{name}-state'
    state_dir.mkdir()
    env = native_test_environment()
    env.update(FUGUE_ISOLATED_RUNTIME_TEST='runtime_members_emit_canonical_structural_events',
               FUGUE_TEST_EVIDENCE_DIR=str(state_dir.resolve()))
    row = run_phase([executable, RETIREMENT_TEST, '--exact', '--nocapture'], report_dir,
                    name, timeout, cancelled if cancelled is not None else Cancellation(), env)
    output = (report_dir / f'{name}.log').read_text(errors='replace')
    row.update(attempt=attempt, one_test_passed='test result: ok. 1 passed;' in output,
               transcript_conflict=('failed to realize committed handoffs' in output
                                    or 'rewrite rejected: previous transcript revision' in output))
    row['qualified'] = row['qualified'] and row['one_test_passed'] and not row['transcript_conflict']
    if not row['qualified'] and row['status'] == 'completed':
        row['status'] = 'failed'
    # Only delete this trial's disposable state after transcript qualification.
    # Cancellation, timeout, panic and zero-exit conflicts retain it for upload.
    if row['qualified']:
        shutil.rmtree(state_dir)
    row['runtime_state_retained'] = not row['qualified']
    record(report_dir / f'{name}.json', row)
    print(f'Native retirement qualification {attempt}/20: {json.dumps(row)}', flush=True)
    if not row['qualified']:
        print(output, flush=True)
    return row


def main():
    if os.name != 'posix' or not hasattr(os, 'WNOWAIT') or not hasattr(os, 'waitid'):
        raise SystemExit('Native qualification requires POSIX waitid with WNOWAIT')
    report_dir = Path(sys.argv[2]) if len(sys.argv) > 2 else Path(sys.argv[1]).with_suffix('.retirement')
    report_dir.mkdir(parents=True, exist_ok=False)
    cancelled = Cancellation()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda _signum, _frame: cancelled.set())
    summary = {'status': 'running', 'started_at': timestamp(), 'qualified': False,
               'concurrency': 4, 'phases': [], 'trials': []}
    record(report_dir / 'summary.json', summary)
    try:
        executables = set()
        for line in Path(sys.argv[1]).read_text().splitlines():
            message = json.loads(line)
            if (message.get('reason') == 'compiler-artifact'
                    and message.get('target', {}).get('name') == 'meerkat_fugue'
                    and message.get('profile', {}).get('test')
                    and message.get('executable')):
                executables.add(message['executable'])
        if len(executables) != 1:
            raise RuntimeError('Expected exactly one Fugue library test executable')
        executable = executables.pop()
        with Path(executable).open('rb') as stream:
            summary['executable_sha256'] = hashlib.file_digest(stream, 'sha256').hexdigest()
        record(report_dir / 'summary.json', summary)

        def phase(name, arguments, timeout):
            row = run_phase([executable, *arguments], report_dir, name, timeout, cancelled)
            summary['phases'].append(row)
            record(report_dir / 'summary.json', summary)
            if not row['qualified']:
                raise RuntimeError(f'Native phase {name} failed; see retained evidence')
            return (report_dir / f'{name}.log').read_text(errors='replace')

        required = [
            'ensemble::runtime::tests::work_order_tests::native_order_requires_evidence_and_survives_replay',
            'ensemble::runtime::tests::work_order_tests::native_order_records_failed_assignment_after_restart',
            'ensemble::runtime::tests::review_context_tests::native_review_replays_missed_terminals_and_delivers_live_wakes_once',
        ]
        selection = [*required, '--exact']
        listing = phase('handoff-list', [*selection, '--list'], 15)
        selected = {line.removesuffix(': test') for line in listing.splitlines() if line.endswith(': test')}
        if set(required) != selected:
            raise RuntimeError('The executable is missing required native restart tests')
        for attempt in range(1, 6):
            output = phase(f'handoff-{attempt:02}', selection, 60)
            if f'test result: ok. {len(required)} passed;' not in output:
                raise RuntimeError('The native restart tests did not all execute')
        listing = phase('retirement-list', [RETIREMENT_TEST, '--exact', '--list'], 15)
        if RETIREMENT_TEST + ': test' not in listing.splitlines():
            raise RuntimeError('The executable is missing the native retirement qualification test')
        with ThreadPoolExecutor(max_workers=4) as pool:
            summary['trials'] = list(pool.map(
                lambda attempt: qualify_retirement(executable, report_dir, attempt, cancelled), range(1, 21)))
        summary['qualified'] = all(row['qualified'] for row in summary['trials']) and not cancelled.is_set()
    except Exception as error:
        summary['error'] = str(error)
    finally:
        summary['qualified'] = summary['qualified'] and not cancelled.is_set()
        summary['status'] = 'cancelled' if cancelled.is_set() else ('completed' if summary['qualified'] else 'failed')
        summary['finished_at'] = timestamp()
        record(report_dir / 'summary.json', summary)
    if not summary['qualified']:
        raise SystemExit('Native qualification failed; all phase and trial logs were retained')


if __name__ == '__main__':
    main()
