"""Unified CLI. Spark-only commands run through the pinned spark-submit runtime."""
import importlib
import importlib.util
import os
from pathlib import Path
import subprocess
import sys
from . import __version__

ICEBERG_PACKAGE = 'org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0'
COMMANDS = {
    'inspect': ('inspect', True, 'Read a committed Iceberg snapshot'),
    'store': ('store', False, 'Manage DuckDB inspections'),
    'analyze-sql': ('analyze_sql', False, 'Extract conservative SQL constraints'),
    'profile': ('profile', False, 'Profile timestamped workload observations'),
    'collect-layout': ('collect_layout', True, 'Collect snapshot-bound file metadata'),
    'estimate': ('estimate', False, 'Estimate maintenance economics'),
    'recommend': ('recommend', False, 'Produce a non-executable plan'),
    'validate-sandbox': ('validate_sandbox', True, 'Validate rewrites on a fresh disposable fixture only'),
}

def invoke(name, args):
    module, _, _ = COMMANDS[name]
    old = sys.argv
    sys.argv = ['lakedoctor '+name, *(['inspect'] if name == 'inspect' else []), *args]
    try:
        importlib.import_module('lakedoctor.commands.'+module).main()
    finally:
        sys.argv = old
    return 0

def spark_command(name, args):
    home = os.environ.get('SPARK_HOME')
    if not home:
        spec = importlib.util.find_spec('pyspark')
        if spec is None or not spec.submodule_search_locations:
            raise RuntimeError('Install LakeDoctor with the spark extra before using Spark commands')
        home = next(iter(spec.submodule_search_locations))
    executable = Path(home) / 'bin' / 'spark-submit'
    if not executable.is_file():
        raise RuntimeError(f'spark-submit not found at {executable}')
    return [str(executable), '--driver-memory', '4g', '--packages', ICEBERG_PACKAGE,
            str(Path(__file__).with_name('_spark_entry.py')), name, *args]

def main(argv=None):
    args = list(sys.argv[1:] if argv is None else argv)
    if args == ['--version']:
        print(f'LakeDoctor {__version__}'); return 0
    if not args or args in (['--help'], ['-h']):
        print('Usage: lakedoctor COMMAND [OPTIONS]\n\nCommands:')
        for name, (_, _, desc) in COMMANDS.items():
            print(f'  {name:18} {desc}')
        print('\nUse lakedoctor COMMAND --help for command options.')
        return 0
    name, tail = args[0], args[1:]
    if name not in COMMANDS:
        print(f'Unknown command: {name}. See lakedoctor --help.', file=sys.stderr); return 2
    try:
        if COMMANDS[name][1] and not any(x in ('--help', '-h') for x in tail):
            cmd = spark_command(name, tail)
            env = dict(os.environ, PYSPARK_PYTHON=sys.executable, PYSPARK_DRIVER_PYTHON=sys.executable)
            env.setdefault('SPARK_LOCAL_IP', '127.0.0.1')
            # Keep explicit SPARK_HOME for installations in paths containing spaces.
            env['SPARK_HOME'] = str(Path(cmd[0]).parent.parent)
            return subprocess.run(cmd, env=env, check=False).returncode
        return invoke(name, tail)
    except (ValueError, OSError, RuntimeError, ImportError, KeyError) as exc:
        print(f'{type(exc).__name__}: {exc}', file=sys.stderr); return 1
