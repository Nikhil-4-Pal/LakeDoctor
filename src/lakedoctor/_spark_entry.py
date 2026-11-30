"""Internal spark-submit entry point; not an independent public CLI."""
import sys
from lakedoctor.cli import COMMANDS, invoke
if __name__ == '__main__':
    if len(sys.argv) < 2 or sys.argv[1] not in COMMANDS or not COMMANDS[sys.argv[1]][1]:
        raise SystemExit('Expected a Spark command')
    raise SystemExit(invoke(sys.argv[1], sys.argv[2:]))
