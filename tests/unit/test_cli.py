import contextlib
import io
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from lakedoctor.cli import main, invoke, spark_command, COMMANDS, ICEBERG_PACKAGE

class CLITests(unittest.TestCase):
    def test_help(self):
        with contextlib.redirect_stdout(io.StringIO()) as out:
            self.assertEqual(main(['--help']), 0)
        for name in COMMANDS: self.assertIn(name, out.getvalue())
    def test_version(self):
        with contextlib.redirect_stdout(io.StringIO()) as out:
            self.assertEqual(main(['--version']), 0)
        self.assertEqual(out.getvalue().strip(), 'LakeDoctor 0.1.0')
    def test_unknown_command(self):
        with contextlib.redirect_stderr(io.StringIO()): self.assertEqual(main(['unknown']), 2)
    def test_dispatch_and_argv_restore(self):
        before = sys.argv
        with patch('lakedoctor.cli.importlib.import_module') as imp:
            def check(): self.assertEqual(sys.argv[1:], ['inspect', '--help'])
            imp.return_value.main.side_effect = check
            self.assertEqual(invoke('inspect', ['--help']), 0)
            imp.assert_called_once_with('lakedoctor.commands.inspect')
        self.assertIs(sys.argv, before)
    def test_restore_on_error(self):
        before = sys.argv
        with patch('lakedoctor.cli.importlib.import_module') as imp:
            imp.return_value.main.side_effect = ValueError('test')
            with self.assertRaises(ValueError): invoke('store', ['list'])
        self.assertIs(sys.argv, before)
    def test_spark_path_with_spaces(self):
        with tempfile.TemporaryDirectory(prefix='spark test ') as tmp:
            exe = Path(tmp)/'bin'/'spark-submit'; exe.parent.mkdir(); exe.touch()
            with patch.dict(os.environ, {'SPARK_HOME': tmp}):
                cmd = spark_command('inspect', ['--warehouse', 'a b'])
            self.assertEqual(cmd[0], str(exe)); self.assertIn(ICEBERG_PACKAGE, cmd)
            self.assertEqual(cmd[-3:], ['inspect','--warehouse','a b'])
    def test_spark_help_no_launch(self):
        with patch('lakedoctor.cli.invoke', return_value=0) as call, patch('lakedoctor.cli.subprocess.run') as run:
            self.assertEqual(main(['validate-sandbox','--help']),0)
            call.assert_called_once_with('validate-sandbox',['--help']); run.assert_not_called()
