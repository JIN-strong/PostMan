"""Exercise the command-line runner with small filesystem and JDK fixtures."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


SCRIPT = Path(__file__).with_name('local.py')
QUICK_SUITES = [
    'org.stanalysis.operations.GeometricSummaryScalaTest',
    'org.stanalysis.common.util.STOptionsTest',
]

# Record compiler and runtime boundaries without launching Spark in these tests.
JDK_TOOL = """#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys

args = sys.argv[1:]
with open(os.environ['COMMAND_LOG'], 'a', encoding='utf-8') as log:
    log.write(json.dumps([Path(sys.argv[0]).name, *args]) + '\\n')
if '-d' in args:
    (Path(args[args.index('-d') + 1]) / 'generated.class').touch()
if 'org.scalatest.tools.Runner' in args or 'org.junit.runner.JUnitCore' in args:
    print('Total number of tests run: 1')
    if os.environ.get('FAILING_SUITE') in args:
        sys.exit(1)
"""


class LocalRunnerTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.script = self.root / 'scripts/local.py'
        self.script.parent.mkdir()
        shutil.copyfile(SCRIPT, self.script)
        self.work_dir = self.root / '.tools/selected'
        self.log = self.root / 'command-log'
        self.home = self.root / 'jdk'
        for name in ('javac', 'java'):
            tool = self.write(f'jdk/bin/{name}', JDK_TOOL)
            tool.chmod(0o755)
        for module in ('core', 'raster', 'visualization'):
            self.write(f'{module}/target/classes/baseline.class', 'baseline')
        # Supply the dependency cache consumed by the runner. Bootstrap has its
        # own process-level coverage in test_bootstrap.py.
        for module in ('', 'core/', 'raster/', 'visualization/'):
            self.write(module + 'pom.xml', '<project/>')
        digest = hashlib.sha256(b'<project/>' * 4).hexdigest()
        self.write(f'.tools/resolved/{digest}/example.jar', 'dependency')
        self.write(f'.tools/resolved/{digest}/classpath.json', json.dumps({'example.jar': 10}))
        for suite in QUICK_SUITES:
            self.suite('core', suite)
        self.fixture = self.suite('core', 'org.stanalysis.io.FakeScalaReader')

    def write(self, path, content=''):
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(content, encoding='utf-8')
        return file

    def suite(self, module, qualified_name):
        package, name = qualified_name.rsplit('.', 1)
        return self.write(f'{module}/src/test/scala/{package.replace(".", "/")}/{name}.scala',
                          f'package {package}\nclass {name}\n')

    def invoke(self, *args, **env):
        return subprocess.run(
            [sys.executable, str(self.script), *map(str, args)], cwd=self.root,
            env=dict(os.environ, JAVA_HOME=str(self.home), COMMAND_LOG=str(self.log), **env),
            capture_output=True, text=True,
        )

    def commands(self):
        return [json.loads(line) for line in self.log.read_text(encoding='utf-8').splitlines()]

    def test_selects_requested_module_and_uses_its_test_resources(self):
        suite = self.suite('visualization', 'org.stanalysis.vis.ExistingTest')
        resources = self.write('visualization/src/test/resources/input.txt').parent
        result = self.invoke('test', '--module', 'visualization', '--suite',
                             'org.stanalysis.vis.ExistingTest', '--work-dir', self.work_dir)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('visualization', result.stdout)
        compile_command, run_command = self.commands()
        self.assertIn(str(suite), compile_command)
        self.assertNotIn(str(self.fixture), compile_command)
        classpath = run_command[run_command.index('-cp') + 1].split(os.pathsep)
        self.assertIn(str(resources), classpath)
        self.assertIn(str(self.root / 'visualization/target/classes'), classpath)
        self.assertEqual(run_command[run_command.index('-s'):],
                         ['-s', 'org.stanalysis.vis.ExistingTest'])

    def test_accepts_multiple_suites_and_compiles_both_overlay_languages(self):
        java = self.write('core/src/main/java/example/ChangedJava.java')
        scala = self.write('core/src/main/scala/example/ChangedScala.scala')
        result = self.invoke('test', '--module', 'core',
                             '--suite', QUICK_SUITES[0], '--suite', QUICK_SUITES[1],
                             '--source', java.relative_to(self.root), '--source', scala,
                             '--work-dir', self.work_dir)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len(self.commands()), 4)
        overlay_scala, overlay_java, compile_command, run_command = self.commands()
        self.assertIn(str(scala), overlay_scala)
        self.assertIn(str(java), overlay_scala)
        self.assertNotIn('-sourcepath', overlay_scala)
        self.assertEqual(overlay_java[0], 'javac')
        self.assertIn(str(java), overlay_java)
        self.assertNotIn('-sourcepath', overlay_java)
        self.assertIn(str(self.fixture), compile_command)
        overlay = overlay_scala[overlay_scala.index('-d') + 1]
        baseline = str(self.root / 'core/target/classes')
        for command in (compile_command, run_command):
            classpath = command[command.index('-cp') + 1].split(os.pathsep)
            self.assertLess(classpath.index(overlay), classpath.index(baseline))
        self.assertEqual(run_command[run_command.index('-s'):],
                         ['-s', QUICK_SUITES[0], '-s', QUICK_SUITES[1]])

    def test_resolves_test_helpers_in_selected_and_upstream_module_sources(self):
        scala_name = 'org.stanalysis.raster.RasterScalaTest'
        java_name = 'org.stanalysis.raster.RasterJavaTest'
        self.suite('raster', scala_name)
        self.write('raster/src/test/java/org/stanalysis/raster/RasterJavaTest.java')
        helper = self.write('core/src/test/java/org/stanalysis/core/Helper.java')
        result = self.invoke('test', '--module', 'raster', '--suite', scala_name,
                             '--suite', java_name, '--work-dir', self.work_dir)
        self.assertEqual(result.returncode, 0, result.stderr)
        scala_compile, java_compile, scala_run, java_run = self.commands()
        expected_sources = [
            str(self.root / base) for base in (
                'raster/src/test/scala', 'raster/src/test/java',
                'core/src/test/scala', 'core/src/test/java')
        ]
        for compile_command in (scala_compile, java_compile):
            self.assertIn('-sourcepath', compile_command)
            sourcepath = compile_command[compile_command.index('-sourcepath') + 1]
            self.assertEqual(sourcepath.split(os.pathsep), expected_sources)
            self.assertNotIn(str(helper), compile_command)
        self.assertEqual(scala_run[scala_run.index('-s'):], ['-s', scala_name])
        self.assertEqual(java_run[-1], java_name)

    def test_counts_and_runs_repeated_suite_once_in_first_selection_order(self):
        first, second = QUICK_SUITES[1], QUICK_SUITES[0]
        result = self.invoke('test', '--module', 'core', '--suite', first,
                             '--suite', second, '--suite', first, '--work-dir', self.work_dir)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn('core running 2 suite(s)', result.stdout)
        _, run_command = self.commands()
        self.assertEqual(run_command[run_command.index('-s'):], ['-s', first, '-s', second])

    def test_rejects_unknown_module_before_running_compilers(self):
        result = self.invoke('test', '--module', 'unknown', '--suite', QUICK_SUITES[0],
                             '--work-dir', self.work_dir)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('unknown', result.stderr)
        self.assertFalse(self.log.exists())

    def test_runs_java_junit_and_scala_suites_through_their_own_runners(self):
        java_name = 'org.stanalysis.core.GeometryTest'
        java_source = self.write('core/src/test/java/org/stanalysis/core/GeometryTest.java')
        result = self.invoke('test', '--module', 'core', '--suite', QUICK_SUITES[0],
                             '--suite', java_name, '--work-dir', self.work_dir,
                             FAILING_SUITE=java_name)
        self.assertEqual(result.returncode, 1, result.stderr)
        scala_compile, java_compile, scala_run, java_run = self.commands()
        self.assertIn(str(java_source), scala_compile)
        self.assertIn(str(java_source), java_compile)
        self.assertEqual(java_compile[0], 'javac')
        self.assertEqual(scala_run[scala_run.index('org.scalatest.tools.Runner') + 1:],
                         ['-o', '-s', QUICK_SUITES[0]])
        self.assertEqual(java_run[java_run.index('org.junit.runner.JUnitCore') + 1:], [java_name])

    def test_rejects_suite_that_belongs_to_another_module(self):
        result = self.invoke('test', '--module', 'raster', '--suite', QUICK_SUITES[0],
                             '--work-dir', self.work_dir)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(QUICK_SUITES[0], result.stderr)
        self.assertIn('raster', result.stderr)
        self.assertFalse(self.log.exists())

    def test_keeps_generated_classes_in_private_work_directories(self):
        sentinel = self.write('.tools/selected/keep.txt', 'keep')
        for _ in range(2):
            result = self.invoke('test', '--module', 'core', '--suite', QUICK_SUITES[0],
                                 '--work-dir', self.work_dir)
            self.assertEqual(result.returncode, 0, result.stderr)
        compilations = self.commands()[::2]
        destinations = [Path(command[command.index('-d') + 1]) for command in compilations]
        self.assertEqual(len(set(destinations)), 2)
        for destination in destinations:
            self.assertIn(self.work_dir, destination.parents)
        self.assertEqual(sentinel.read_text(encoding='utf-8'), 'keep')
        self.assertEqual(sorted(p.name for p in (self.root / 'core/target').iterdir()),
                         ['classes'])
        self.assertEqual((self.root / 'core/target/classes/baseline.class').read_text(),
                         'baseline')

    def test_regression_runs_discovered_suites_and_keeps_failure_exit_status(self):
        raster = 'org.stanalysis.raster.ProbeRegressionSuite'
        visualization = 'org.stanalysis.vis.OtherRegressionSuite'
        self.suite('raster', raster)
        self.suite('visualization', visualization)
        self.suite('visualization', 'org.stanalysis.vis.HistoricalSuite')
        result = self.invoke('regression', FAILING_SUITE=raster)
        self.assertNotEqual(result.returncode, 0)
        self.assertTrue(self.log.exists(), result.stderr)
        run_commands = [command for command in self.commands()
                        if 'org.scalatest.tools.Runner' in command]
        self.assertEqual([command[command.index('-s'):] for command in run_commands],
                         [['-s', QUICK_SUITES[0], '-s', QUICK_SUITES[1]],
                          ['-s', raster], ['-s', visualization]])
        for module in ('core', 'raster', 'visualization'):
            self.assertIn(module, result.stdout)


if __name__ == '__main__':
    unittest.main()
