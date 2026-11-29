"""Exercise setup and the local runner from a source checkout without archived libraries."""
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]


class BootstrapTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        shutil.copytree(ROOT / 'scripts', self.root / 'scripts', ignore=shutil.ignore_patterns('__pycache__'))
        for directory in ('', 'core', 'raster', 'visualization'):
            (self.root / directory).mkdir(exist_ok=True)
            shutil.copy(ROOT / directory / 'pom.xml', self.root / directory)
        home = self.root / 'jdk'
        (home / 'bin').mkdir(parents=True)
        (home / 'release').write_text('JAVA_VERSION="11.0.33"\n')
        for command in ('javac', 'java'):
            tool = home / 'bin' / command
            tool.write_text('#!/bin/sh\nif [ "$1" = "-version" ]; then echo "javac 11.0.33"; else echo "$@"; fi\n')
            tool.chmod(0o755)
        self.env = dict(os.environ, JAVA_HOME=str(home), PATH=f"{home / 'bin'}:{os.environ['PATH']}")
        # Use a process boundary for offline test doubles of Maven and curl. Real setup
        # must publish the resulting dependency and the actual runner must consume it.
        curl = home / 'bin/curl'
        curl.write_text('#!/bin/sh\necho "unexpected download" >&2\nexit 22\n')
        curl.chmod(0o755)
        self.maven = home / 'bin/mvn'

    def setup(self, maven_body):
        self.maven.write_text('#!/bin/sh\nif [ "$1" = "-v" ]; then echo "Apache Maven 3.9.9 (test)"; exit 0; fi\n' + maven_body)
        self.maven.chmod(0o755)
        return subprocess.run(['bash', 'scripts/setup-local.sh'], cwd=self.root, env=self.env,
                              capture_output=True, text=True)

    def test_clean_setup_supplies_maven_jars_to_the_runtime(self):
        result = self.setup('''
for arg in "$@"; do
  case "$arg" in -DoutputDirectory=*) output=${arg#*=} ;; esac
done
test -n "$output" || exit 2
mkdir -p "$output"
echo "resolved by Maven" > "$output/fixture-1.2.jar"
''')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        run = subprocess.run([sys.executable, 'scripts/local.py', 'run', 'summary'], cwd=self.root,
                             env=self.env, capture_output=True, text=True)
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertIn('fixture-1.2.jar', run.stdout)
        staged = self.root / '.tools/classpath/fixture-1.2.jar'
        self.assertEqual(staged.read_text(), 'resolved by Maven\n')

    def test_partial_resolution_exits_with_repository_error_and_no_usable_classpath(self):
        # Old/incomplete archive imports must not mask the Maven failure.
        partial_bundle = self.root / 'core/lib'
        partial_bundle.mkdir()
        (partial_bundle / 'orphan.jar').write_bytes(b'old')
        result = self.setup('''
for arg in "$@"; do
  case "$arg" in -DoutputDirectory=*) output=${arg#*=} ;; esac
done
mkdir -p "$output"
touch "$output/partial.jar"
echo "Cannot fetch org.geotools:gt-main:28.3 from OSGeo" >&2
exit 42
''')
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Cannot fetch org.geotools:gt-main:28.3 from OSGeo', result.stderr)
        run = subprocess.run([sys.executable, 'scripts/local.py', 'run', 'summary'], cwd=self.root,
                             env=self.env, capture_output=True, text=True)
        self.assertNotEqual(run.returncode, 0)
        self.assertIn('setup-local.sh', run.stderr)
        self.assertFalse((self.root / '.tools/classpath/partial.jar').exists())


if __name__ == '__main__':
    unittest.main()
