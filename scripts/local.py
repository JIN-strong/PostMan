#!/usr/bin/env python3
"""Build and run the archived project with a Maven-resolved or archived dependency classpath."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[1]
PROJECT = ROOT
TOOLS = ROOT / '.tools'
MODULES = ('core', 'raster', 'visualization')
QUICK_SUITES = ('org.stanalysis.operations.GeometricSummaryScalaTest',
                'org.stanalysis.common.util.STOptionsTest')
TEST_WORK_DIR = TOOLS / 'test'


def jdk():
    candidates = [Path(os.environ['JAVA_HOME'])] if os.environ.get('JAVA_HOME') else []
    candidates += list(TOOLS.glob('*/Contents/Home'))
    candidates += [Path('/opt/homebrew/opt/openjdk@11/libexec/openjdk.jdk/Contents/Home')]
    for path in candidates:
        if (path / 'bin/javac').is_file():
            return path
    sys.exit('JDK required. Set JAVA_HOME to a JDK 8 or 11 installation (see RUNNING.md).')


# The optional archived distribution has no dependency manifest. This fingerprint
# covers names and sizes of its external JARs so a partial lib cannot be mistaken
# for a usable classpath. Maven remains the source for a fresh checkout.
BUNDLE_FINGERPRINT = 'd2b38e7efd544860a5924ff4d9903873007468aeac7a8726d1f116d7ca289c79'
BUNDLE_EXTRAS = ('scala-compiler-2.12.15.jar', 'spark-graphx_2.12-3.3.1.jar',
                 'spark-mllib-local_2.12-3.3.1.jar', 'spark-mllib_2.12-3.3.1.jar')
POM_NS = '{http://maven.apache.org/POM/4.0.0}'


def bundled_jars():
    jars = {p.name: p for module in reversed(MODULES)
            for p in sorted((PROJECT / module / 'lib').glob('*.jar'))
            if not p.name.startswith('st-analysis-')}
    inventory = '\n'.join(f'{n}:{jars[n].stat().st_size}' for n in sorted(jars))
    if hashlib.sha256(inventory.encode()).hexdigest() == BUNDLE_FINGERPRINT:
        return jars
    return {}


def project_poms():
    return [PROJECT / 'pom.xml', *(PROJECT / m / 'pom.xml' for m in MODULES)]


def resolved_directory():
    digest = hashlib.sha256()
    for pom in project_poms():
        digest.update(pom.read_bytes())
    return TOOLS / 'resolved' / digest.hexdigest()


def resolved_jars(directory):
    manifest = directory / 'classpath.json'
    if not manifest.is_file():
        return {}
    files = json.loads(manifest.read_text())
    jars = {name: directory / name for name in files}
    if all(p.is_file() and p.stat().st_size == files[name] for name, p in jars.items()):
        return jars
    return {}


def write_resolver_pom(destination):
    # One Maven graph for the local runner, which compiles/tests all modules in
    # process order. Internal module classes are built from source. Inherit the
    # real parent and collect only the child POMs' external dependency roots.
    parent, *children = project_poms()
    ns = POM_NS
    root = ET.Element(ns + 'project')
    ET.SubElement(root, ns + 'modelVersion').text = '4.0.0'
    project_parent = ET.SubElement(root, ns + 'parent')
    original = ET.parse(parent).getroot()
    for name in ('groupId', 'artifactId', 'version'):
        ET.SubElement(project_parent, ns + name).text = original.findtext(ns + name)
    ET.SubElement(project_parent, ns + 'relativePath').text = os.path.relpath(parent, destination.parent)
    ET.SubElement(root, ns + 'artifactId').text = 'local-classpath'
    properties = ET.SubElement(root, ns + 'properties')
    dependencies = ET.SubElement(root, ns + 'dependencies')
    seen = set()
    for child in children:
        module = ET.parse(child).getroot()
        for prop in module.findall(ns + 'properties/*'):
            if properties.find(prop.tag) is None:
                properties.append(prop)
        for dependency in module.findall(ns + 'dependencies/' + ns + 'dependency'):
            key = (dependency.findtext(ns + 'groupId'), dependency.findtext(ns + 'artifactId'))
            if key[0] != original.findtext(ns + 'groupId') and key not in seen:
                dependencies.append(dependency)
                seen.add(key)
    ET.register_namespace('', ns[1:-1])
    ET.ElementTree(root).write(destination, encoding='UTF-8', xml_declaration=True)


def resolve_dependencies(maven):
    directory = resolved_directory()
    if resolved_jars(directory):
        return
    directory.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix='maven-', dir=directory.parent) as scratch:
        work = Path(scratch)
        pom = work / 'pom.xml'
        output = work / 'jars'
        write_resolver_pom(pom)
        status = command_status([maven, '-B', '-ntp', '-f', pom,
                                 f'-Dmaven.repo.local={TOOLS / "m2"}',
                                 'org.apache.maven.plugins:maven-dependency-plugin:3.6.1:copy-dependencies',
                                 f'-DoutputDirectory={output}'])
        if status:
            sys.exit(f'Maven dependency resolution failed (exit {status}). See the artifact and repository above.')
        files = {p.name: p.stat().st_size for p in sorted(output.glob('*.jar'))}
        if not files or not all(files.values()):
            sys.exit('Maven returned an empty or incomplete dependency directory.')
        (output / 'classpath.json').write_text(json.dumps(files, sort_keys=True))
        # Concurrent refreshes of the same POM graph can safely publish the
        # same jars. Readers validate the inventory, which is replaced last.
        directory.mkdir(exist_ok=True)
        for name in files:
            os.replace(output / name, directory / name)
        os.replace(output / 'classpath.json', directory / 'classpath.json')
    print(f'Resolved {len(files)} Maven JARs.')


def dependencies():
    jars = bundled_jars()
    extras = [TOOLS / 'extra-jars' / n for n in BUNDLE_EXTRAS]
    if jars and all(p.is_file() and p.stat().st_size > 0 for p in extras):
        jars.update({p.name: p for p in extras})
    else:
        jars = resolved_jars(resolved_directory())
    if not jars:
        sys.exit('Missing or incomplete dependencies. Run bash scripts/setup-local.sh.')
    # Use one SLF4J binding and the matching Log4j 2 bridge.
    # GeoTools manifests resolve sibling jars. One directory prevents loading
    # the same registry from several modules' lib directories.
    stage = TOOLS / 'classpath'
    stage.mkdir(parents=True, exist_ok=True)
    selected = {n: p for n, p in jars.items()
                if not n.startswith('st-analysis-')
                and n not in ('slf4j-reload4j-1.7.36.jar', 'log4j-1.2.17.jar')}
    for old in stage.iterdir():
        if old.name not in selected:
            old.unlink(missing_ok=True)
    # Publish complete jars atomically so concurrent test runners can reuse the stage.
    with TemporaryDirectory(prefix='classpath-', dir=TOOLS) as scratch:
        for name, source in selected.items():
            link = stage / name
            if not link.is_symlink() and link.exists() and link.stat().st_size == source.stat().st_size:
                continue
            pending = Path(scratch) / name
            try:
                os.link(source, pending)
            except OSError:
                shutil.copy2(source, pending)
            os.replace(pending, link)
    return [str(stage / name) for name in selected]


def command_status(args, **kwargs):
    return subprocess.run([str(a) for a in args], **kwargs).returncode


def call(args, **kwargs):
    status = command_status(args, **kwargs)
    if status:
        sys.exit(status)


def compile_sources(home, cp, out, sources, cwd, heap='2g', source_paths=()):
    sourcepath_args = ['-sourcepath', os.pathsep.join(map(str, source_paths))] if source_paths else []
    if any(p.suffix == '.scala' for p in sources):
        # scalac reads Java signatures for mutually dependent Scala/Java sources.
        status = command_status([home / 'bin/java', f'-Xmx{heap}', '-cp', cp, 'scala.tools.nsc.Main',
                                 '-target:jvm-1.8', '-classpath', cp, *sourcepath_args,
                                 '-d', out, *sources], cwd=cwd)
        if status:
            return status
    java = [p for p in sources if p.suffix == '.java']
    if java:
        return command_status([home / 'bin/javac', '-source', '8', '-target', '8', '-encoding', 'UTF-8',
                               '-cp', cp, *sourcepath_args, '-d', out, *java], cwd=cwd)
    return 0


def build(home, jars):
    compiled = []
    for module in MODULES:
        base = PROJECT / module
        out = base / 'target/classes'
        if out.exists():
            shutil.rmtree(out)
        out.mkdir(parents=True)
        cp = os.pathsep.join([str(out), *compiled, *jars])
        sources = sorted(p for p in (base / 'src/main').rglob('*')
                         if p.suffix in ('.java', '.scala'))
        print(f'Compiling {module}: {len(sources)} source files', flush=True)
        status = compile_sources(home, cp, out, sources, base, heap='3g')
        if status:
            sys.exit(status)
        resources = base / 'src/main/resources'
        if resources.exists():
            shutil.copytree(resources, out, dirs_exist_ok=True)
        call([home / 'bin/jar', 'cf', base / f'target/st-analysis-{module}-0.0.1.jar',
              '-C', out, '.'])
        compiled.append(str(out))
    print('All three modules built successfully.', flush=True)


def run(home, jars, args):
    cp = os.pathsep.join([str(PROJECT / m / 'target/classes') for m in MODULES] + jars)
    env = dict(os.environ, SPARK_LOCAL_IP='127.0.0.1')
    call([home / 'bin/java', '-Xmx2g', '-Dspark.master=local[2]',
          '-Dspark.driver.host=127.0.0.1', '-Dspark.driver.bindAddress=127.0.0.1',
          '-Dspark.ui.enabled=false', '-Djava.awt.headless=true', '-cp', cp,
          'org.stanalysis.cli.Main', *args], cwd=PROJECT, env=env)


def suite_path(module, suite):
    base = PROJECT / module / 'src/test'
    relative = suite.replace('.', '/')
    scala = base / 'scala' / f'{relative}.scala'
    return scala if scala.is_file() else base / 'java' / f'{relative}.java'


def parse_test_options(args):
    parser = argparse.ArgumentParser(prog='python3 scripts/local.py test')
    parser.add_argument('--module', choices=MODULES, required=True)
    parser.add_argument('--suite', action='append', required=True, metavar='FULLY.QUALIFIED.SUITE')
    parser.add_argument('--work-dir', required=True, type=Path)
    parser.add_argument('--source', action='append', default=[], type=Path)
    options = parser.parse_args(args)
    for suite in options.suite:
        if (not re.fullmatch(r'[A-Za-z_$][\w$]*(\.[A-Za-z_$][\w$]*)+', suite)
                or not suite_path(options.module, suite).is_file()):
            parser.error(f'unknown suite {suite!r} in module {options.module!r}')
    options.source = [p.resolve() for p in options.source]
    for source in options.source:
        if source.suffix not in ('.java', '.scala') or not source.is_file():
            parser.error(f'expected a Java or Scala source file, got {source}')
    return options


def regression_suites(module):
    base = PROJECT / module / 'src/test/scala'
    suites = list(QUICK_SUITES) if module == 'core' else []
    suites.extend('.'.join(path.relative_to(base).with_suffix('').parts)
                  for path in sorted(base.rglob('*RegressionSuite.scala')) if path.is_file())
    return suites


def run_suites(home, cp, module, suite_sources):
    scala = [arg for suite, source in suite_sources.items() if source.suffix == '.scala'
             for arg in ('-s', suite)]
    java = [suite for suite, source in suite_sources.items() if source.suffix == '.java']
    runners = []
    if scala:
        runners.append(('ScalaTest', ['org.scalatest.tools.Runner', '-o', *scala]))
    if java:
        runners.append(('JUnit', ['org.junit.runner.JUnitCore', *java]))

    exit_status = 0
    for name, runner in runners:
        status = command_status(
            [home / 'bin/java', '-Xmx2g', '-Dspark.driver.host=127.0.0.1',
             '-Dspark.ui.enabled=false', '-cp', cp, *runner],
            cwd=PROJECT, env=dict(os.environ, SPARK_LOCAL_IP='127.0.0.1'))
        if status:
            print(f'{module} {name} failed (exit {status})', file=sys.stderr)
            exit_status = exit_status or status
    return exit_status


def test_module(home, jars, module, suites, work_dir, overlays=()):
    suite_sources = {suite: suite_path(module, suite) for suite in suites}
    if not suite_sources:
        print(f'{module} has 0 suites and 0 tests', flush=True)
        return 0
    print(f'{module} running {len(suite_sources)} suite(s) ({", ".join(suite_sources)})', flush=True)
    test_modules = MODULES[:MODULES.index(module) + 1]
    class_dirs = [PROJECT / m / 'target/classes' for m in test_modules]
    for classes in class_dirs:
        if not classes.is_dir():
            print(f'Missing {classes}. Run python3 scripts/local.py build first.', file=sys.stderr)
            return 1
    baseline = [*class_dirs, *jars]
    work_dir = work_dir.resolve()
    work_dir.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=f'{module}-', dir=work_dir) as scratch:
        work = Path(scratch)
        if overlays:
            overlay_out = work / 'main-classes'
            overlay_out.mkdir()
            cp = os.pathsep.join(map(str, [overlay_out, *baseline]))
            status = compile_sources(home, cp, overlay_out, overlays, PROJECT)
            if status:
                print(f'{module} overlay compilation failed (exit {status})', file=sys.stderr)
                return status
            baseline.insert(0, overlay_out)

        test_out = work / 'test-classes'
        test_out.mkdir()
        resources = PROJECT / module / 'src/test/resources'
        cp = os.pathsep.join(map(str, [test_out, resources, *baseline]))
        sources = list(suite_sources.values())
        if module == 'core':
            sources.append(suite_path(module, 'org.stanalysis.io.FakeScalaReader'))
        source_paths = [PROJECT / m / 'src/test' / language for m in reversed(test_modules)
                        for language in ('scala', 'java')]
        status = compile_sources(home, cp, test_out, sources, PROJECT, source_paths=source_paths)
        if status:
            print(f'{module} test compilation failed (exit {status})', file=sys.stderr)
            return status

        return run_suites(home, cp, module, suite_sources)


if __name__ == '__main__':
    mode = sys.argv[1] if len(sys.argv) > 1 else 'smoke'
    args = sys.argv[2:]
    if mode == 'check-bundle':
        sys.exit(0 if bundled_jars() else 1)
    if mode == 'resolve-dependencies':
        resolve_dependencies(args[0])
        sys.exit(0)
    if mode not in ('build', 'smoke', 'run', 'test', 'regression'):
        sys.exit('Usage: python3 scripts/local.py [build|smoke|test|regression|run <operation> ...]')
    options = parse_test_options(args) if mode == 'test' and args else None
    if mode == 'regression':
        argparse.ArgumentParser(prog='python3 scripts/local.py regression').parse_args(args)
    home, jars = jdk(), dependencies()
    if mode in ('build', 'smoke'):
        build(home, jars)
    if mode == 'smoke':
        run(home, jars, ['summary', 'core/src/test/resources/io/test3.points', 'iformat:point(0,1)', 'separator:,'])
    elif mode == 'run':
        run(home, jars, args)
    elif mode == 'test':
        if options:
            sys.exit(test_module(home, jars, options.module, options.suite,
                                 options.work_dir, options.source))
        sys.exit(test_module(home, jars, 'core', QUICK_SUITES, TEST_WORK_DIR))
    elif mode == 'regression':
        exit_status = 0
        for module in MODULES:
            status = test_module(home, jars, module, regression_suites(module), TEST_WORK_DIR)
            exit_status = exit_status or status
        sys.exit(exit_status)
