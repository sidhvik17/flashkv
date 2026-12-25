#!/usr/bin/env python3
"""Regression check for issue #24: `mvn package` must run TestRunner in its own process.

Fails (exit 1) when pom.xml does not bind exec-maven-plugin to TestRunner in the test phase.
Run from the repository root: python3 scripts/check_pom_runs_tests.py
"""
import sys
import xml.etree.ElementTree as ET

NS = {"m": "http://maven.apache.org/POM/4.0.0"}
RUNNER = "com.sidhvik.flashkv.test.TestRunner"


def runs_tests_in_test_phase(pom_path):
    root = ET.parse(pom_path).getroot()
    for plugin in root.findall("m:build/m:plugins/m:plugin", NS):
        if plugin.findtext("m:artifactId", default="", namespaces=NS) != "exec-maven-plugin":
            continue
        for execution in plugin.findall("m:executions/m:execution", NS):
            if execution.findtext("m:phase", default="", namespaces=NS) != "test":
                continue
            config = execution.find("m:configuration", NS)
            if config is None or config.findtext("m:executable", default="", namespaces=NS) != "java":
                continue
            arguments = [a.text or "" for a in config.findall("m:arguments/m:argument", NS)]
            if RUNNER not in arguments or arguments[-1] != RUNNER:
                continue
            # The classpath must be given explicitly: a bare "%classpath" token is passed
            # to java literally by exec-maven-plugin and the runner is never found.
            for flag, value in zip(arguments, arguments[1:]):
                if flag == "-classpath" and "${project.build.testOutputDirectory}" in value \
                        and "${project.build.outputDirectory}" in value:
                    return True
    return False


def main():
    pom_path = sys.argv[1] if len(sys.argv) > 1 else "pom.xml"
    if not runs_tests_in_test_phase(pom_path):
        print(pom_path + " does not run com.sidhvik.flashkv.test.TestRunner in the test phase "
              "with exec-maven-plugin", file=sys.stderr)
        return 1
    print(pom_path + " runs TestRunner in the test phase")
    return 0


if __name__ == "__main__":
    sys.exit(main())
